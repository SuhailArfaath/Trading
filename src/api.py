"""Trading — FastAPI backend.

Serves the scan tables (built by `pixi run update-data`) as JSON,
plus the Trading.html frontend at the site root.

Run with:  pixi run ui   ->   http://localhost:8500

Endpoints:
    GET  /                              -> Trading.html (the UI)
    GET  /api/health                    -> {"status": "ok"}
    GET  /api/markets/{m}/scan          -> full scan table for one market
    GET  /api/intraday/nifty200/config  -> CPU and Yahoo worker limits
    POST /api/intraday/nifty200         -> refresh cached 1m bars + indicators
    GET  /api/last-updated              -> per-market load stamps, per-action refresh stamps
    POST /api/refresh-index             -> run `pixi run refresh_market_index_list`
    POST /api/refresh-fno-india         -> build Yahoo metadata for IDO/STO symbols in data/Bhav.csv
    POST /api/update-data               -> run `pixi run update-data`
    POST /api/update-data/jobs          -> start a progress-reporting update
    GET  /api/update-data/jobs/{id}     -> read update progress/result
    POST /api/intraday/nifty200/jobs    -> start a progress-reporting intraday update
    GET  /logo.png                      -> the app logo
"""
from __future__ import annotations

import io
import json
import os
import queue
import re
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import (
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    as_completed,
)
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
import yfinance as yf
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from get_data import (  # noqa: E402
    MARKETS,
    REFRESH_KEYS,
    ROOT,
    market_last_bar_date,
    read_market_last_updated,
    read_refresh_last_updated,
    write_refresh_last_updated,
)
from indicators import catalogue as indicator_catalogue  # noqa: E402
from indicators import compute as indicator_compute  # noqa: E402

app = FastAPI(title="Trading")

_UPDATE_JOB_LOCK = threading.Lock()
_UPDATE_JOBS: dict[str, dict] = {}
# One running job per key ("us", "india", "intraday", ...) so the S&P 500 and
# NIFTY 500 incremental loads never block each other.
_ACTIVE_UPDATE_JOBS: dict[str, str] = {}
_PROGRESS_LINE = re.compile(r"PROGRESS:(\d+)/(\d+)")
_UPDATE_TIMEOUT_SECONDS = 1800
_DATA_DIR = ROOT / "data"
# Run stamps and failure reports live under data/logs/, so a stray log file can
# never be mistaken for a loadable cache.
_LOGS_DIR = _DATA_DIR / "logs"

# Intraday universes are discovered from the ticker-list JSON files in data/.
# Each list owns a same-named SQLite cache, so refreshing one universe never
# touches another. The universe key is the file stem ("FNO INDIA", "NIFTY 200",
# ...), which keeps the API stateless and lets a new list appear automatically.
_INTRADAY_LIST_SUFFIX = ".json"
# Files in data/ that are not ticker lists. The daily index lists (SNP 500,
# NIFTY 500) are membership files for the daily tabs, not intraday universes —
# listing them here would offer them in the Index dropdown and, worse, make the
# app create an empty <name>.sqlite3 cache for them.
_NON_UNIVERSE_JSON = {
    "last_updated.json",
    "SNP 500.json",
    "NIFTY 500.json",
}
# The F&O universe is the default, so existing callers keep their behaviour.
_DEFAULT_UNIVERSE = "FNO INDIA"

_FNO_INDIA_DETAIL = _DATA_DIR / "FNO INDIA.json"
_FNO_BHAVCOPY = _DATA_DIR / "Bhav.csv"
_NIFTY200_DETAIL = _DATA_DIR / "NIFTY 200.json"
_NIFTY200_NSE_URL = (
    "https://archives.nseindia.com/content/indices/ind_nifty200list.csv"
)
_NSE_HEADERS = {"User-Agent": "Mozilla/5.0 (trading-scraper; research use)"}
_FNO_INDEX_YAHOO_SYMBOLS = {
    "BANKNIFTY": "^NSEBANK",
    "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
    "MIDCPNIFTY": "NIFTY_MID_SELECT.NS",
    "NIFTY": "^NSEI",
    "NIFTYFPI": "NIFTY_FPI_150.NS",
    "NIFTYNXT50": "^NSMIDCP",
}
_INTRADAY_LOCK = threading.Lock()
# One download per universe at a time. The global lock above only guards the
# cache write, so without this two concurrent Live ticks would both hit Yahoo
# for the same bars and then fight over the CPU while parsing them.
_INTRADAY_DOWNLOAD_LOCKS: dict[str, threading.Lock] = {}
_INTRADAY_DOWNLOAD_LOCKS_LOCK = threading.Lock()


def _intraday_download_lock(universe: str) -> threading.Lock:
    with _INTRADAY_DOWNLOAD_LOCKS_LOCK:
        lock = _INTRADAY_DOWNLOAD_LOCKS.get(universe)
        if lock is None:
            lock = threading.Lock()
            _INTRADAY_DOWNLOAD_LOCKS[universe] = lock
        return lock
_INTRADAY_INTERVALS = {"1m", "2m", "5m"}
# The table's ADX is always computed on 5-minute bars, whatever interval the
# table itself is displaying.
_ADX_INTERVAL = "5m"
_INTRADAY_HISTORY_DAYS = 5
_INDIA_ZONE = ZoneInfo("Asia/Kolkata")
_INTRADAY_MAX_WORKERS = os.cpu_count() or 1
_INTRADAY_OVERLAP_SECONDS = 120
# Indicators only look at the tail of the history, so reading every cached bar
# is wasted I/O. 800 one-minute bars is ~2 NSE sessions: enough for the session
# VWAP baseline, and enough for ADX(14) on 5-minute bars to converge to within
# 0.01 of its full-history value (measured across all 200 NIFTY 200 tickers).
_INTRADAY_READ_LIMIT = 800
# NSE cash session, in IST. The extra 15 minutes after the close let the final
# one-minute bars land before Live stops polling.
_NSE_OPEN = (9, 15)
_NSE_CLOSE = (15, 45)
# Opening-range breakout window, in minutes from the 09:15 IST open. Matches the
# Pine script's `orbLength` default.
_ORB_MINUTES = 5
# MACD parameters, matching the Pine script's `ta.macd(close, 12, 26, 9)`.
_MACD_FAST, _MACD_SLOW, _MACD_SIGNAL = 12, 26, 9
_INTRADAY_COLUMNS = [
    {"key": "symbol", "label": "Ticker", "kind": "text"},
    {"key": "name", "label": "Name", "kind": "text"},
    {"key": "sector", "label": "Sector", "kind": "text"},
    {"key": "industry", "label": "Industry", "kind": "text"},
    {"key": "price", "label": "Price (INR)", "kind": "num", "dec": 2},
    {"key": "change_pct", "label": "%", "kind": "pct", "dec": 1},
    {"key": "signal", "label": "Signal", "kind": "signal"},
    {"key": "adx", "label": "ADX", "kind": "num", "dec": 2},
    {"key": "rvol", "label": "RVOL", "kind": "num", "dec": 2},
    {"key": "macd", "label": "MACD", "kind": "num", "dec": 4},
    {"key": "stoch_rsi", "label": "S-RSI", "kind": "num", "dec": 2},
]


@app.exception_handler(Exception)
async def _unhandled_error(request: Request, exc: Exception) -> JSONResponse:
    """Answer every unhandled error with JSON instead of plain text.

    Starlette's default 500 body is the literal string "Internal Server
    Error". The UI calls `r.json()` on every response, so that text surfaces
    as "Unexpected token 'I', \"Internal S\"... is not valid JSON" and hides
    the real cause. Returning JSON keeps the failure readable in the UI.
    """
    return JSONResponse(
        {"error": f"{type(exc).__name__}: {exc}"}, status_code=500)


# (column key, label, kind, decimals) — mirrors the old Streamlit column_config.
# kind: "text" | "num" | "int" | "bool" | "rsi"  (rsi renders as a 0-100 bar).
COL_SPECS = [
    ("symbol", "Ticker", "text", None),
    ("name", "Name", "text", None),
    ("sector", "Sector", "text", None),
    ("price", None, "num", 2),            # label gets the currency: "Price (USD)"
    ("Discount Zone", "Discount Zone", "num", 1),
    ("Premium Zone", "Premium Zone", "num", 1),
    ("ADX", "ADX", "num", 1),
    ("RVOL", "RVOL", "num", 2),
    ("% off 52W high", "% off 52W high", "num", 1),
    ("1D %", "1D %", "num", 2),
    ("5D %", "5D %", "num", 2),
    ("21D %", "21D %", "num", 2),
    ("YTD %", "YTD %", "num", 2),
    ("RSI(14)", "RSI(14)", "rsi", 1),
    ("MACD hist", "MACD hist", "num", 4),
    ("ATR(14)", "ATR(14)", "num", 4),
    ("OBV slope", "OBV slope", "num", 1),
    ("SMA20", "SMA20", "num", 2),
    ("SMA50", "SMA50", "num", 2),
    ("SMA200", "SMA200", "num", 2),
    ("52W high", "52W high", "num", 2),
    ("52W low", "52W low", "num", 2),
    ("21D support", "21D support", "num", 2),
    ("21D resistance", "21D resistance", "num", 2),
    ("last bar", "As of", "text", None),
    ("bars", "Bars", "int", None),
]


def _py(x):
    """Make one cell JSON-serialisable: NaN/NaT -> None, numpy -> plain python."""
    if x is None:
        return None
    if isinstance(x, (bool, np.bool_)):
        return bool(x)
    if isinstance(x, (int, np.integer)):
        return int(x)
    if isinstance(x, (float, np.floating)):
        return None if pd.isna(x) else float(x)
    if isinstance(x, (pd.Timestamp, datetime)):
        return x.strftime("%Y-%m-%d")
    if isinstance(x, str):
        return x
    return str(x)


def payload(market: str) -> dict | None:
    """The scan table for one market as a compact JSON dict (None = no data yet)."""
    p = MARKETS[market]["table"]
    if not p.exists():
        return None
    df = pd.read_parquet(p)  # symbol stays a regular column (it leads each row)
    cfg = MARKETS[market]

    cols = []
    for key, label, kind, dec in COL_SPECS:
        if key not in df.columns:
            continue
        c = {
            "key": key,
            "label": f"Price ({cfg['currency']})" if key == "price" else label,
            "kind": kind,
        }
        if dec is not None:
            c["dec"] = dec
        # filter bounds for numeric columns (skipped when constant or all-null)
        if kind in ("num", "int", "rsi"):
            vals = df[key].dropna()
            if not vals.empty:
                vmin, vmax = float(vals.min()), float(vals.max())
                if vmin != vmax:
                    step = float(round(abs(vmax - vmin) / 500 or 0.01, 6))
                    c.update({"min": vmin, "max": vmax, "step": step})
        cols.append(c)

    keys = [c["key"] for c in cols]
    sub = df[keys].astype(object)
    rows = [[_py(x) for x in row] for row in sub.values.tolist()]

    last_bar = _py(df["last bar"].iloc[0]) if "last bar" in df.columns else ""
    return {
        "market": market,
        "label": cfg["label"],
        "currency": cfg["currency"],
        "last_bar": last_bar or "",
        "n": int(len(df)),
        "sectors": sorted({str(s) for s in df["sector"].dropna()}),
        "columns": cols,
        "rows": rows,
    }


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


def _market_closes(market: str, now: datetime) -> tuple[datetime, datetime]:
    if market == "us":
        zone = ZoneInfo("America/New_York")
        close_hour, close_minute = 16, 0
    else:
        zone = ZoneInfo("Asia/Kolkata")
        close_hour, close_minute = 15, 30
    local = now.astimezone(zone)
    close_today = local.replace(
        hour=close_hour, minute=close_minute, second=0, microsecond=0
    )

    if local.weekday() < 5 and local < close_today:
        next_close = close_today
        completed = close_today - timedelta(days=1)
        while completed.weekday() >= 5:
            completed -= timedelta(days=1)
    elif local.weekday() < 5:
        completed = close_today
        next_close = close_today + timedelta(days=1)
        while next_close.weekday() >= 5:
            next_close += timedelta(days=1)
    else:
        next_close = close_today
        while next_close.weekday() >= 5:
            next_close += timedelta(days=1)
        completed = next_close - timedelta(days=1)
        while completed.weekday() >= 5:
            completed -= timedelta(days=1)

    completed = completed.replace(
        hour=close_hour, minute=close_minute, second=0, microsecond=0
    )
    next_close = next_close.replace(
        hour=close_hour, minute=close_minute, second=0, microsecond=0
    )
    return next_close, completed


def _daily_candle_status(market: str) -> dict:
    now = datetime.now(timezone.utc)
    next_close, completed_close = _market_closes(market, now)
    updated = read_market_last_updated(market)
    last_bar = market_last_bar_date(market)

    # Current only when the cached bars already include the last completed
    # session. Anything older (or missing) stays loadable.
    enabled = last_bar is None or last_bar < completed_close.date()
    remaining_ms = max(0, int((next_close.astimezone(timezone.utc) - now).total_seconds() * 1000))
    if enabled:
        remaining_ms = 0
    return {
        "enabled": enabled,
        "last_updated": updated,
        "last_bar": last_bar.isoformat() if last_bar else None,
        "next_close": next_close.astimezone(timezone.utc).isoformat(),
        "completed_close": completed_close.astimezone(timezone.utc).isoformat(),
        "remaining_ms": remaining_ms,
    }


@app.get("/api/last-updated")
def last_updated() -> dict:
    """Per-market load stamps, per-action refresh stamps, and candle status."""
    return {
        "markets": {
            market: _daily_candle_status(market)
            for market in ("us", "india")
        },
        "universe_refresh": {
            key: read_refresh_last_updated(key)
            for key in REFRESH_KEYS
        },
    }


def _child_env() -> dict[str, str]:
    """Environment for child pipeline runs.

    The pipeline logs non-ASCII text (em dashes in market labels). On Windows
    Python encodes stdout with the console codepage when it is a pipe, so the
    server's UTF-8 decoder used to turn those characters into ``. Forcing the
    child to UTF-8 keeps the log readable in the UI.
    """
    return {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}


def _run_task(task: str, extra: list[str] | None = None,
              timeout: int = 300) -> JSONResponse:
    """Run a pixi task in the project root and return its log as JSON.

    Falls back to invoking the script directly with the current interpreter
    when `pixi` is not on PATH (e.g. the server was started outside pixi).
    """
    extra = extra or []
    cmd = ["pixi", "run", task, *extra]
    try:
        proc = subprocess.run(
            cmd, cwd=str(ROOT), capture_output=True, text=True, timeout=timeout,
            encoding="utf-8", errors="replace", env=_child_env(),
        )
    except FileNotFoundError:
        # Map the pixi task to its direct entry point.
        direct = {
            "refresh_market_index_list": ["--refresh-index"],
            "update-data": [],
        }.get(task)
        if direct is None:
            return JSONResponse(
                {"ok": False, "error": f"pixi not found and no fallback for '{task}'"},
                status_code=500,
            )
        fallback = [sys.executable, str(ROOT / "src" / "get_data.py"), *direct, *extra]
        try:
            proc = subprocess.run(
                fallback, cwd=str(ROOT), capture_output=True, text=True,
                timeout=timeout, encoding="utf-8", errors="replace",
                env=_child_env(),
            )
        except subprocess.TimeoutExpired:
            return JSONResponse(
                {"ok": False, "error": f"{task} timed out after {timeout}s"},
                status_code=504,
            )
    except subprocess.TimeoutExpired:
        return JSONResponse(
            {"ok": False, "error": f"{task} timed out after {timeout}s"},
            status_code=504,
        )

    out = (proc.stdout or "") + (proc.stderr or "")
    # Drop pixi's environment noise (SSL_CERT_DIR warning, task banner) so the
    # UI shows just the pipeline log.
    lines = [
        ln for ln in out.splitlines()
        if ln.strip()
        and "SSL_CERT_DIR" not in ln
        and not ln.startswith("Pixi task (")
    ]
    log_text = "\n".join(lines).strip()
    if proc.returncode != 0:
        _write_error_report(f"{task}_errors.json", {
            "returncode": proc.returncode,
            "log": log_text,
            "at": datetime.now(timezone.utc).isoformat(),
        })
    return JSONResponse({
        "ok": proc.returncode == 0,
        "returncode": proc.returncode,
        "log": log_text,
    }, status_code=200 if proc.returncode == 0 else 500)


def _update_job(job_id: str, **changes) -> None:
    with _UPDATE_JOB_LOCK:
        job = _UPDATE_JOBS.get(job_id)
        if job is not None:
            job.update(changes)


def _start_progress_job(target, *args, key: str = "default") -> JSONResponse:
    with _UPDATE_JOB_LOCK:
        active = _UPDATE_JOBS.get(_ACTIVE_UPDATE_JOBS.get(key, ""))
        if active and active["status"] == "running":
            return JSONResponse(
                {"ok": False, "error": "An incremental load is already running."},
                status_code=409,
            )
        for old_id, old_job in list(_UPDATE_JOBS.items()):
            if old_job.get("key") == key and old_job["status"] != "running":
                _UPDATE_JOBS.pop(old_id, None)

        job_id = uuid.uuid4().hex
        _UPDATE_JOBS[job_id] = {
            "job_id": job_id,
            "key": key,
            "status": "running",
            "ok": None,
            "progress": 0,
            "log": "",
            "error": None,
        }
        _ACTIVE_UPDATE_JOBS[key] = job_id
        threading.Thread(
            target=target, args=(job_id, *args), daemon=True,
        ).start()
    return JSONResponse(
        {"ok": True, "job_id": job_id, "status": "running", "progress": 0},
        status_code=202,
    )


def _run_update_job(job_id: str, extra: list[str]) -> None:
    proc = None
    output: list[str] = []
    try:
        command = ["pixi", "run", "update-data", *extra]
        try:
            proc = subprocess.Popen(
                command, cwd=str(ROOT), stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                errors="replace", bufsize=1, env=_child_env(),
            )
        except FileNotFoundError:
            fallback = [
                sys.executable, str(ROOT / "src" / "get_data.py"), *extra,
            ]
            proc = subprocess.Popen(
                fallback, cwd=str(ROOT), stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                errors="replace", bufsize=1, env=_child_env(),
            )

        lines: queue.Queue[str | None] = queue.Queue()

        def read_output() -> None:
            try:
                if proc.stdout is not None:
                    for line in proc.stdout:
                        lines.put(line)
            finally:
                lines.put(None)

        reader = threading.Thread(target=read_output, daemon=True)
        reader.start()
        deadline = time.monotonic() + _UPDATE_TIMEOUT_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                proc.kill()
                raise TimeoutError(
                    f"update-data timed out after {_UPDATE_TIMEOUT_SECONDS}s")
            try:
                line = lines.get(timeout=min(1, remaining))
            except queue.Empty:
                if proc.poll() is not None and not reader.is_alive():
                    break
                continue
            if line is None:
                break

            line = line.rstrip()
            progress_match = _PROGRESS_LINE.search(line)
            if progress_match:
                completed, total = map(int, progress_match.groups())
                percent = min(99, int(completed * 100 / total)) if total else 0
                _update_job(job_id, progress=percent)
            elif (line.strip() and "SSL_CERT_DIR" not in line
                  and not line.startswith("Pixi task (")):
                output.append(line)

        returncode = proc.wait(timeout=max(1, deadline - time.monotonic()))
        log_text = "\n".join(output).strip()
        if returncode == 0:
            _update_job(
                job_id, status="completed", ok=True, progress=100,
                log=log_text,
            )
        else:
            error = log_text or f"update-data exited with status {returncode}"
            _write_error_report(f"update_errors_{job_id}.json", {
                "returncode": returncode,
                "error": error,
                "log": log_text,
                "at": datetime.now(timezone.utc).isoformat(),
            })
            _update_job(
                job_id, status="failed", ok=False, error=error, log=log_text,
            )
    except Exception as exc:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        message = f"{type(exc).__name__}: {exc}"
        log_text = "\n".join(output).strip()
        _write_error_report(f"update_errors_{job_id}.json", {
            "error": message,
            "log": log_text,
            "at": datetime.now(timezone.utc).isoformat(),
        })
        _update_job(
            job_id, status="failed", ok=False, error=message, log=log_text,
        )


@app.post("/api/refresh-index")
def refresh_index(market: str | None = None):
    """Run `pixi run refresh_market_index_list` (Step 1_Refresh_Index_list).

    Deletes the cached index files and rebuilds them from upstream. Blocks
    until the command finishes and returns its log so the UI can show it.
    `market` may be "us" or "india" to refresh just one side.
    """
    extra = []
    if market in MARKETS:
        extra.append("--" + ("usa" if market == "us" else "india"))
    return _run_task("refresh_market_index_list", extra)


def _fno_symbols_from_bhavcopy(bhavcopy_path: Path) -> tuple[list[str], str]:
    required_columns = {"TradDt", "FinInstrmTp", "TckrSymb"}
    try:
        bhavcopy = pd.read_csv(bhavcopy_path, usecols=required_columns)
    except ValueError as exc:
        raise ValueError(
            "Bhav.csv is not the NSE F&O UDiFF Common Bhavcopy Final file "
            "or is missing required columns."
        ) from exc
    if bhavcopy.empty:
        raise ValueError("Bhav.csv contains no F&O records.")

    instrument_types = bhavcopy["FinInstrmTp"].astype(str).str.strip().str.upper()
    fno_symbols = sorted(set(
        bhavcopy.loc[instrument_types.isin({"IDO", "STO"}), "TckrSymb"]
        .dropna()
        .astype(str)
        .str.strip()
        .str.upper()
    ))
    if not fno_symbols:
        raise ValueError("Bhav.csv contains no IDO or STO symbols.")

    trade_dates = pd.to_datetime(bhavcopy["TradDt"], errors="coerce").dropna()
    if trade_dates.empty:
        raise ValueError("Bhav.csv has no valid trade date.")
    return fno_symbols, trade_dates.max().date().isoformat()


def _fetch_yahoo_fno_metadata(symbol: str) -> dict:
    yahoo_symbol = _FNO_INDEX_YAHOO_SYMBOLS.get(symbol, symbol + ".NS")
    info = yf.Ticker(yahoo_symbol).get_info()
    company_name = info.get("longName") or info.get("shortName")
    if not company_name:
        raise ValueError(f"Yahoo Finance returned no company name for {yahoo_symbol}")
    company_name = str(company_name).strip().removesuffix(" Limited").rstrip()
    return {
        "symbol": symbol,
        "company_name": company_name,
        "sector": info.get("sector"),
        "industry": info.get("industry"),
    }


def _write_json_atomically(path: Path, records: list[dict]) -> None:
    temp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        temp_path.write_text(json.dumps(records, indent=2), encoding="utf-8")
        os.replace(temp_path, path)
    finally:
        if temp_path.exists():
            temp_path.unlink()


def _write_error_report(name: str, payload: dict) -> Path | None:
    """Persist a failure report under data/logs/ (best effort).

    Reporting must never mask the original failure, so any write error is
    swallowed and the caller still returns its normal error response.
    """
    try:
        _LOGS_DIR.mkdir(parents=True, exist_ok=True)
        path = _LOGS_DIR / name
        temp_path = path.with_suffix(path.suffix + ".tmp")
        temp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(temp_path, path)
        return path
    except OSError:
        return None


@app.post("/api/refresh-fno-india")
def refresh_fno_india(workers: int | None = None):
    """Fetch Yahoo metadata for unique IDO/STO symbols in data/Bhav.csv."""
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {
                "ok": False,
                "error": (
                    f"workers must be between 1 and {_intraday_max_workers()}"
                ),
            },
            status_code=400,
        )
    if not _FNO_BHAVCOPY.is_file():
        return JSONResponse(
            {
                "ok": False,
                "error": (
                    "data/Bhav.csv was not found. Download and extract the NSE "
                    "F&O-UDiFF Common Bhavcopy Final file, rename it Bhav.csv, "
                    "and place it in the data folder."
                ),
            },
            status_code=400,
        )
    try:
        symbols, trade_date = _fno_symbols_from_bhavcopy(_FNO_BHAVCOPY)
    except (OSError, ValueError, pd.errors.ParserError) as exc:
        _write_error_report("bhavcopy_errors.json", {
            "error": f"{type(exc).__name__}: {exc}",
            "at": datetime.now(timezone.utc).isoformat(),
        })
        return JSONResponse(
            {"ok": False, "error": f"Could not refresh F&O India list: {exc}"},
            status_code=400,
        )

    metadata_by_symbol = {}
    failures = {}
    with ThreadPoolExecutor(max_workers=min(worker_count, len(symbols))) as executor:
        futures = {
            executor.submit(_fetch_yahoo_fno_metadata, symbol): symbol
            for symbol in symbols
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                metadata_by_symbol[symbol] = future.result()
            except Exception as exc:
                failures[symbol] = f"{type(exc).__name__}: {exc}"
    if failures:
        _write_error_report("fetch_errors_fno.json", dict(sorted(failures.items())))
        summary = "; ".join(
            f"{symbol}: {reason}"
            for symbol, reason in list(sorted(failures.items()))[:10]
        )
        remaining = len(failures) - min(len(failures), 10)
        if remaining:
            summary += f"; and {remaining} more"
        return JSONResponse(
            {
                "ok": False,
                "error": (
                    f"Yahoo Finance metadata failed for {len(failures)} of "
                    f"{len(symbols)} symbols. No files were replaced. {summary}"
                ),
            },
            status_code=502,
        )

    records = [metadata_by_symbol[symbol] for symbol in symbols]
    with _INTRADAY_LOCK:
        _write_json_atomically(_FNO_INDIA_DETAIL, records)
        # Only clear an existing cache. Creating one here would leave a 20 KB
        # empty database behind before the user ever runs an incremental load.
        if _FNO_INDIA_DETAIL.with_suffix(".sqlite3").exists():
            connection = _open_intraday_cache("FNO INDIA", create=False)
            try:
                connection.execute("DELETE FROM intraday_table")
                connection.commit()
            finally:
                connection.close()
    write_refresh_last_updated("fno_india")

    return {
        "ok": True,
        "log": (
            f"Wrote {len(records)} unique IDO/STO symbols to "
            f"data/FNO INDIA.json (Bhavcopy trade date {trade_date}, "
            f"{worker_count} workers)."
        ),
        "count": len(records),
        "trade_date": trade_date,
        "workers": worker_count,
    }


def _nifty200_symbols() -> list[str]:
    """NIFTY 200 constituents from NSE's official index CSV."""
    response = requests.get(_NIFTY200_NSE_URL, headers=_NSE_HEADERS, timeout=30)
    response.raise_for_status()
    frame = pd.read_csv(io.StringIO(response.text))
    if "Symbol" not in frame.columns:
        raise ValueError("NSE NIFTY 200 CSV has no Symbol column")
    if "Series" in frame.columns:
        frame = frame[frame["Series"] == "EQ"]
    symbols = sorted({
        str(symbol).strip().upper()
        for symbol in frame["Symbol"].dropna()
        if str(symbol).strip()
    })
    if not symbols:
        raise ValueError("NSE NIFTY 200 CSV returned no symbols")
    return symbols


@app.post("/api/refresh-nifty200-list")
def refresh_nifty200_list(workers: int | None = None):
    """Build data/NIFTY 200.json from NSE constituents + Yahoo metadata."""
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"ok": False,
             "error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    try:
        symbols = _nifty200_symbols()
    except (OSError, ValueError, pd.errors.ParserError) as exc:
        _write_error_report("nifty200_list_errors.json", {
            "error": f"{type(exc).__name__}: {exc}",
            "at": datetime.now(timezone.utc).isoformat(),
        })
        return JSONResponse(
            {"ok": False, "error": f"Could not read the NIFTY 200 list: {exc}"},
            status_code=400,
        )

    metadata_by_symbol = {}
    failures = {}
    with ThreadPoolExecutor(max_workers=min(worker_count, len(symbols))) as executor:
        futures = {
            executor.submit(_fetch_yahoo_fno_metadata, symbol): symbol
            for symbol in symbols
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                metadata_by_symbol[symbol] = future.result()
            except Exception as exc:
                failures[symbol] = f"{type(exc).__name__}: {exc}"
    if failures:
        _write_error_report("fetch_errors_nifty200.json",
                            dict(sorted(failures.items())))
        summary = "; ".join(
            f"{symbol}: {reason}"
            for symbol, reason in list(sorted(failures.items()))[:10]
        )
        remaining = len(failures) - min(len(failures), 10)
        if remaining:
            summary += f"; and {remaining} more"
        return JSONResponse(
            {"ok": False,
             "error": (f"Yahoo Finance metadata failed for {len(failures)} of "
                       f"{len(symbols)} symbols. No files were replaced. {summary}")},
            status_code=502,
        )

    records = [metadata_by_symbol[symbol] for symbol in symbols]
    with _INTRADAY_LOCK:
        _write_json_atomically(_NIFTY200_DETAIL, records)
        # Create the cache with its schema only. The incremental load fills it;
        # refreshing the list must never download bars.
        connection = _open_intraday_cache("NIFTY 200")
        try:
            connection.execute("DELETE FROM intraday_table")
            connection.commit()
        finally:
            connection.close()
    write_refresh_last_updated("nifty200_list")

    return {
        "ok": True,
        "log": (f"Wrote {len(records)} NIFTY 200 symbols to data/NIFTY 200.json "
                f"({worker_count} workers)."),
        "count": len(records),
        "workers": worker_count,
    }


@app.post("/api/update-data")
def update_data(market: str | None = None):
    """Run `pixi run update-data` (Step 2 prices + Step 3 indicators).

    Step 1_Refresh_Index_list is bypassed — the cached index list is reused.
    `market` may be "us" or "india" to update just one side.
    """
    extra = []
    if market in MARKETS:
        extra.append("--" + ("usa" if market == "us" else "india"))
    return _run_task("update-data", extra, timeout=1800)


@app.post("/api/update-data/jobs")
def start_update_job(market: str | None = None, scan_workers: int | None = None,
                     download_workers: int | None = None):
    """Start an incremental update and return its job ID for progress polling."""
    if market is not None and market not in MARKETS:
        return JSONResponse(
            {"ok": False, "error": f"unknown market '{market}'"},
            status_code=400,
        )
    if market in ("us", "india"):
        status = _daily_candle_status(market)
        if not status["enabled"]:
            next_close = datetime.fromisoformat(status["next_close"])
            return JSONResponse(
                {
                    "ok": False,
                    "error": (
                        f"This market candle is already current. "
                        f"Next update available after "
                        f"{next_close.astimezone(ZoneInfo('America/New_York' if market == 'us' else 'Asia/Kolkata')).strftime('%d %b %Y, %H:%M %Z')}."
                    ),
                },
                status_code=429,
            )
    max_workers = os.cpu_count() or 1
    if scan_workers is not None and not 1 <= scan_workers <= max_workers:
        return JSONResponse(
            {"ok": False, "error": f"scan_workers must be between 1 and {max_workers}"},
            status_code=400,
        )
    if download_workers is not None and not 1 <= download_workers <= max_workers:
        return JSONResponse(
            {"ok": False, "error": f"download_workers must be between 1 and {max_workers}"},
            status_code=400,
        )
    extra = []
    if market:
        extra.append("--" + ("usa" if market == "us" else "india"))
    if scan_workers is not None:
        extra.extend(["--scan-workers", str(scan_workers)])
    if download_workers is not None:
        extra.extend(["--download-workers", str(download_workers)])

    return _start_progress_job(_run_update_job, extra, key=market or "all")


@app.get("/api/update-data/jobs/{job_id}")
def update_job_status(job_id: str):
    with _UPDATE_JOB_LOCK:
        job = _UPDATE_JOBS.get(job_id)
        if job is None:
            return JSONResponse(
                {"ok": False, "error": "Update job not found."},
                status_code=404,
            )
        return dict(job)


@app.get("/api/markets/{market}/scan")
def scan(market: str):
    universe = _chart_universe(market)
    if universe is not None:
        records = _universe_records(universe)
        columns = [
            {"key": "symbol", "label": "Ticker", "kind": "text"},
            {"key": "name", "label": "Name", "kind": "text"},
            {"key": "sector", "label": "Sector", "kind": "text"},
            {"key": "industry", "label": "Industry", "kind": "text"},
        ]
        return {
            "market": market,
            "label": _universe_config(universe)["label"],
            "currency": "INR",
            "columns": columns,
            "rows": [
                [
                    record["symbol"],
                    record.get("name", ""),
                    record.get("sector", ""),
                    record.get("industry", ""),
                ]
                for record in records
            ],
            "n": len(records),
        }
    if market not in MARKETS:
        return JSONResponse({"error": f"unknown market '{market}'"}, status_code=404)
    p = payload(market)
    if p is None:
        task = "update-data-us" if market == "us" else "update-data-india"
        return JSONResponse(
            {"error": "no data", "task": task}, status_code=404
        )
    return p


def _universe_config(universe: str | None = None) -> dict:
    """Config for one intraday universe, keyed by its ticker-list file stem.

    The list is `data/<key>.json` and its cache is `data/<key>.sqlite3`, so the
    two always travel together and a new list needs no code change.
    """
    key = universe or _DEFAULT_UNIVERSE
    if not key or Path(key).name != key or key in _NON_UNIVERSE_JSON:
        raise ValueError(f"unknown intraday universe '{key}'")
    detail = _DATA_DIR / (key + _INTRADAY_LIST_SUFFIX)
    if not detail.exists():
        raise ValueError(f"unknown intraday universe '{key}'")
    return {
        "key": key,
        "label": key,
        "detail": detail,
        "cache": _DATA_DIR / (key + ".sqlite3"),
        "error_prefix": re.sub(r"[^a-z0-9]+", "_", key.lower()).strip("_"),
    }


def _universe_keys() -> list[str]:
    """Every ticker-list JSON in data/, alphabetically (the dropdown order)."""
    keys = []
    for path in _DATA_DIR.glob("*" + _INTRADAY_LIST_SUFFIX):
        if path.name in _NON_UNIVERSE_JSON or not path.is_file():
            continue
        keys.append(path.stem)
    return sorted(keys, key=str.lower)


def _universe_records(universe: str | None = None) -> list[dict]:
    """Load one intraday universe's ticker list and normalize its metadata."""
    cfg = _universe_config(universe)
    detail = cfg["detail"]
    if not detail.exists():
        raise FileNotFoundError(
            f"{detail.name} was not found; refresh the {cfg['label']} list first"
        )
    records = json.loads(detail.read_text(encoding="utf-8"))
    if not isinstance(records, list) or not records:
        raise ValueError(f"{detail.name} is empty or invalid")
    normalized_records = []
    for record in records:
        if not isinstance(record, dict) or not record.get("symbol"):
            raise ValueError(f"{detail.name} contains an invalid ticker record")
        company_name = str(record.get("company_name") or "").strip()
        normalized_records.append({
            "symbol": str(record["symbol"]).strip().upper(),
            "name": company_name.removesuffix(" Limited").rstrip(),
            "sector": record.get("sector") or "",
            "industry": record.get("industry") or "",
        })
    return normalized_records


def _fno_records() -> list[dict]:
    """The F&O universe (kept for callers that predate the NIFTY 200 universe)."""
    return _universe_records("fno")


def _session_ids(index: pd.DatetimeIndex) -> np.ndarray:
    """Per-bar NSE session number, 0-based and increasing with time.

    Bars are grouped by their IST calendar date, which is what the Pine script's
    session break line marks and what ``ta.vwap`` rebases on.
    """
    local = index.tz_convert(_INDIA_ZONE) if index.tz is not None else index
    days = local.normalize().asi8
    new_session = np.empty(days.shape, dtype=bool)
    new_session[0] = True
    np.not_equal(days[1:], days[:-1], out=new_session[1:])
    return np.cumsum(new_session) - 1


def _session_vwap(close: np.ndarray, volume: np.ndarray,
                  index: pd.DatetimeIndex) -> np.ndarray:
    """Session-anchored VWAP (``ta.vwap`` semantics) as a plain float array.

    ``ta.vwap`` restarts every NSE trading day, so the running traded value and
    volume are rebased at each session's first bar. Doing that with cumulative
    sums and a per-bar session id avoids the ``groupby`` that dominated the
    signal cost.
    """
    segment = _session_ids(index)
    traded = np.cumsum(close * volume)
    traded_volume = np.cumsum(volume)
    starts = np.flatnonzero(np.concatenate(([True], segment[1:] != segment[:-1])))
    traded_base = np.concatenate(([0.0], traded))[starts]
    volume_base = np.concatenate(([0.0], traded_volume))[starts]

    session_volume = traded_volume - volume_base[segment]
    with np.errstate(divide="ignore", invalid="ignore"):
        vwap = (traded - traded_base[segment]) / session_volume
    vwap[session_volume == 0] = np.nan
    return vwap


def _opening_range(high: np.ndarray, low: np.ndarray,
                   index: pd.DatetimeIndex,
                   minutes: int = _ORB_MINUTES) -> tuple[np.ndarray, np.ndarray]:
    """Per-session opening-range high/low, matching the Pine script's ORB.

    ``orbHigh``/``orbLow`` are the extremes of the first ``minutes`` of the
    09:15 IST session, reset at each new day. Pine builds them bar by bar, so
    bars still inside the window see the running extreme and every later bar
    sees the finished range. A session with no opening-window bars at all
    yields NaN.
    """
    session = _session_ids(index)
    local = index.tz_convert(_INDIA_ZONE) if index.tz is not None else index
    minute_of_day = local.hour.to_numpy() * 60 + local.minute.to_numpy()
    open_minute = _NSE_OPEN[0] * 60 + _NSE_OPEN[1]
    in_range = (minute_of_day >= open_minute) & (minute_of_day < open_minute + minutes)

    n_sessions = int(session[-1]) + 1
    session_high = np.full(n_sessions, -np.inf)
    session_low = np.full(n_sessions, np.inf)
    np.maximum.at(session_high, session[in_range], high[in_range])
    np.minimum.at(session_low, session[in_range], low[in_range])

    orb_high = session_high[session]
    orb_low = session_low[session]
    # A session with no opening-window bars has no breakout level at all.
    missing = ~np.isfinite(orb_high) | ~np.isfinite(orb_low)
    orb_high[missing] = np.nan
    orb_low[missing] = np.nan

    # Pine builds the range bar by bar, so bars still inside the window see the
    # running extreme rather than the finished one.
    window_positions = np.flatnonzero(in_range)
    if window_positions.size:
        window_session = session[window_positions]
        window_high = high[window_positions]
        window_low = low[window_positions]
        starts = np.flatnonzero(
            np.concatenate(([True], window_session[1:] != window_session[:-1])))
        for begin, end in zip(starts, np.append(starts[1:], window_session.size)):
            span = window_positions[begin:end]
            orb_high[span] = np.maximum.accumulate(window_high[begin:end])
            orb_low[span] = np.minimum.accumulate(window_low[begin:end])
    return orb_high, orb_low


def _macd_histogram(close: pd.Series) -> np.ndarray:
    """MACD histogram, matching Pine's ``ta.macd(close, 12, 26, 9)``."""
    macd_line = close.ewm(span=_MACD_FAST, adjust=False).mean() - close.ewm(
        span=_MACD_SLOW, adjust=False).mean()
    signal_line = macd_line.ewm(span=_MACD_SIGNAL, adjust=False).mean()
    return (macd_line - signal_line).to_numpy(dtype=float)


def _signal_state(bars: pd.DataFrame) -> str | None:
    """Latest Pine "Shama ORB, VWAP, EMA5 + MACD" signal state.

    The EMA(5)/VWAP crossover sets the direction, and the two indicators the
    Pine script only plotted are now required as confirmation on the latest bar:

    * **ORB** — a buy needs the close above the session's opening-range high, a
      sell needs it below the opening-range low. Inside the range the market has
      not picked a side, so there is no signal.
    * **MACD histogram** — a buy needs ``hist > 0``, a sell needs ``hist < 0``.

    Returns "buy", "sell", or None when the crossover state and both
    confirmations do not agree.
    """
    if len(bars) < 2:
        return None

    close_series = bars["Close"]
    close = close_series.to_numpy(dtype=float)
    volume = bars["Volume"].fillna(0).to_numpy(dtype=float)
    ema5 = close_series.ewm(span=5, adjust=False).mean().to_numpy()
    vwap = _session_vwap(close, volume, bars.index)

    above = ema5 > vwap
    below = ema5 < vwap
    previous_above = np.empty_like(above)
    previous_above[0] = False
    previous_above[1:] = above[:-1]
    previous_below = np.empty_like(below)
    previous_below[0] = False
    previous_below[1:] = below[:-1]

    buy_at = np.flatnonzero(above & ~previous_above)
    sell_at = np.flatnonzero(below & ~previous_below)
    last_buy = int(buy_at[-1]) if buy_at.size else -1
    last_sell = int(sell_at[-1]) if sell_at.size else -1

    # A bar can only cross one way, but if both ever land on the same bar the
    # original loop checked buy first, so buy keeps that tie.
    if last_buy >= 0 and last_buy >= last_sell:
        direction = "buy"
    elif last_sell >= 0:
        direction = "sell"
    else:
        return None

    orb_high, orb_low = _opening_range(
        bars["High"].to_numpy(dtype=float),
        bars["Low"].to_numpy(dtype=float),
        bars.index,
    )
    hist = _macd_histogram(close_series)
    last_close = close[-1]
    last_hist = hist[-1]

    if direction == "buy":
        confirmed = last_close > orb_high[-1] and last_hist > 0
    else:
        confirmed = last_close < orb_low[-1] and last_hist < 0
    return direction if confirmed else None


def _day_change_pct(bars: pd.DataFrame) -> float:
    """Percent change from the current session's first bar to the latest close.

    The intraday cache holds several sessions, so the baseline is the first bar
    of the latest NSE trading day, not the first bar in the frame.
    """
    if bars.empty:
        return np.nan
    session = bars.index.tz_convert(_INDIA_ZONE).date
    latest_session = session[-1]
    session_bars = bars[session == latest_session]
    if session_bars.empty:
        return np.nan
    first_close = float(session_bars["Close"].iloc[0])
    last_close = float(session_bars["Close"].iloc[-1])
    if not np.isfinite(first_close) or first_close == 0:
        return np.nan
    return (last_close - first_close) / first_close * 100


def _adx(bars: pd.DataFrame) -> float:
    """Wilder's ADX(14) on the supplied bars."""
    high, low, close = bars["High"], bars["Low"], bars["Close"]
    previous_close = close.shift(1)
    true_range = pd.concat(
        [high - low, (high - previous_close).abs(), (low - previous_close).abs()],
        axis=1,
    ).max(axis=1)
    atr = true_range.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
    minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)
    plus_di = 100 * plus_dm.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean() / atr
    minus_di = 100 * minus_dm.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean() / atr
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    return dx.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean().iloc[-1]


def _intraday_indicators(bars: pd.DataFrame,
                         adx_bars: pd.DataFrame | None = None) -> dict:
    """Compute the latest ADX, relative volume, MACD line, Stoch RSI, and signals.

    `adx_bars` lets the caller pin ADX to a fixed timeframe (the table always
    uses 5-minute bars) while the other indicators follow the displayed bars.
    """
    high, low, close = bars["High"], bars["Low"], bars["Close"]
    volume = bars["Volume"].fillna(0)
    adx = _adx(adx_bars if adx_bars is not None else bars)

    delta = close.diff()
    gains = delta.clip(lower=0).ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    losses = (-delta.clip(upper=0)).ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    rsi = 100 - 100 / (1 + gains / losses.replace(0, np.nan))
    rsi_low = rsi.rolling(14, min_periods=14).min()
    rsi_high = rsi.rolling(14, min_periods=14).max()
    stoch_rsi = 100 * (rsi - rsi_low) / (rsi_high - rsi_low).replace(0, np.nan)

    macd_line = close.ewm(span=12, adjust=False).mean() - close.ewm(
        span=26, adjust=False
    ).mean()
    relative_volume = volume / volume.rolling(20, min_periods=20).mean().shift(1)
    signal = _signal_state(bars)
    return {
        "signal": signal,
        "change_pct": _day_change_pct(bars),
        "adx": adx,
        "rvol": relative_volume.iloc[-1],
        "macd": macd_line.iloc[-1],
        "stoch_rsi": stoch_rsi.iloc[-1],
    }


def _intraday_max_workers() -> int:
    """Keep the network-bound Yahoo worker pool bounded on every machine."""
    return max(1, os.cpu_count() or 1)


def _intraday_default_workers() -> int:
    return min(8, _intraday_max_workers())


# ---- indicator computation -------------------------------------------------
# The per-ticker work (resample + indicators) is pure pandas, so threads cannot
# help: pandas holds the GIL and a thread pool measured *slower* than serial.
# A process pool does help, but only if it stays warm — spawning one costs ~2 s,
# which is more than the work itself. So one pool is created lazily and reused
# for every Live tick, and each worker reads its own slice of the cache instead
# of receiving 200 DataFrames over the pipe.
_INDICATOR_POOL: ProcessPoolExecutor | None = None
_INDICATOR_POOL_WORKERS = 0
_INDICATOR_POOL_LOCK = threading.Lock()
# Serialises pool.map so a failure in one request cannot shut the pool down
# while another request is still waiting on it.
_INDICATOR_POOL_USE = threading.Lock()
# Diagnostics: how often the pool had to be (re)spawned, which costs ~2 s.
_INDICATOR_POOL_SPAWNS = 0
# Below this many tickers the pipe overhead outweighs the parallelism.
_INDICATOR_POOL_MIN_SYMBOLS = 24


def _indicator_pool_size() -> int:
    """Fixed pool size for local CPU work.

    Deliberately independent of the request's `workers` value: that one tunes
    Yahoo download concurrency, and letting it resize this pool would rebuild
    (and re-spawn) the pool on every tick that used a different setting.
    """
    return max(1, min(_intraday_default_workers(), _INTRADAY_MAX_WORKERS))


def _indicator_pool() -> ProcessPoolExecutor | None:
    """The shared, lazily created process pool (None if it cannot be built)."""
    global _INDICATOR_POOL, _INDICATOR_POOL_WORKERS, _INDICATOR_POOL_SPAWNS
    with _INDICATOR_POOL_LOCK:
        if _INDICATOR_POOL is not None:
            return _INDICATOR_POOL
        workers = _indicator_pool_size()
        try:
            _INDICATOR_POOL = ProcessPoolExecutor(max_workers=workers)
            _INDICATOR_POOL_WORKERS = workers
            _INDICATOR_POOL_SPAWNS += 1
        except (OSError, ValueError, NotImplementedError):
            _INDICATOR_POOL = None
            _INDICATOR_POOL_WORKERS = 0
        return _INDICATOR_POOL


def _shutdown_indicator_pool_locked() -> None:
    global _INDICATOR_POOL, _INDICATOR_POOL_WORKERS
    if _INDICATOR_POOL is not None:
        _INDICATOR_POOL.shutdown(wait=False, cancel_futures=True)
    _INDICATOR_POOL = None
    _INDICATOR_POOL_WORKERS = 0


def _shutdown_indicator_pool() -> None:
    with _INDICATOR_POOL_LOCK:
        _shutdown_indicator_pool_locked()


def _compute_indicator_row(bars: pd.DataFrame,
                           interval: str) -> dict:
    """Price + indicators for one ticker, from its cached bars."""
    # ADX is pinned to 5-minute bars regardless of the table interval.
    adx_bars = _resample_intraday_bars(bars, _ADX_INTERVAL)
    shown = _resample_intraday_bars(bars, interval)
    if shown.empty:
        raise ValueError("no bars at this interval")
    indicators = _intraday_indicators(shown, adx_bars)
    return {"price": shown["Close"].iloc[-1], **indicators}


def _indicator_chunk(payload: tuple) -> dict:
    """Worker entry point: read a slice of symbols and compute their rows.

    Runs in a child process, so it must be a module-level function and must not
    touch the parent's state. Reading inside the worker keeps the DataFrames out
    of the pickled payload.
    """
    symbols, universe, interval, limit = payload
    frames = _read_intraday_frames(symbols, universe, limit)
    rows = {}
    for symbol in symbols:
        bars = frames.get(symbol.upper())
        try:
            if bars is None or bars.empty:
                raise ValueError("no cached bars")
            rows[symbol.upper()] = _compute_indicator_row(bars, interval)
        except (KeyError, ValueError):
            rows[symbol.upper()] = None
    return rows


def _compute_indicator_rows(symbols: list[str], interval: str,
                            universe: str | None = None,
                            workers: int = 0,
                            timings: dict | None = None) -> dict[str, dict | None]:
    """Indicator rows for many tickers, in parallel when it pays off.

    Falls back to a single-process pass whenever the pool is unavailable or the
    batch is too small to amortise the inter-process pipe.
    """
    if not symbols:
        return {}
    pool = None
    if workers > 1 and len(symbols) >= _INDICATOR_POOL_MIN_SYMBOLS:
        pool = _indicator_pool()
    if pool is not None:
        size = max(1, -(-len(symbols) // _INDICATOR_POOL_WORKERS))
        payloads = [
            (symbols[i:i + size], universe, interval, _INTRADAY_READ_LIMIT)
            for i in range(0, len(symbols), size)
        ]
        try:
            rows: dict[str, dict | None] = {}
            with _INDICATOR_POOL_USE:
                for chunk in pool.map(_indicator_chunk, payloads):
                    rows.update(chunk)
            return rows
        except (BrokenProcessPool, OSError, RuntimeError) as exc:
            # A dead pool must never break a refresh: rebuild it next time and
            # finish this one serially.
            if timings is not None:
                timings.setdefault("phases", {})["pool_error"] = (
                    f"{type(exc).__name__}: {exc}"[:200])
            _shutdown_indicator_pool()

    frames = _read_intraday_frames(symbols, universe, _INTRADAY_READ_LIMIT)
    rows = {}
    for symbol in symbols:
        bars = frames.get(symbol.upper())
        try:
            if bars is None or bars.empty:
                raise ValueError("no cached bars")
            rows[symbol.upper()] = _compute_indicator_row(bars, interval)
        except (KeyError, ValueError):
            rows[symbol.upper()] = None
    return rows


def _open_intraday_cache(universe: str | None = None,
                         create: bool = True) -> sqlite3.Connection:
    """Open one universe's SQLite cache.

    `create=False` is for read-only paths: it refuses to touch the disk when the
    file is absent, so merely viewing a table never materialises an empty
    database. Only a real refresh (which has data to write) creates the file.
    """
    cache_db = _universe_config(universe)["cache"]
    if not create and not cache_db.exists():
        raise FileNotFoundError(f"{cache_db.name} does not exist yet")
    cache_db.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(cache_db, timeout=30)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS minute_bars (
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            PRIMARY KEY (symbol, timestamp)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS intraday_table (
            interval TEXT NOT NULL,
            symbol TEXT NOT NULL,
            name TEXT NOT NULL,
            sector TEXT NOT NULL,
            price REAL,
            change_pct REAL,
            adx REAL,
            rvol REAL,
            macd REAL,
            stoch_rsi REAL,
            signal TEXT,
            refreshed_at TEXT NOT NULL,
            last_bar_ts INTEGER,
            bar_count INTEGER,
            PRIMARY KEY (interval, symbol)
        )
        """
    )
    # Older caches predate these columns; add them in place.
    columns = {
        row[1] for row in connection.execute("PRAGMA table_info(intraday_table)")
    }
    if "signal" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN signal TEXT")
    if "change_pct" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN change_pct REAL")
    # `last_bar_ts`/`bar_count` let Live skip tickers whose bars did not change.
    if "last_bar_ts" not in columns:
        connection.execute(
            "ALTER TABLE intraday_table ADD COLUMN last_bar_ts INTEGER")
    if "bar_count" not in columns:
        connection.execute(
            "ALTER TABLE intraday_table ADD COLUMN bar_count INTEGER")
    # The signal used to be stored as two mutually exclusive columns. Fold any
    # surviving values into `signal` so an old cache renders without a refresh.
    if "buy" in columns or "sell" in columns:
        connection.execute(
            "UPDATE intraday_table SET signal = COALESCE(buy, sell) "
            "WHERE signal IS NULL"
        )
        connection.commit()
    return connection


def _read_intraday_cache(symbol: str,
                         universe: str | None = None,
                         limit: int | None = None,
                         connection: sqlite3.Connection | None = None
                         ) -> pd.DataFrame | None:
    """One symbol's cached bars, oldest first.

    `limit` keeps only the newest N bars (the indicators never need more), and
    `connection` lets a caller reuse one open handle across many symbols
    instead of paying for 200 connect/close cycles.
    """
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return None
    owned = connection is None
    if owned:
        connection = sqlite3.connect(cache_db, timeout=30)
    try:
        if limit:
            rows = connection.execute(
                """
                SELECT timestamp, open, high, low, close, volume
                FROM minute_bars WHERE symbol = ?
                ORDER BY timestamp DESC LIMIT ?
                """,
                (symbol.upper(), int(limit)),
            ).fetchall()
            rows.reverse()
        else:
            rows = connection.execute(
                """
                SELECT timestamp, open, high, low, close, volume
                FROM minute_bars WHERE symbol = ? ORDER BY timestamp
                """,
                (symbol.upper(),),
            ).fetchall()
    finally:
        if owned:
            connection.close()
    if not rows:
        return None
    bars = pd.DataFrame(
        rows, columns=["timestamp", "Open", "High", "Low", "Close", "Volume"]
    )
    bars.index = pd.to_datetime(bars.pop("timestamp"), unit="s", utc=True)
    return bars


def _read_intraday_frames(symbols: list[str], universe: str | None = None,
                          limit: int | None = None) -> dict[str, pd.DataFrame]:
    """Read many symbols' bars over one connection (see `_read_intraday_cache`)."""
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return {}
    frames: dict[str, pd.DataFrame] = {}
    connection = sqlite3.connect(cache_db, timeout=30)
    try:
        for symbol in symbols:
            bars = _read_intraday_cache(symbol, universe, limit, connection)
            if bars is not None:
                frames[symbol.upper()] = bars
    finally:
        connection.close()
    return frames


def _intraday_fingerprint(symbols: list[str],
                          universe: str | None = None) -> dict[str, tuple]:
    """(last timestamp, bar count) per symbol, in one cheap aggregate query.

    Live uses this to tell which tickers actually received a new bar, so the
    rest can reuse their previous indicator row instead of being recomputed.
    """
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return {}
    placeholders = ",".join("?" for _ in symbols)
    connection = sqlite3.connect(cache_db, timeout=30)
    try:
        rows = connection.execute(
            f"SELECT symbol, MAX(timestamp), COUNT(*) FROM minute_bars "
            f"WHERE symbol IN ({placeholders}) GROUP BY symbol",
            symbols,
        ).fetchall()
    finally:
        connection.close()
    return {
        str(symbol).upper(): (int(latest or 0), int(count or 0))
        for symbol, latest, count in rows
    }


def _intraday_bar_count(symbols: list[str],
                        universe: str | None = None) -> int:
    """Total cached bars for these symbols, in one aggregate query."""
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return 0
    placeholders = ",".join("?" for _ in symbols)
    connection = sqlite3.connect(cache_db, timeout=30)
    try:
        row = connection.execute(
            f"SELECT COUNT(*) FROM minute_bars WHERE symbol IN ({placeholders})",
            symbols,
        ).fetchone()
    finally:
        connection.close()
    return int(row[0]) if row else 0


def _nse_market_open(now: datetime | None = None) -> bool:
    """Whether the NSE cash session is currently trading (IST, Mon-Fri).

    Live polls every minute; outside these hours Yahoo has nothing new to give,
    so the whole download can be skipped and the cached table returned as-is.
    """
    india_now = (now or datetime.now(timezone.utc)).astimezone(_INDIA_ZONE)
    if india_now.weekday() >= 5:
        return False
    open_at = india_now.replace(
        hour=_NSE_OPEN[0], minute=_NSE_OPEN[1], second=0, microsecond=0)
    close_at = india_now.replace(
        hour=_NSE_CLOSE[0], minute=_NSE_CLOSE[1], second=0, microsecond=0)
    return open_at <= india_now <= close_at


def _yahoo_intraday_bars(downloaded: pd.DataFrame | None,
                         yahoo_symbol: str) -> pd.DataFrame | None:
    if downloaded is None or downloaded.empty:
        return None
    bars = downloaded
    if isinstance(bars.columns, pd.MultiIndex):
        symbol_level = next(
            (level for level in range(bars.columns.nlevels)
             if yahoo_symbol in set(map(str, bars.columns.get_level_values(level)))),
            None,
        )
        if symbol_level is None:
            return None
        bars = bars.xs(yahoo_symbol, axis=1, level=symbol_level, drop_level=True)

    bars = bars.copy()
    bars.columns = [str(column).title() for column in bars.columns]
    required = {"Open", "High", "Low", "Close"}
    if not required.issubset(bars.columns):
        return None
    bars = bars.dropna(subset=["Open", "High", "Low", "Close"])
    bars.index = pd.to_datetime(bars.index, utc=True)
    bars = bars[~bars.index.duplicated(keep="last")].sort_index()
    if "Volume" not in bars.columns:
        bars["Volume"] = 0
    bars["Volume"] = bars["Volume"].fillna(0)
    return bars[["Open", "High", "Low", "Close", "Volume"]]


def _download_intraday_batch(symbols: list[str], workers: int,
                             start: datetime | None = None) -> pd.DataFrame | None:
    if not symbols:
        return None
    options = {
        "tickers": symbols,
        "interval": "1m",
        "auto_adjust": True,
        "group_by": "ticker",
        "progress": False,
        "threads": workers,
        "timeout": 45,
    }
    if start is None:
        options["period"] = f"{_INTRADAY_HISTORY_DAYS}d"
    else:
        options["start"] = start
    return yf.download(**options)


def _india_session_cutoff(now: datetime | None = None) -> int:
    """Cutoff for five Indian trading sessions, anchored to 09:15 IST."""
    utc_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    india_now = utc_now.astimezone(_INDIA_ZONE)
    session_start = india_now.replace(
        hour=9, minute=15, second=0, microsecond=0
    )
    candidate = session_start if india_now >= session_start else session_start - timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate -= timedelta(days=1)
    trading_days = 1
    while trading_days < _INTRADAY_HISTORY_DAYS:
        candidate -= timedelta(days=1)
        if candidate.weekday() < 5:
            trading_days += 1
    return int(candidate.astimezone(timezone.utc).timestamp())


def _sync_intraday_cache(workers: int,
                         records: list[dict] | None = None,
                         progress: Callable[[int, int], None] | None = None,
                         universe: str | None = None,
                         timings: dict | None = None) -> dict:
    """Download new bars and upsert them into one universe's SQLite cache.

    `timings` (optional) collects per-phase wall-clock seconds so the refresh
    can be profiled without changing behaviour.
    """
    phase = {}
    if timings is not None:
        timings["phases"] = phase
    cfg = _universe_config(universe)
    records = records if records is not None else _universe_records(universe)
    symbols = [record["symbol"] for record in records]
    if not symbols:
        raise ValueError(f"{cfg['label']} list contains no ticker symbols")
    yahoo_symbols = {
        symbol: _FNO_INDEX_YAHOO_SYMBOLS.get(symbol, symbol + ".NS")
        for symbol in symbols
    }

    t_lock = time.monotonic()
    with _INTRADAY_LOCK:
        if timings is not None:
            phase["lock_wait"] = round(time.monotonic() - t_lock, 3)
        connection = _open_intraday_cache(universe)
        try:
            cutoff = _india_session_cutoff()
            placeholders = ",".join("?" for _ in symbols)
            latest = dict(connection.execute(
                f"SELECT symbol, MAX(timestamp) FROM minute_bars "
                f"WHERE symbol IN ({placeholders}) GROUP BY symbol",
                symbols,
            ).fetchall())
        finally:
            connection.close()

    # Serialise the download per universe. A second Live tick that arrives
    # while one is in flight waits here and then re-reads `latest`, so it only
    # fetches what the first one missed instead of duplicating the request.
    t_download_lock = time.monotonic()
    with _intraday_download_lock(cfg["key"]):
        if timings is not None:
            phase["download_wait"] = round(time.monotonic() - t_download_lock, 3)
        connection = _open_intraday_cache(universe)
        try:
            latest = dict(connection.execute(
                f"SELECT symbol, MAX(timestamp) FROM minute_bars "
                f"WHERE symbol IN ({placeholders}) GROUP BY symbol",
                symbols,
            ).fetchall())
        finally:
            connection.close()

        full_symbols = [
            symbol for symbol in symbols
            if latest.get(symbol) is None or latest[symbol] < cutoff
        ]
        incremental_symbols = [
            symbol for symbol in symbols
            if latest.get(symbol) is not None and latest[symbol] >= cutoff
        ]

        # The download runs outside the global lock: it is the slowest phase and
        # touches no shared state, so other universes can proceed meanwhile.
        batches = []
        downloaded_count = 0
        download_seconds = 0.0
        if full_symbols:
            t0 = time.monotonic()
            downloaded = _download_intraday_batch(
                [yahoo_symbols[symbol] for symbol in full_symbols], workers
            )
            download_seconds += time.monotonic() - t0
            batches.append((full_symbols, downloaded))
            downloaded_count += len(full_symbols)
            if progress:
                progress(downloaded_count, len(symbols) * 3)
        if incremental_symbols:
            earliest = min(latest[symbol] for symbol in incremental_symbols)
            earliest_utc = datetime.fromtimestamp(
                earliest - _INTRADAY_OVERLAP_SECONDS, timezone.utc
            )
            start = earliest_utc.astimezone(_INDIA_ZONE)
            t0 = time.monotonic()
            downloaded = _download_intraday_batch(
                [yahoo_symbols[symbol] for symbol in incremental_symbols],
                workers,
                start=start,
            )
            download_seconds += time.monotonic() - t0
            batches.append((incremental_symbols, downloaded))
            downloaded_count += len(incremental_symbols)
            if progress:
                progress(downloaded_count, len(symbols) * 3)
    if timings is not None:
        phase["download"] = round(download_seconds, 3)
        phase["full_symbols"] = len(full_symbols)
        phase["incremental_symbols"] = len(incremental_symbols)

    t_parse = time.monotonic()
    upserts = []
    new_bars = 0
    updated_symbols = set()
    processed_count = 0
    for batch_symbols, downloaded in batches:
        for symbol in batch_symbols:
            bars = _yahoo_intraday_bars(downloaded, yahoo_symbols[symbol])
            if bars is not None and not bars.empty:
                timestamps = bars.index.as_unit("s").asi8
                bars = bars[timestamps >= cutoff]
                if not bars.empty:
                    timestamps = bars.index.as_unit("s").asi8
                    previous_latest = latest.get(symbol, -1)
                    new_bars += int((timestamps > previous_latest).sum())
                    updated_symbols.add(symbol)
                    upserts.extend(
                        (
                            symbol,
                            int(timestamp),
                            float(row.Open),
                            float(row.High),
                            float(row.Low),
                            float(row.Close),
                            float(row.Volume),
                        )
                        for timestamp, row in zip(
                            timestamps, bars.itertuples(index=False)
                        )
                    )
            processed_count += 1
            if progress:
                progress(
                    downloaded_count + processed_count, len(symbols) * 3
                )

    if timings is not None:
        phase["parse"] = round(time.monotonic() - t_parse, 3)
        phase["upsert_rows"] = len(upserts)

    # Only the write needs the lock: it is the one step that mutates the cache.
    t_write = time.monotonic()
    with _INTRADAY_LOCK:
        connection = _open_intraday_cache(universe)
        try:
            if upserts:
                connection.executemany(
                    """
                    INSERT OR REPLACE INTO minute_bars
                    (symbol, timestamp, open, high, low, close, volume)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    upserts,
                )
            connection.execute("DELETE FROM minute_bars WHERE timestamp < ?", (cutoff,))
            connection.commit()
            cached_stocks = connection.execute(
                f"SELECT COUNT(DISTINCT symbol) FROM minute_bars "
                f"WHERE symbol IN ({placeholders})",
                symbols,
            ).fetchone()[0]
            cached_bars = connection.execute(
                f"SELECT COUNT(*) FROM minute_bars WHERE symbol IN ({placeholders})",
                symbols,
            ).fetchone()[0]
            latest_timestamp = connection.execute(
                f"SELECT MAX(timestamp) FROM minute_bars "
                f"WHERE symbol IN ({placeholders})",
                symbols,
            ).fetchone()[0]
        finally:
            connection.close()
    if timings is not None:
        phase["write"] = round(time.monotonic() - t_write, 3)
    if not cached_bars:
        raise RuntimeError(
            f"Yahoo Finance returned no {cfg['label']} 1-minute data")
    latest_bar_ist = (
        datetime.fromtimestamp(latest_timestamp, timezone.utc)
        .astimezone(_INDIA_ZONE)
        .isoformat()
        if latest_timestamp
        else None
    )
    return {
        "cached_stocks": cached_stocks,
        "new_bars": new_bars,
        "updated_stocks": len(updated_symbols),
        "workers": workers,
        "latest_bar_ist": latest_bar_ist,
        "source_timezone": "Asia/Kolkata",
    }


def _resample_intraday_bars(bars: pd.DataFrame, interval: str) -> pd.DataFrame:
    if interval == "1m":
        return bars
    minutes = int(interval[:-1])
    local_bars = bars.tz_convert("Asia/Kolkata")
    resampled = local_bars.resample(
        f"{minutes}min", origin="start_day", offset="9h15min"
    ).agg({
        "Open": "first",
        "High": "max",
        "Low": "min",
        "Close": "last",
        "Volume": "sum",
    })
    resampled = resampled.dropna(subset=["Open", "High", "Low", "Close"])
    return resampled.tz_convert("UTC")


def _intraday_bars(symbol: str, interval: str,
                   universe: str | None = None) -> pd.DataFrame | None:
    """Read one intraday universe's bars from its rolling SQLite cache."""
    if interval not in _INTRADAY_INTERVALS:
        raise ValueError("interval must be one of 1m, 2m, or 5m")
    records = _universe_records(universe)
    record = next(
        (item for item in records if item["symbol"] == symbol.upper()), None
    )
    if record is None:
        return None

    # Charts keep the full cached history; only the table's indicators are
    # capped, because they never look further back than a couple of sessions.
    bars = _read_intraday_cache(record["symbol"], universe)
    if bars is None:
        return None
    return _resample_intraday_bars(bars, interval)


@app.get("/api/intraday/nifty200/config")
def intraday_nifty200_config():
    cpu_count = os.cpu_count() or 1
    return {
        "cpu_count": cpu_count,
        "max_workers": _intraday_max_workers(),
        "default_workers": _intraday_default_workers(),
    }


def _intraday_rows(records: list[dict],
                   indicator_rows: dict[str, dict | None],
                   interval: str) -> tuple[list[list], list[tuple]]:
    """Turn per-symbol indicator dicts into table rows + snapshot rows."""
    rows = []
    snapshot_rows = []
    refreshed_at = datetime.now(timezone.utc).isoformat()
    for record in records:
        values = indicator_rows.get(record["symbol"].upper())
        if values is None:
            values = {
                "price": None, "signal": None, "change_pct": None, "adx": None,
                "rvol": None, "macd": None, "stoch_rsi": None,
            }
        merged = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "industry": record.get("industry", ""),
            **values,
        }
        rows.append([_py(merged[column["key"]]) for column in _INTRADAY_COLUMNS])
        snapshot_rows.append((
            interval,
            record["symbol"],
            record.get("name", ""),
            record.get("sector", ""),
            _py(merged["price"]),
            _py(merged["change_pct"]),
            _py(merged["adx"]),
            _py(merged["rvol"]),
            _py(merged["macd"]),
            _py(merged["stoch_rsi"]),
            _py(merged["signal"]),
            refreshed_at,
            values.get("last_bar_ts"),
            values.get("bar_count"),
        ))
    return rows, snapshot_rows


def _previous_indicator_rows(interval: str,
                             universe: str | None = None) -> dict[str, dict]:
    """The last snapshot's indicator values, keyed by symbol.

    Live reuses these for tickers that received no new bar, so a quiet minute
    costs one aggregate query instead of 200 indicator recomputations.
    """
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return {}
    connection = _open_intraday_cache(universe, create=False)
    try:
        rows = connection.execute(
            """
            SELECT symbol, price, change_pct, adx, rvol, macd, stoch_rsi,
                   signal, last_bar_ts, bar_count
            FROM intraday_table WHERE interval = ?
            """,
            (interval,),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        connection.close()
    return {
        str(symbol).upper(): {
            "price": price,
            "change_pct": change_pct,
            "adx": adx,
            "rvol": rvol,
            "macd": macd,
            "stoch_rsi": stoch_rsi,
            "signal": signal,
            "last_bar_ts": last_bar_ts,
            "bar_count": bar_count,
        }
        for (symbol, price, change_pct, adx, rvol, macd, stoch_rsi, signal,
             last_bar_ts, bar_count) in rows
    }


def _build_intraday_response(interval: str, workers: int,
                             progress: Callable[[int, int], None] | None = None,
                             universe: str | None = None,
                             timings: dict | None = None) -> dict:
    cfg = _universe_config(universe)
    records = _universe_records(universe)
    cache = _sync_intraday_cache(workers, records, progress, universe, timings)
    symbols = [record["symbol"] for record in records]
    total = max(1, len(records) * 3)

    t_indicators = time.monotonic()
    # Which tickers actually moved? One aggregate query answers it, and the
    # rest keep the indicator values already in the snapshot table.
    fingerprint = _intraday_fingerprint(symbols, universe)
    previous = _previous_indicator_rows(interval, universe)
    indicator_rows: dict[str, dict | None] = {}
    stale = []
    for symbol in symbols:
        key = symbol.upper()
        current = fingerprint.get(key)
        cached = previous.get(key)
        if (cached is not None and current is not None
                and cached.get("last_bar_ts") == current[0]
                and cached.get("bar_count") == current[1]):
            indicator_rows[key] = cached
        else:
            stale.append(symbol)

    if timings is not None:
        timings.setdefault("phases", {})["reused_symbols"] = len(symbols) - len(stale)
        timings["phases"]["recomputed_symbols"] = len(stale)
        timings["phases"]["pool_spawns"] = _INDICATOR_POOL_SPAWNS

    if stale:
        computed = _compute_indicator_rows(
            stale, interval, universe, workers, timings)
        for symbol, values in computed.items():
            key = symbol.upper()
            current = fingerprint.get(key)
            if values is not None and current is not None:
                values["last_bar_ts"] = current[0]
                values["bar_count"] = current[1]
            indicator_rows[key] = values
    if progress:
        progress(len(records) * 3, total)

    if timings is not None:
        timings["phases"]["indicators"] = round(
            time.monotonic() - t_indicators, 3)

    rows, snapshot_rows = _intraday_rows(records, indicator_rows, interval)

    t_snapshot = time.monotonic()
    connection = _open_intraday_cache(universe)
    try:
        connection.execute("DELETE FROM intraday_table WHERE interval = ?", (interval,))
        connection.executemany(
            """
            INSERT INTO intraday_table
            (interval, symbol, name, sector, price, change_pct, adx, rvol, macd,
             stoch_rsi, signal, refreshed_at, last_bar_ts, bar_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            snapshot_rows,
        )
        connection.commit()
    finally:
        connection.close()
    if timings is not None:
        timings["phases"]["snapshot_write"] = round(
            time.monotonic() - t_snapshot, 3)

    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": "INR",
        "interval": interval,
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "n": len(rows),
        "cache": cache,
        "columns": _INTRADAY_COLUMNS,
        "rows": rows,
    }


def _empty_intraday_response(interval: str, cfg: dict,
                             records: list[dict]) -> dict:
    """The table for a universe whose cache has never been built.

    Every ticker is listed with blank indicator cells, so the UI shows the
    universe immediately and the user can see what the incremental load will
    fill in. Nothing is written to disk.
    """
    rows = [
        [
            record["symbol"],
            record.get("name", ""),
            record.get("sector", ""),
            record.get("industry", ""),
            None, None, None, None, None, None, None,
        ]
        for record in records
    ]
    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": "INR",
        "interval": interval,
        "refreshed_at": None,
        "n": len(rows),
        "cache": {
            "cached_stocks": 0,
            "cached_bars": 0,
            "new_bars": 0,
            "updated_stocks": 0,
            "workers": 0,
        },
        "columns": _INTRADAY_COLUMNS,
        "rows": rows,
    }


def _build_cached_intraday_response(interval: str,
                                    universe: str | None = None) -> dict:
    """Build the table from SQLite without contacting Yahoo or spawning workers."""
    cfg = _universe_config(universe)
    records = _universe_records(universe)
    # Read-only: never create the cache just to render an empty table.
    if not cfg["cache"].exists():
        return _empty_intraday_response(interval, cfg, records)
    connection = _open_intraday_cache(universe, create=False)
    try:
        snapshot = pd.read_sql_query(
            """
            SELECT symbol, name, sector, price, change_pct, adx, rvol, macd,
                   stoch_rsi, signal, refreshed_at
            FROM intraday_table
            WHERE interval = ?
            ORDER BY rowid
            """,
            connection,
            params=(interval,),
        )
        latest_row = connection.execute(
            "SELECT MAX(timestamp) FROM minute_bars"
        ).fetchone()
    finally:
        connection.close()
    latest_timestamp = latest_row[0] if latest_row else None
    latest_bar_ist = (
        datetime.fromtimestamp(latest_timestamp, timezone.utc)
        .astimezone(_INDIA_ZONE)
        .isoformat()
        if latest_timestamp
        else None
    )
    cache_metadata = {
        "cached_stocks": 0,
        "cached_bars": 0,
        "new_bars": 0,
        "updated_stocks": 0,
        "workers": 0,
        "latest_bar_ist": latest_bar_ist,
        "source_timezone": "Asia/Kolkata",
    }
    if not snapshot.empty:
        cached_by_symbol = {
            str(row.symbol).upper(): row
            for row in snapshot.itertuples(index=False)
        }
        snapshot_counts = {
            "cached_stocks": len(cached_by_symbol),
            "cached_bars": 0,
            "new_bars": 0,
            "updated_stocks": 0,
            "workers": 0,
            "latest_bar_ist": latest_bar_ist,
            "source_timezone": "Asia/Kolkata",
        }
        rows = []
        for record in records:
            cached = cached_by_symbol.get(record["symbol"])
            rows.append([
                record["symbol"],
                record.get("name", ""),
                record.get("sector", ""),
                record.get("industry", ""),
                _py(cached.price) if cached else None,
                _py(cached.change_pct) if cached else None,
                _py(cached.signal) if cached else None,
                _py(cached.adx) if cached else None,
                _py(cached.rvol) if cached else None,
                _py(cached.macd) if cached else None,
                _py(cached.stoch_rsi) if cached else None,
            ])
        refreshed_at = str(snapshot["refreshed_at"].iloc[0]) if "refreshed_at" in snapshot else datetime.now(timezone.utc).isoformat()
        return {
            "market": "nifty200",
            "label": cfg["label"],
            "currency": "INR",
            "interval": interval,
            "refreshed_at": refreshed_at,
            "n": len(rows),
            "cache": snapshot_counts,
            "columns": _INTRADAY_COLUMNS,
            "rows": rows,
        }

    rows = []
    cached_stocks = 0
    cached_bars = 0
    symbols = [record["symbol"] for record in records]
    # The 1m snapshot is already in the table, so this path only runs for the
    # other intervals — where the indicators must be recomputed from bars.
    indicator_rows = _compute_indicator_rows(
        symbols, interval, universe, _intraday_default_workers())
    cached_stocks = sum(1 for values in indicator_rows.values() if values)
    cached_bars = _intraday_bar_count(symbols, universe)

    for record in records:
        values = indicator_rows.get(record["symbol"].upper())
        if values is None:
            values = {
                "price": None, "signal": None, "change_pct": None, "adx": None,
                "rvol": None, "macd": None, "stoch_rsi": None,
            }
        merged = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "industry": record.get("industry", ""),
            **values,
        }
        rows.append([_py(merged[column["key"]]) for column in _INTRADAY_COLUMNS])

    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": "INR",
        "interval": interval,
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "n": len(rows),
        "cache": {
            "cached_stocks": cached_stocks,
            "cached_bars": cached_bars,
            "new_bars": 0,
            "updated_stocks": 0,
            "workers": 0,
        },
        "columns": _INTRADAY_COLUMNS,
        "rows": rows,
    }


# ---- intraday timing log ---------------------------------------------------
# Every intraday refresh (Live tick or Incremental Load) appends one row to
# data/logs/intraday_timings.json, so worker counts can be compared over time.
_TIMINGS_FILE = _LOGS_DIR / "intraday_timings.json"
_TIMINGS_LOCK = threading.Lock()
_TIMINGS_LIMIT = 500


def _read_timings() -> list[dict]:
    try:
        raw = json.loads(_TIMINGS_FILE.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return []
    return raw if isinstance(raw, list) else []


def _record_intraday_timing(universe: str | None, started_at: datetime,
                            seconds: float, workers: int, ok: bool,
                            phases: dict | None = None) -> None:
    """Append one timing row (best effort; never masks the job's own result)."""
    try:
        cfg = _universe_config(universe)
    except ValueError:
        return
    row = {
        "universe": cfg["key"],
        "started_at": started_at.isoformat(timespec="seconds"),
        "seconds": round(float(seconds), 3),
        "workers": int(workers),
        "ok": bool(ok),
    }
    if phases:
        row["phases"] = phases
    try:
        with _TIMINGS_LOCK:
            rows = _read_timings()
            rows.append(row)
            rows = rows[-_TIMINGS_LIMIT:]
            _LOGS_DIR.mkdir(parents=True, exist_ok=True)
            temp = _TIMINGS_FILE.with_suffix(".json.tmp")
            temp.write_text(json.dumps(rows, indent=2), encoding="utf-8")
            os.replace(temp, _TIMINGS_FILE)
    except OSError:
        pass


@app.get("/api/intraday/timings")
def intraday_timings(universe: str | None = None, limit: int = 200):
    """Timing history for the Log chart, oldest first."""
    rows = _read_timings()
    if universe:
        rows = [r for r in rows if r.get("universe") == universe]
    limit = max(1, min(int(limit or 200), _TIMINGS_LIMIT))
    return {"timings": rows[-limit:]}


@app.delete("/api/intraday/timings")
def clear_intraday_timings(universe: str | None = None):
    """Clear the timing history (all universes, or just one)."""
    with _TIMINGS_LOCK:
        rows = _read_timings()
        if universe:
            rows = [r for r in rows if r.get("universe") != universe]
        else:
            rows = []
        try:
            _LOGS_DIR.mkdir(parents=True, exist_ok=True)
            temp = _TIMINGS_FILE.with_suffix(".json.tmp")
            temp.write_text(json.dumps(rows, indent=2), encoding="utf-8")
            os.replace(temp, _TIMINGS_FILE)
        except OSError as exc:
            return JSONResponse(
                {"ok": False, "error": f"Could not clear timings: {exc}"},
                status_code=500,
            )
    return {"ok": True, "remaining": len(rows)}


def _run_intraday_job(job_id: str, interval: str, workers: int,
                      universe: str | None = None) -> None:
    started_at = datetime.now(timezone.utc)
    started_monotonic = time.monotonic()
    timings: dict = {}
    try:
        result = _build_intraday_response(
            interval, workers,
            progress=lambda done, total: _update_job(
                job_id, progress=min(99, int(done * 100 / total)),
            ),
            universe=universe,
            timings=timings,
        )
        cache = result["cache"]
        log = (
            f"{result['label']} cached (" +
            f"{cache['cached_stocks']} stocks, {cache['new_bars']} new 1-minute bars, " +
            f"{cache['workers']} workers)."
        )
        _record_intraday_timing(
            universe, started_at, time.monotonic() - started_monotonic, workers,
            ok=True, phases=timings.get("phases"),
        )
        _update_job(
            job_id, status="completed", ok=True, progress=100,
            log=log, data=result,
        )
    except Exception as exc:
        _record_intraday_timing(
            universe, started_at, time.monotonic() - started_monotonic, workers,
            ok=False, phases=timings.get("phases"),
        )
        message = f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"
        _write_error_report(
            f"intraday_errors_{_universe_config(universe)['error_prefix']}.json", {
                "interval": interval,
                "workers": workers,
                "error": message,
                "at": datetime.now(timezone.utc).isoformat(),
            })
        _update_job(
            job_id, status="failed", ok=False, error=message,
        )


def _resolve_universe(universe: str | None) -> str | JSONResponse:
    """Validate a universe key, answering 404 for an unknown list."""
    try:
        return _universe_config(universe)["key"]
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)


def _start_intraday_job(interval: str, workers: int | None,
                        universe: str | None) -> JSONResponse:
    """Validate the request and start a progress-reporting intraday refresh."""
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    key = _resolve_universe(universe)
    if isinstance(key, JSONResponse):
        return key
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    return _start_progress_job(_run_intraday_job, interval, worker_count,
                               key, key="intraday-" + key)


def _run_intraday_sync(interval: str, workers: int | None,
                       universe: str | None,
                       force: bool = False) -> dict | JSONResponse:
    """Synchronous intraday refresh, used by the Live polling path.

    Outside NSE trading hours Yahoo has no new bars, so the cached table is
    returned untouched and the whole download is skipped. `force=True` (the
    Incremental Load button) always goes to Yahoo.
    """
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    key = _resolve_universe(universe)
    if isinstance(key, JSONResponse):
        return key
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    if not force and not _nse_market_open():
        # Live tick with the market shut: serve the cache, touch nothing.
        result = _build_cached_intraday_response(interval, key)
        result["market_closed"] = True
        return result
    started_at = datetime.now(timezone.utc)
    started_monotonic = time.monotonic()
    timings: dict = {}
    try:
        result = _build_intraday_response(
            interval, worker_count, universe=key, timings=timings)
        _record_intraday_timing(
            key, started_at, time.monotonic() - started_monotonic, worker_count,
            ok=True, phases=timings.get("phases"),
        )
        return result
    except Exception as exc:
        _record_intraday_timing(
            key, started_at, time.monotonic() - started_monotonic, worker_count,
            ok=False, phases=timings.get("phases"),
        )
        message = f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"
        _write_error_report(
            f"intraday_errors_{_universe_config(key)['error_prefix']}.json", {
                "interval": interval,
                "workers": worker_count,
                "error": message,
                "at": datetime.now(timezone.utc).isoformat(),
            })
        return JSONResponse({"error": message}, status_code=502)


@app.get("/api/intraday/universes")
def intraday_universes():
    """The Index dropdown: every ticker list in data/, alphabetically."""
    return {
        "universes": [
            {"key": key, "label": key, **_universe_status(key)}
            for key in _universe_keys()
        ],
        "default": _DEFAULT_UNIVERSE,
    }


@app.post("/api/intraday/{universe}/jobs")
def start_intraday_universe_job(universe: str, interval: str = "1m",
                                workers: int | None = None,
                                force: bool = True):
    """Start an intraday refresh for one universe; poll the shared job status.

    This is the Incremental Load button, so it defaults to `force=true` and
    always contacts Yahoo.
    """
    return _start_intraday_job(interval, workers, universe)


@app.post("/api/intraday/{universe}")
def intraday_universe(universe: str, interval: str = "5m",
                      workers: int | None = None, force: bool = False):
    """Refresh and cache one universe's 1-minute bars, then return indicators.

    `force=true` (the Incremental Load button) always contacts Yahoo; the Live
    poll leaves it off so a closed market costs nothing.
    """
    return _run_intraday_sync(interval, workers, universe, force=force)


@app.get("/api/intraday/{universe}/cache")
def intraday_universe_cache(universe: str, interval: str = "1m"):
    """The cached table for one universe, without contacting Yahoo."""
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    key = _resolve_universe(universe)
    if isinstance(key, JSONResponse):
        return key
    try:
        return _build_cached_intraday_response(interval, key)
    except Exception as exc:
        return JSONResponse(
            {"error": f"SQLite intraday cache read failed: {type(exc).__name__}: {exc}"},
            status_code=500,
        )


def _universe_status(universe: str) -> dict:
    """Whether one intraday universe's ticker list and cache exist on disk."""
    cfg = _universe_config(universe)
    list_ready = False
    if cfg["detail"].exists():
        try:
            records = json.loads(cfg["detail"].read_text(encoding="utf-8"))
            list_ready = isinstance(records, list) and bool(records)
        except (OSError, ValueError):
            list_ready = False

    # `cache_ready` means the cache file exists (the list refresh creates it
    # with an empty schema). `cache_has_bars` says whether the incremental load
    # has actually filled it, which is what the first-run flow waits for.
    cache_exists = cfg["cache"].exists()
    cache_has_bars = False
    if cache_exists:
        try:
            connection = sqlite3.connect(
                f"file:{cfg['cache'].as_posix()}?mode=ro", uri=True, timeout=10
            )
            try:
                cache_has_bars = connection.execute(
                    "SELECT 1 FROM minute_bars LIMIT 1"
                ).fetchone() is not None
            finally:
                connection.close()
        except sqlite3.Error:
            cache_has_bars = False

    return {
        "list_ready": list_ready,
        "cache_ready": cache_exists,
        "cache_has_bars": cache_has_bars,
    }


@app.get("/api/intraday/status")
def intraday_status():
    """Readiness of every intraday universe plus the daily markets.

    The first-run prompts use this to mark completed steps, so a user who has
    already generated the files sees the flow resume at the right step.
    """
    universes = {
        key: _universe_status(key) for key in _universe_keys()
    }
    fno = universes.get(_DEFAULT_UNIVERSE, {"list_ready": False, "cache_ready": False})
    return {
        # Flat F&O keys are kept for the existing Intraday-FNO prompt.
        "fno_list_ready": fno["list_ready"],
        "intraday_cache_ready": fno["cache_ready"],
        "universes": universes,
        # Daily markets: the index list (SNP 500.json / NIFTY 500.json) and the scan table
        # (SNP 500.parquet / NIFTY 500.parquet). The first-run prompt uses these to show the same
        # guided flow as Intraday-FNO when a market has never been loaded.
        "markets": {
            market: {
                "list_ready": MARKETS[market]["detail"].exists(),
                "table_ready": MARKETS[market]["table"].exists(),
            }
            for market in ("us", "india")
        },
    }


# ---- chart data -----------------------------------------------------------
# Resample rule per interval. Anything coarser than daily is aggregated from
# the daily cache; NIFTY 200 intraday bars are fetched separately from Yahoo.
_RESAMPLE = {"1D": None, "1W": "W-FRI", "1M": "ME"}


def _chart_time(timestamp, intraday: bool):
    if not intraday:
        return pd.Timestamp(timestamp).strftime("%Y-%m-%d")
    t = pd.Timestamp(timestamp)
    if t.tzinfo is None:
        t = t.tz_localize("Asia/Kolkata")
    return int(t.timestamp())


def _series(index, values, nd=2, intraday: bool = False):
    """[(date, value)] -> [{time, value}] with NaN dropped (Lightweight Charts
    rejects nulls, so gaps are simply omitted)."""
    out = []
    for t, v in zip(index, values):
        if v is None or pd.isna(v):
            continue
        out.append({
            "time": _chart_time(t, intraday),
            "value": round(float(v), nd),
        })
    return out


def _chart_payload(market: str, symbol: str, currency: str, interval: str,
                   df: pd.DataFrame, intraday: bool = False) -> dict | JSONResponse:
    df.index = pd.to_datetime(df.index)
    if not intraday:
        df.index = df.index.tz_localize(None).normalize()
    df = df.sort_index()
    # Yahoo writes a placeholder row for the session that is still trading:
    # Volume is filled in but Open/High/Low/Close are NaN. Those NaNs cannot be
    # JSON-encoded (Starlette's JSONResponse uses allow_nan=False), so one such
    # row used to turn the whole chart request into a plain-text 500. Drop any
    # bar without a complete OHLC set and de-duplicate the index.
    df = df.dropna(subset=["Open", "High", "Low", "Close"])
    df = df[~df.index.duplicated(keep="last")]
    has_volume = "Volume" in df.columns
    if has_volume:
        df["Volume"] = df["Volume"].fillna(0)
    elif intraday:
        df["Volume"] = 0
    if df.empty:
        return JSONResponse(
            {"error": f"no usable price data for {symbol}"}, status_code=404)

    rule = None if intraday else _RESAMPLE.get(interval.upper())
    if rule:
        df = df.resample(rule).agg({
            "Open": "first", "High": "max", "Low": "min",
            "Close": "last", "Volume": "sum",
        })
        # A week/month with no trading days aggregates to all-NaN; drop it.
        df = df.dropna(subset=["Open", "High", "Low", "Close"])

    if df.empty:
        return JSONResponse(
            {"error": f"no usable price data for {symbol}"}, status_code=404)

    close = df["Close"]
    vol = df["Volume"].fillna(0) if has_volume or intraday else None
    candles = [{
        "time": _chart_time(t, intraday),
        "open": round(float(o), 2), "high": round(float(h), 2),
        "low": round(float(l), 2), "close": round(float(c), 2),
    } for t, o, h, l, c in zip(df.index, df["Open"], df["High"],
                               df["Low"], df["Close"])]
    volume = [] if vol is None else [
        {"time": _chart_time(t, intraday), "value": int(v),
         "color": "#26a69a80" if c >= o else "#ef535080"}
        for t, o, c, v in zip(df.index, df["Open"], df["Close"], vol)
    ]

    # Indicators on the displayed series (same length as the candles).
    sma20 = close.rolling(20).mean()
    sma50 = close.rolling(50).mean()
    sma200 = close.rolling(200).mean()

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    rs = gain / loss.replace(0, np.nan)
    rsi14 = 100 - 100 / (1 + rs)

    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    macd_line = ema12 - ema26
    macd_sig = macd_line.ewm(span=9, adjust=False).mean()
    macd_hist = macd_line - macd_sig

    return {
        "market": market,
        "symbol": symbol,
        "currency": currency,
        "interval": interval.upper(),
        "bars": len(candles),
        "candles": candles,
        "volume": volume,
        "sma20": _series(df.index, sma20, intraday=intraday),
        "sma50": _series(df.index, sma50, intraday=intraday),
        "sma200": _series(df.index, sma200, intraday=intraday),
        "rsi14": _series(df.index, rsi14, 1, intraday),
        "macd": _series(df.index, macd_line, 4, intraday),
        "macdSignal": _series(df.index, macd_sig, 4, intraday),
        "macdHist": _series(df.index, macd_hist, 4, intraday),
    }


# The Intraday tab charts one universe at a time. The UI sends the universe key
# as the chart market, so any list in data/ works without a lookup table.
def _chart_universe(market: str) -> str | None:
    """The universe key when `market` names an intraday list, else None."""
    try:
        return _universe_config(market)["key"]
    except ValueError:
        return None


@app.get("/api/prices/{market}/{symbol}")
def prices(market: str, symbol: str, interval: str = "1D"):
    """OHLCV and indicators for a ticker's chart interval."""
    universe = _chart_universe(market)
    if universe is not None:
        interval = str(interval).strip().lower()
        if interval not in _INTRADAY_INTERVALS:
            return JSONResponse(
                {"error": "Intraday chart interval must be 1m, 2m, or 5m"},
                status_code=400,
            )
        try:
            df = _intraday_bars(symbol, interval, universe)
        except Exception as exc:
            return JSONResponse(
                {"error": f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"},
                status_code=502,
            )
        if df is None:
            return JSONResponse(
                {"error": f"no intraday price data for {symbol}"},
                status_code=404,
            )
        return _chart_payload(market, symbol, "INR", interval, df, intraday=True)

    if market not in MARKETS:
        return JSONResponse({"error": f"unknown market '{market}'"}, status_code=404)
    cfg = MARKETS[market]
    p = cfg["prices"] / f"{symbol}.parquet"
    if not p.exists():
        return JSONResponse(
            {"error": f"no price data for {symbol}"}, status_code=404)
    return _chart_payload(
        market, symbol, cfg["currency"], interval, pd.read_parquet(p))


# ---- strategies / indicators ----------------------------------------------
# Every module under src/indicators that exposes INDICATOR + compute() is
# auto-registered (see src/indicators/__init__.py). The UI lists them under the
# "Custom" group of the indicator menu and fetches one's overlay from
# /api/strategies/{id}/apply.

def _load_bars(market: str, symbol: str, interval: str) -> pd.DataFrame | None:
    """The same OHLC frame the chart shows, so overlays line up with candles."""
    universe = _chart_universe(market)
    if universe is not None:
        if interval not in _INTRADAY_INTERVALS:
            return None
        return _intraday_bars(symbol, interval, universe)
    if market not in MARKETS:
        return None
    p = MARKETS[market]["prices"] / f"{symbol}.parquet"
    if not p.exists():
        return None

    df = pd.read_parquet(p)
    df.index = pd.to_datetime(df.index).tz_localize(None).normalize()
    df = df.sort_index()
    df = df.dropna(subset=["Open", "High", "Low", "Close"])
    df = df[~df.index.duplicated(keep="last")]
    if "Volume" in df.columns:
        df["Volume"] = df["Volume"].fillna(0)

    rule = _RESAMPLE.get(interval.upper())
    if rule:
        df = df.resample(rule).agg({
            "Open": "first", "High": "max", "Low": "min",
            "Close": "last", "Volume": "sum",
        })
        df = df.dropna(subset=["Open", "High", "Low", "Close"])
    return df if not df.empty else None


@app.get("/api/strategies")
def strategies() -> dict:
    """Catalogue of every indicator in src/indicators, for the Strategy menu."""
    return {"strategies": indicator_catalogue()}


@app.get("/api/strategies/{indicator_id}/apply")
def apply_strategy(indicator_id: str, market: str, symbol: str,
                   interval: str = "1D", params: str | None = None):
    """Run one indicator over one ticker and return its overlay payload.

    `params` is an optional JSON object overriding the indicator's defaults,
    e.g. `?params={"swingLength":20}`.
    """
    if market not in MARKETS and _chart_universe(market) is None:
        return JSONResponse({"error": f"unknown market '{market}'"}, status_code=404)

    df = _load_bars(market, symbol, interval)
    if df is None:
        return JSONResponse(
            {"error": f"no price data for {symbol}"}, status_code=404)

    overrides: dict = {}
    if params:
        try:
            overrides = json.loads(params)
            if not isinstance(overrides, dict):
                raise ValueError("params must be a JSON object")
        except Exception as exc:
            return JSONResponse(
                {"error": f"bad params: {exc}"}, status_code=400)

    try:
        result = indicator_compute(indicator_id, df, overrides)
    except Exception as exc:
        return JSONResponse(
            {"error": f"{type(exc).__name__}: {exc}"}, status_code=500)
    if result is None:
        return JSONResponse(
            {"error": f"unknown strategy '{indicator_id}'"}, status_code=404)

    return {
        "market": market,
        "symbol": symbol,
        "interval": interval.upper(),
        "strategy": indicator_id,
        "bars": int(len(df)),
        "overlay": result,
    }


# catch-all so unknown /api/... paths get a JSON 404 (not the frontend index.html)
@app.get("/api/{path:path}")
def api_not_found(path: str):
    return JSONResponse({"error": "not found"}, status_code=404)


@app.get("/")
def index() -> HTMLResponse:
    """Serve the Trading UI (React + Tailwind single-page app)."""
    html_path = ROOT / "Trading.html"
    if html_path.exists():
        return HTMLResponse(html_path.read_text(encoding="utf-8"))
    return HTMLResponse("<h1>Trading.html not found</h1>", status_code=404)


@app.get("/logo.png")
def logo() -> FileResponse:
    """App logo + splash animation source (lives with the other static assets)."""
    return FileResponse(ROOT / "cdn" / "logo.png")


@app.get("/cdn/{name:path}")
def cdn(name: str) -> FileResponse:
    """Serve the locally-cached frontend libraries (see /cdn).

    Everything is pinned and cached so the app never needs the internet:
    react 19.3.1 + react-dom 19.3.1 (React 19 ships no UMD build, so these
    are the official CommonJS production builds wrapped into browser globals
    by src/update_cdn.py), tailwind 4.3.5 (official browser build), Tabulator
    6.7.1 (MIT, UMD) which renders the data table, Lightweight Charts
    5.2.1 (standalone) for the chart modal, and talib-web 0.1.3
    (UMD + talib.wasm) for indicators.
    """
    f = (ROOT / "cdn" / name).resolve()
    if not f.is_relative_to((ROOT / "cdn").resolve()) or not f.is_file():
        return JSONResponse({"error": "not found"}, status_code=404)
    return FileResponse(f)


if __name__ == "__main__":
    # The indicator process pool is a module-level singleton; stop it with the
    # server so no orphaned workers outlive the app.
    import atexit

    atexit.register(_shutdown_indicator_pool)
    uvicorn.run(app, host="127.0.0.1", port=8500)