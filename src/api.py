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
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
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
_FNO_INDIA_DETAIL = ROOT / "data" / "ticker_in_fno.json"
_FNO_BHAVCOPY = ROOT / "data" / "Bhav.csv"
_FNO_INDEX_YAHOO_SYMBOLS = {
    "BANKNIFTY": "^NSEBANK",
    "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
    "MIDCPNIFTY": "NIFTY_MID_SELECT.NS",
    "NIFTY": "^NSEI",
    "NIFTYFPI": "NIFTY_FPI_150.NS",
    "NIFTYNXT50": "^NSMIDCP",
}
_INTRADAY_LOCK = threading.Lock()
_INTRADAY_CACHE_DB = ROOT / "data" / "tickers_in_fno.sqlite3"
_INTRADAY_INTERVALS = {"1m", "2m", "5m"}
_INTRADAY_HISTORY_DAYS = 5
_INDIA_ZONE = ZoneInfo("Asia/Kolkata")
_INTRADAY_MAX_WORKERS = os.cpu_count() or 1
_INTRADAY_OVERLAP_SECONDS = 120
_INTRADAY_COLUMNS = [
    {"key": "symbol", "label": "Ticker", "kind": "text"},
    {"key": "name", "label": "Name", "kind": "text"},
    {"key": "sector", "label": "Sector", "kind": "text"},
    {"key": "industry", "label": "Industry", "kind": "text"},
    {"key": "price", "label": "Price (INR)", "kind": "num", "dec": 2},
    {"key": "buy", "label": "Buy", "kind": "text"},
    {"key": "sell", "label": "Sell", "kind": "text"},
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
    return JSONResponse({
        "ok": proc.returncode == 0,
        "returncode": proc.returncode,
        "log": "\n".join(lines).strip(),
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
            _update_job(
                job_id, status="failed", ok=False, error=error, log=log_text,
            )
    except Exception as exc:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
        message = f"{type(exc).__name__}: {exc}"
        log_text = "\n".join(output).strip()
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
        if _INTRADAY_CACHE_DB.exists():
            connection = _open_intraday_cache()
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
            f"data/ticker_in_fno.json (Bhavcopy trade date {trade_date}, "
            f"{worker_count} workers)."
        ),
        "count": len(records),
        "trade_date": trade_date,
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
    if market == "nifty200":
        records = _fno_records()
        columns = [
            {"key": "symbol", "label": "Ticker", "kind": "text"},
            {"key": "name", "label": "Name", "kind": "text"},
            {"key": "sector", "label": "Sector", "kind": "text"},
            {"key": "industry", "label": "Industry", "kind": "text"},
        ]
        return {
            "market": market,
            "label": "Intraday-FNO",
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


def _fno_records() -> list[dict]:
    """Load the complete F&O universe and normalize its display metadata."""
    if not _FNO_INDIA_DETAIL.exists():
        raise FileNotFoundError(
            f"{_FNO_INDIA_DETAIL.name} was not found; refresh the F&O India list first"
        )
    records = json.loads(_FNO_INDIA_DETAIL.read_text(encoding="utf-8"))
    if not isinstance(records, list) or not records:
        raise ValueError(f"{_FNO_INDIA_DETAIL.name} is empty or invalid")
    normalized_records = []
    for record in records:
        if not isinstance(record, dict) or not record.get("symbol"):
            raise ValueError(f"{_FNO_INDIA_DETAIL.name} contains an invalid ticker record")
        company_name = str(record.get("company_name") or "").strip()
        normalized_records.append({
            "symbol": str(record["symbol"]).strip().upper(),
            "name": company_name.removesuffix(" Limited").rstrip(),
            "sector": record.get("sector") or "",
            "industry": record.get("industry") or "",
        })
    return normalized_records


def _signal_state(bars: pd.DataFrame) -> str | None:
    """Latest Pine "Shama ORB, VWAP, EMA5 + MACD" signal state.

    Only the EMA(5)/VWAP crossover state machine drives the signal — the ORB
    lines and MACD plots in the script are display-only and never feed it.
    Returns "buy" while the most recent crossover is EMA5 above VWAP, "sell"
    while it is below, and None when there is no crossover yet.
    """
    close = bars["Close"]
    volume = bars["Volume"].fillna(0)
    if len(close) < 2:
        return None

    ema5 = close.ewm(span=5, adjust=False).mean()
    # ta.vwap() is session-anchored, so accumulate per NSE trading day.
    session = bars.index.tz_convert(_INDIA_ZONE).date
    traded = close * volume
    vwap = (
        traded.groupby(session).cumsum()
        / volume.groupby(session).cumsum().replace(0, np.nan)
    )

    above = ema5 > vwap
    below = ema5 < vwap
    buy_condition = above & ~above.shift(1, fill_value=False)
    sell_condition = below & ~below.shift(1, fill_value=False)

    last_signal = ""
    for is_buy, is_sell in zip(buy_condition, sell_condition):
        if is_buy and last_signal != "buy":
            last_signal = "buy"
        elif is_sell and last_signal != "sell":
            last_signal = "sell"
    return last_signal or None


def _intraday_indicators(bars: pd.DataFrame) -> dict:
    """Compute the latest ADX, relative volume, MACD line, Stoch RSI, and signals."""
    high, low, close = bars["High"], bars["Low"], bars["Close"]
    volume = bars["Volume"].fillna(0)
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
    adx = dx.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()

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
        "buy": "buy" if signal == "buy" else None,
        "sell": "sell" if signal == "sell" else None,
        "adx": adx.iloc[-1],
        "rvol": relative_volume.iloc[-1],
        "macd": macd_line.iloc[-1],
        "stoch_rsi": stoch_rsi.iloc[-1],
    }


def _intraday_max_workers() -> int:
    """Keep the network-bound Yahoo worker pool bounded on every machine."""
    return max(1, os.cpu_count() or 1)


def _intraday_default_workers() -> int:
    return min(8, _intraday_max_workers())


def _open_intraday_cache() -> sqlite3.Connection:
    _INTRADAY_CACHE_DB.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(_INTRADAY_CACHE_DB, timeout=30)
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
            adx REAL,
            rvol REAL,
            macd REAL,
            stoch_rsi REAL,
            refreshed_at TEXT NOT NULL,
            PRIMARY KEY (interval, symbol)
        )
        """
    )
    # Older caches predate the Buy column; add it in place.
    columns = {
        row[1] for row in connection.execute("PRAGMA table_info(intraday_table)")
    }
    if "buy" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN buy TEXT")
    if "sell" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN sell TEXT")
    return connection


def _read_intraday_cache(symbol: str) -> pd.DataFrame | None:
    if not _INTRADAY_CACHE_DB.exists():
        return None
    connection = sqlite3.connect(_INTRADAY_CACHE_DB, timeout=30)
    try:
        bars = pd.read_sql_query(
            """
            SELECT timestamp, open, high, low, close, volume
            FROM minute_bars WHERE symbol = ? ORDER BY timestamp
            """,
            connection,
            params=(symbol.upper(),),
        )
    finally:
        connection.close()
    if bars.empty:
        return None
    bars.index = pd.to_datetime(bars.pop("timestamp"), unit="s", utc=True)
    bars.columns = ["Open", "High", "Low", "Close", "Volume"]
    return bars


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
                         progress: Callable[[int, int], None] | None = None) -> dict:
    records = records if records is not None else _fno_records()
    symbols = [record["symbol"] for record in records]
    if not symbols:
        raise ValueError("F&O India list contains no ticker symbols")
    yahoo_symbols = {
        symbol: _FNO_INDEX_YAHOO_SYMBOLS.get(symbol, symbol + ".NS")
        for symbol in symbols
    }

    with _INTRADAY_LOCK:
        connection = _open_intraday_cache()
        try:
            cutoff = _india_session_cutoff()
            placeholders = ",".join("?" for _ in symbols)
            latest = dict(connection.execute(
                f"SELECT symbol, MAX(timestamp) FROM minute_bars "
                f"WHERE symbol IN ({placeholders}) GROUP BY symbol",
                symbols,
            ).fetchall())

            full_symbols = [
                symbol for symbol in symbols
                if latest.get(symbol) is None or latest[symbol] < cutoff
            ]
            incremental_symbols = [
                symbol for symbol in symbols
                if latest.get(symbol) is not None and latest[symbol] >= cutoff
            ]

            batches = []
            downloaded_count = 0
            if full_symbols:
                downloaded = _download_intraday_batch(
                    [yahoo_symbols[symbol] for symbol in full_symbols], workers
                )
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
                downloaded = _download_intraday_batch(
                    [yahoo_symbols[symbol] for symbol in incremental_symbols],
                    workers,
                    start=start,
                )
                batches.append((incremental_symbols, downloaded))
                downloaded_count += len(incremental_symbols)
                if progress:
                    progress(downloaded_count, len(symbols) * 3)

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
            if not cached_bars:
                raise RuntimeError("Yahoo Finance returned no NIFTY 200 1-minute data")
            latest_timestamp = connection.execute(
                f"SELECT MAX(timestamp) FROM minute_bars "
                f"WHERE symbol IN ({placeholders})",
                symbols,
            ).fetchone()[0]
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
        finally:
            connection.close()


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


def _intraday_bars(symbol: str, interval: str) -> pd.DataFrame | None:
    """Read NIFTY 200 bars exclusively from the rolling SQLite cache."""
    if interval not in _INTRADAY_INTERVALS:
        raise ValueError("interval must be one of 1m, 2m, or 5m")
    records = _fno_records()
    record = next(
        (item for item in records if item["symbol"] == symbol.upper()), None
    )
    if record is None:
        return None

    bars = _read_intraday_cache(record["symbol"])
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


def _build_intraday_response(interval: str, workers: int,
                             progress: Callable[[int, int], None] | None = None) -> dict:
    records = _fno_records()
    cache = _sync_intraday_cache(workers, records, progress)
    rows = []
    snapshot_rows = []
    total = max(1, len(records) * 3)
    for done, record in enumerate(records, 1):
        bars = _read_intraday_cache(record["symbol"])
        if bars is not None:
            bars = _resample_intraday_bars(bars, interval)
        try:
            if bars is None or bars.empty:
                raise KeyError("no cached bars")
            indicators = _intraday_indicators(bars)
            price = bars["Close"].iloc[-1]
        except (KeyError, ValueError):
            indicators = {
                "buy": None, "sell": None, "adx": None, "rvol": None,
                "macd": None, "stoch_rsi": None,
            }
            price = None

        values = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "industry": record.get("industry", ""),
            "price": price,
            **indicators,
        }
        rows.append([_py(values[column["key"]]) for column in _INTRADAY_COLUMNS])
        snapshot_rows.append((
            interval,
            record["symbol"],
            record.get("name", ""),
            record.get("sector", ""),
            _py(values["price"]),
            _py(values["adx"]),
            _py(values["rvol"]),
            _py(values["macd"]),
            _py(values["stoch_rsi"]),
            _py(values["buy"]),
            _py(values["sell"]),
            datetime.now(timezone.utc).isoformat(),
        ))
        if progress:
            progress(len(records) * 2 + done, total)

    connection = _open_intraday_cache()
    try:
        connection.execute("DELETE FROM intraday_table WHERE interval = ?", (interval,))
        connection.executemany(
            """
            INSERT INTO intraday_table
            (interval, symbol, name, sector, price, adx, rvol, macd, stoch_rsi,
             buy, sell, refreshed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            snapshot_rows,
        )
        connection.commit()
    finally:
        connection.close()

    return {
        "market": "nifty200",
        "label": "Intraday-FNO",
        "currency": "INR",
        "interval": interval,
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "n": len(rows),
        "cache": cache,
        "columns": _INTRADAY_COLUMNS,
        "rows": rows,
    }


def _build_cached_intraday_response(interval: str) -> dict:
    """Build the table from SQLite without contacting Yahoo or spawning workers."""
    records = _fno_records()
    connection = _open_intraday_cache()
    try:
        snapshot = pd.read_sql_query(
            """
            SELECT symbol, name, sector, price, adx, rvol, macd, stoch_rsi, buy,
                   sell, refreshed_at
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
                _py(cached.buy) if cached else None,
                _py(cached.sell) if cached else None,
                _py(cached.adx) if cached else None,
                _py(cached.rvol) if cached else None,
                _py(cached.macd) if cached else None,
                _py(cached.stoch_rsi) if cached else None,
            ])
        refreshed_at = str(snapshot["refreshed_at"].iloc[0]) if "refreshed_at" in snapshot else datetime.now(timezone.utc).isoformat()
        return {
            "market": "nifty200",
            "label": "Intraday-FNO",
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
    bars_by_symbol: dict[str, pd.DataFrame] = {}
    if _INTRADAY_CACHE_DB.exists():
        symbols = [record["symbol"].upper() for record in records]
        placeholders = ",".join("?" for _ in symbols)
        connection = sqlite3.connect(_INTRADAY_CACHE_DB, timeout=30)
        try:
            cached = pd.read_sql_query(
                f"""
                WITH ranked AS (
                    SELECT symbol, timestamp, open, high, low, close, volume,
                           ROW_NUMBER() OVER (
                               PARTITION BY symbol
                               ORDER BY timestamp DESC
                           ) AS row_number
                    FROM minute_bars
                    WHERE symbol IN ({placeholders})
                )
                SELECT symbol, timestamp, open, high, low, close, volume
                FROM ranked
                WHERE row_number <= 300
                ORDER BY symbol, timestamp
                """,
                connection,
                params=symbols,
            )
        finally:
            connection.close()
        if not cached.empty:
            cached["timestamp"] = pd.to_datetime(cached.pop("timestamp"), unit="s", utc=True)
            cached = cached.rename(columns={
                "open": "Open", "high": "High", "low": "Low",
                "close": "Close", "volume": "Volume",
            })
            for symbol, group in cached.groupby("symbol", sort=False):
                frame = group.set_index("timestamp")[["Open", "High", "Low", "Close", "Volume"]]
                bars_by_symbol[str(symbol).upper()] = frame

    for record in records:
        bars = bars_by_symbol.get(record["symbol"].upper())
        if bars is not None:
            cached_stocks += 1
            cached_bars += len(bars)
            bars = _resample_intraday_bars(bars, interval)
        try:
            if bars is None or bars.empty:
                raise KeyError("no cached bars")
            indicators = _intraday_indicators(bars)
            price = bars["Close"].iloc[-1]
        except (KeyError, ValueError):
            indicators = {
                "buy": None, "sell": None, "adx": None, "rvol": None,
                "macd": None, "stoch_rsi": None,
            }
            price = None

        values = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "industry": record.get("industry", ""),
            "price": price,
            **indicators,
        }
        rows.append([_py(values[column["key"]]) for column in _INTRADAY_COLUMNS])

    return {
        "market": "nifty200",
        "label": "Intraday-FNO",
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


def _run_intraday_job(job_id: str, interval: str, workers: int) -> None:
    try:
        result = _build_intraday_response(
            interval, workers,
            progress=lambda done, total: _update_job(
                job_id, progress=min(99, int(done * 100 / total)),
            ),
        )
        cache = result["cache"]
        log = (
            "Intraday - NIFTY 200 cached (" +
            f"{cache['cached_stocks']} stocks, {cache['new_bars']} new 1-minute bars, " +
            f"{cache['workers']} workers)."
        )
        _update_job(
            job_id, status="completed", ok=True, progress=100,
            log=log, data=result,
        )
    except Exception as exc:
        message = f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"
        _update_job(
            job_id, status="failed", ok=False, error=message,
        )


@app.post("/api/intraday/nifty200/jobs")
def start_intraday_nifty200_job(interval: str = "1m", workers: int | None = None):
    """Start an intraday refresh and return a job ID for progress polling."""
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    return _start_progress_job(_run_intraday_job, interval, worker_count,
                               key="intraday")


@app.post("/api/intraday/nifty200")
def intraday_nifty200(interval: str = "5m", workers: int | None = None):
    """Refresh and cache NIFTY 200 1-minute bars, then return table indicators."""
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    try:
        return _build_intraday_response(interval, worker_count)
    except Exception as exc:
        return JSONResponse(
            {"error": f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"},
            status_code=502,
        )


@app.get("/api/intraday/nifty200/status")
def intraday_nifty200_status():
    """Report whether the F&O ticker list and the intraday cache are ready.

    The first-run prompt uses this to mark completed steps, so a user who has
    already generated the files sees the flow resume at the right step.
    """
    fno_ready = False
    if _FNO_INDIA_DETAIL.exists():
        try:
            records = json.loads(_FNO_INDIA_DETAIL.read_text(encoding="utf-8"))
            fno_ready = isinstance(records, list) and bool(records)
        except (OSError, ValueError):
            fno_ready = False

    cache_ready = False
    if _INTRADAY_CACHE_DB.exists():
        try:
            connection = sqlite3.connect(_INTRADAY_CACHE_DB, timeout=10)
            try:
                cache_ready = connection.execute(
                    "SELECT 1 FROM minute_bars LIMIT 1"
                ).fetchone() is not None
            finally:
                connection.close()
        except sqlite3.Error:
            cache_ready = False

    return {
        "fno_list_ready": fno_ready,
        "intraday_cache_ready": cache_ready,
        # Daily markets: the index list (tickers_*.json) and the scan table
        # (table_*.parquet). The first-run prompt uses these to show the same
        # guided flow as Intraday-FNO when a market has never been loaded.
        "markets": {
            market: {
                "list_ready": MARKETS[market]["detail"].exists(),
                "table_ready": MARKETS[market]["table"].exists(),
            }
            for market in ("us", "india")
        },
    }


@app.get("/api/intraday/nifty200/cache")
def intraday_nifty200_cache(interval: str = "1m"):
    if interval not in _INTRADAY_INTERVALS:
        return JSONResponse(
            {"error": "interval must be one of 1m, 2m, or 5m"}, status_code=400
        )
    try:
        return _build_cached_intraday_response(interval)
    except Exception as exc:
        return JSONResponse(
            {"error": f"SQLite intraday cache read failed: {type(exc).__name__}: {exc}"},
            status_code=500,
        )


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


@app.get("/api/prices/{market}/{symbol}")
def prices(market: str, symbol: str, interval: str = "1D"):
    """OHLCV and indicators for a ticker's chart interval."""
    if market == "nifty200":
        interval = str(interval).strip().lower()
        if interval not in _INTRADAY_INTERVALS:
            return JSONResponse(
                {"error": "NIFTY 200 chart interval must be 1m, 2m, or 5m"},
                status_code=400,
            )
        try:
            df = _intraday_bars(symbol, interval)
        except Exception as exc:
            return JSONResponse(
                {"error": f"Yahoo Finance intraday fetch failed: {type(exc).__name__}: {exc}"},
                status_code=502,
            )
        if df is None:
            return JSONResponse(
                {"error": f"no intraday price data for NIFTY 200 ticker {symbol}"},
                status_code=404,
            )
        return _chart_payload("nifty200", symbol, "INR", interval, df, intraday=True)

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
    if market == "nifty200":
        if interval not in _INTRADAY_INTERVALS:
            return None
        return _intraday_bars(symbol, interval)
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
    if market not in MARKETS and market != "nifty200":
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
    uvicorn.run(app, host="127.0.0.1", port=8500)
