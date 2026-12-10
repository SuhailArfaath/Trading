"""Trading — FastAPI backend.

Serves the scan tables (built by `pixi run update-data`) as JSON,
plus the Trading.html frontend at the site root.

Run with:  pixi run ui   ->   http://localhost:8500

Endpoints:
    GET  /                              -> Trading.html (the UI)
    GET  /api/health                    -> {"status": "ok"}
    GET  /api/last-updated              -> per-market load stamps, per-action refresh stamps
    GET  /api/indices                   -> every list in data/indices/
    GET  /api/markets/{m}/scan          -> full scan table for one market or index
    GET  /api/prices/{m}/{symbol}       -> OHLCV + indicators for one ticker's chart
    GET  /api/strategies                -> registered indicator modules
    GET  /api/strategies/{id}/apply     -> one indicator's overlay for one ticker
    POST /api/load-indices/jobs         -> start a progress-reporting Load Indices
    POST /api/update-data/jobs          -> start a progress-reporting daily update
    GET  /api/update-data/jobs/{id}     -> read job progress/result
    GET  /api/intraday/universes        -> intraday lists + cache readiness
    GET  /api/intraday/status           -> readiness of every universe and daily market
    GET  /api/intraday/nifty200/config  -> CPU and Yahoo worker limits
    POST /api/intraday/{u}/jobs         -> start a progress-reporting intraday update
    POST /api/intraday/{u}              -> refresh cached bars + indicators
    GET  /api/intraday/{u}/cache        -> the cached table without hitting Yahoo
    GET  /api/intraday/timings          -> per-phase timings for the Logs chart
    DELETE /api/intraday/timings        -> clear the recorded timings
    GET  /logo.png                      -> the app logo
    GET  /cdn/{name}                    -> locally cached frontend libraries
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import queue
import re
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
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
    DB_DIR,
    REFRESH_KEYS,
    ROOT,
    Load_Indices as load_indices_lists,
    market_config,
    market_keys,
    market_last_bar_date,
    read_market_last_updated,
    read_refresh_last_updated,
)
import storage  # noqa: E402
from indicators import catalogue as indicator_catalogue  # noqa: E402
from indicators import compute as indicator_compute  # noqa: E402

# The BullBot chat lives in AI/ and answers with GitHub Copilot.
sys.path.insert(0, str(ROOT / "AI"))
import deepagent  # noqa: E402

app = FastAPI(title="Trading")
log = logging.getLogger("trading.api")

# Symbols already reported as lacking daily history. A single scan touches every
# symbol, so without this the failure report would be rewritten hundreds of
# times per refresh and bury the first, useful entry.
_SHORT_HISTORY_REPORTED: set[str] = set()

# ADX(14) needs 14 sessions, RVOL(20) needs 21 and Stoch RSI needs ~36 before
# every cell resolves. Below this the computed frame is treated as incomplete
# and the scan table fills the gaps it cannot cover.
_DAILY_INDICATOR_MIN_BARS = 20
# How much daily history the indicator code reads. The longest window is
# Stoch RSI's ~36 sessions, so 300 leaves a wide margin while cutting the read
# from the ticker's full history (1,700+ rows) to a few hundred — measured at
# 2.4ms per ticker instead of 13.0ms.
_DAILY_READ_LIMIT = 300

# Per-process cache of the daily scan table's indicator columns, keyed by file
# path and mtime so an `update-data` run is picked up without a restart.
_SCAN_INDICATOR_CACHE: tuple[Path, int, dict[str, dict]] | None = None
_SCAN_INDICATOR_LOCK = threading.Lock()

_UPDATE_JOB_LOCK = threading.Lock()
_UPDATE_JOBS: dict[str, dict] = {}
# One running job per key ("us", "india", "intraday", ...) so the S&P 500 and
# NIFTY 500 incremental loads never block each other.
_ACTIVE_UPDATE_JOBS: dict[str, str] = {}
_PROGRESS_LINE = re.compile(r"PROGRESS:(\d+)/(\d+)")
_UPDATE_TIMEOUT_SECONDS = 1800
# Run stamps and failure reports live under data/logs/, so a stray log file can
# never be mistaken for a loadable cache.
_LOGS_DIR = ROOT / "data" / "logs"
# Every tradable universe "Load Indices" writes. The Investment and Intraday
# dropdowns are built from this folder, so a list appears in the UI as soon as
# its JSON exists — no code change needed.
_INDICES_DIR = ROOT / "data" / "indices"

# Intraday universes are discovered from the ticker-list JSON files in
# data/indices/. Each list owns a same-named SQLite cache under data/db/, so
# refreshing one universe never touches another. The universe key is the file
# stem ("FNO INDIA", "NIFTY 200", ...), which keeps the API stateless and lets
# a new list appear automatically.
_INTRADAY_LIST_SUFFIX = ".json"
# Files in data/indices/ that are not intraday universes. Only the run-stamp
# file is excluded: every index list is a valid intraday universe, so a JSON
# that exists in data/indices/ is always offered in the Intraday dropdown.
_NON_UNIVERSE_JSON = {
    "last_updated.json",
}
# The only lists offered in the Intraday dropdown, in this order. The other
# indices (INDIA Indices, INDIA ETF's, Commodities, Cryptos, Currency) are
# still loaded into data/indices/ and remain selectable in the Investment
# dropdown — they are just not intraday universes.
_INTRADAY_UNIVERSES = ("NIFTY 200", "NIFTY 500", "SNP 500")
# The F&O universe is the default, so existing callers keep their behaviour.
_DEFAULT_UNIVERSE = "FNO INDIA"
# Lists that are intraday-only: offered in the Intraday dropdown but not in the
# Investment one. NIFTY 200 is a trading universe, not an investment index.
_INVESTMENT_EXCLUDED = {"NIFTY 200"}
# Which daily market's bar database holds each intraday universe's official
# closes. The daily bars are the only local source of Yahoo's official close,
# which is what the table's % column must be measured against.
#
# Every universe resolves through `market_config()`, so a list the user just
# selected gets its own daily bars without an entry here. The two legacy
# markets keep their short keys because their scan databases are addressed
# that way.
_INTRADAY_DAILY_MARKET = {
    "FNO INDIA": "india",
    "NIFTY 200": "india",
    "SNP 500": "us",
    "NIFTY 500": "india",
}
# The reverse mapping: an indices key that is backed by a daily scan database.
# The Investment dropdown lists every indices JSON, so these two names must
# resolve to the scan table rather than to a plain ticker list.
_DAILY_MARKET_BY_INDEX = {
    "SNP 500": "us",
    "NIFTY 500": "india",
}


def _is_market(market: str | None) -> bool:
    """True when `market` names a loadable daily market.

    Covers the two original markets plus every index in data/indices/, so a
    list the user just selected can be loaded without a code change.
    """
    if not market:
        return False
    try:
        market_config(market)
    except KeyError:
        return False
    return True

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
# The combined view: daily candles for the long history, then the cached
# minute bars for the most recent sessions, stitched into one continuous
# series. It is a distinct interval so the daily and intraday paths stay
# untouched.
_COMBINED_INTERVAL = "1D+1m"


def _is_intraday_interval(interval: str | None) -> bool:
    """True for the minute intervals the intraday cache serves.

    The chart's period pills send "1M" for a monthly candle, which lowercases
    to "1m" — the same string as the one-minute interval. Only the exact
    lowercase form is intraday, so the caller's original casing decides:
    "1M" is monthly, "1m" is one minute.
    """
    return interval in _INTRADAY_INTERVALS
# Bumped whenever a column's derivation changes, so the Live reuse path cannot
# keep serving rows computed by the previous methodology.
#   v2: ADX, RVOL, MACD and Stoch RSI moved from intraday bars to daily candles.
#   v3: added the intraday Distance column (EMA(5) - session VWAP).
#   v4: % now uses the official close for both ends of the ratio.
#   v5: Price is the official close, and daily indicators are rebuilt from the
#       intraday cache instead of the gappy, partially-formed daily bars.
#   v6: RVOL uses the official traded volume, not the 1-minute sum that misses
#       the closing auction.
#   v7: Daily indicators fall back to the scan table when the chart database
#       has too few sessions, so ADX/RVOL/S-RSI stop coming back blank.
#   v8: VWAP, Distance and Signal reset on the universe's own exchange session,
#       so the S&P 500 no longer blanks its Signal column.
#   v9: The % column's session split follows the exchange too, so a US day is no
#       longer cut across two Indian dates.
_INDICATOR_VERSION = 9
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
    {"key": "price", "label": "Price", "kind": "num", "dec": 2},
    {"key": "change_pct", "label": "%", "kind": "pct", "dec": 2},
    {"key": "adx", "label": "ADX", "kind": "num", "dec": 2},
    {"key": "distance", "label": "Distance", "kind": "num", "dec": 2},
    {"key": "rvol", "label": "RVOL", "kind": "num", "dec": 2},
    {"key": "macd", "label": "MACD", "kind": "num", "dec": 4},
    {"key": "stoch_rsi", "label": "S-RSI", "kind": "num", "dec": 2},
    {"key": "signal", "label": "Signal", "kind": "signal"},
    # How many confirmed crossovers this ticker has produced, from the
    # signal_log. The counts are cumulative for the logged history, so they
    # show how active a name has been rather than just its current state.
    {"key": "buy_count", "label": "Buy #", "kind": "int"},
    {"key": "sell_count", "label": "Sell #", "kind": "int"},
]


def _intraday_columns(universe: str | None) -> list[dict]:
    """The intraday table's columns, with the price label in its own currency.

    The universe's currency is read from its indices JSON, so a US list shows
    "Price (USD)" and an Indian one "Price (INR)".
    """
    currency = _universe_currency(universe)
    return [
        dict(column, label=f"Price ({currency})")
        if column["key"] == "price" else column
        for column in _INTRADAY_COLUMNS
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
# kind: "text" | "num" | "int" | "bool" | "rsi" | "pct"  (rsi renders as a 0-100 bar).
# Order matters: it is the column order the grid renders. Price is followed by
# the day's % change, and RVOL by MACD and S-RSI, matching the Intraday table.
COL_SPECS = [
    ("symbol", "Ticker", "text", None),
    ("name", "Name", "text", None),
    ("sector", "Sector", "text", None),
    ("price", None, "num", 2),            # label gets the currency: "Price (USD)"
    ("1D %", "%", "pct", 1),
    ("Discount Zone", "Discount Zone", "num", 1),
    ("Premium Zone", "Premium Zone", "num", 1),
    ("ADX", "ADX", "num", 1),
    ("RVOL", "RVOL", "num", 2),
    ("MACD", "MACD", "num", 4),
    ("S-RSI", "S-RSI", "num", 2),
    ("% off 52W high", "% off 52W high", "num", 1),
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
    ("bars", "Bars", "int", None),
]

# Yahoo Finance fundamentals, appended after the technical columns. Kept in a
# separate list so the technical block above stays readable; `payload()` walks
# both. `kind` drives the formatter: "money" is a large currency amount,
# "pct" a 0-1 fraction rendered as a percentage, "ratio" a plain decimal.
FUNDAMENTAL_COLUMNS = [
    ("Market Cap", "Market Cap", "money", None),
    ("Enterprise Value", "Enterprise Value", "money", None),
    ("Trailing P/E", "Trailing P/E", "num", 2),
    ("Forward P/E", "Forward P/E", "num", 2),
    ("PEG Ratio", "PEG Ratio", "num", 2),
    ("Price/Book", "Price/Book", "num", 2),
    ("Price/Sales", "Price/Sales", "num", 2),
    ("EV/Revenue", "EV/Revenue", "num", 2),
    ("EV/EBITDA", "EV/EBITDA", "num", 2),
    ("EPS (TTM)", "EPS (TTM)", "num", 2),
    ("EPS (Forward)", "EPS (Forward)", "num", 2),
    ("Dividend Rate", "Dividend Rate", "num", 2),
    ("Dividend Yield", "Dividend Yield", "pct", 2),
    ("Payout Ratio", "Payout Ratio", "pct", 1),
    ("Beta", "Beta", "num", 2),
    ("52W Change", "52W Change", "pct", 1),
    ("Revenue", "Revenue", "money", None),
    ("Revenue Growth", "Revenue Growth", "pct", 1),
    ("Gross Profit", "Gross Profit", "money", None),
    ("Gross Margin", "Gross Margin", "pct", 1),
    ("Operating Margin", "Operating Margin", "pct", 1),
    ("Profit Margin", "Profit Margin", "pct", 1),
    ("EBITDA", "EBITDA", "money", None),
    ("EBITDA Margin", "EBITDA Margin", "pct", 1),
    ("Net Income", "Net Income", "money", None),
    ("EPS Growth", "EPS Growth", "pct", 1),
    ("Return on Assets", "Return on Assets", "pct", 1),
    ("Return on Equity", "Return on Equity", "pct", 1),
    ("Total Cash", "Total Cash", "money", None),
    ("Total Debt", "Total Debt", "money", None),
    ("Debt/Equity", "Debt/Equity", "num", 2),
    ("Current Ratio", "Current Ratio", "num", 2),
    ("Quick Ratio", "Quick Ratio", "num", 2),
    ("Free Cash Flow", "Free Cash Flow", "money", None),
    ("Operating Cash Flow", "Operating Cash Flow", "money", None),
    ("Book Value", "Book Value", "num", 2),
    ("Revenue/Share", "Revenue/Share", "num", 2),
    ("Cash/Share", "Cash/Share", "num", 2),
    ("Shares Outstanding", "Shares Outstanding", "int", None),
    ("Float Shares", "Float Shares", "int", None),
    ("Insiders Held", "Insiders Held", "pct", 2),
    ("Institutions Held", "Institutions Held", "pct", 2),
    ("Short Ratio", "Short Ratio", "num", 2),
    ("Short % of Float", "Short % of Float", "pct", 2),
    ("Avg Volume", "Avg Volume", "int", None),
    ("Avg Volume (10D)", "Avg Volume (10D)", "int", None),
    ("50D Average", "50D Average", "num", 2),
    ("200D Average", "200D Average", "num", 2),
    ("Analyst Rating", "Analyst Rating", "text", None),
    ("Analyst Score", "Analyst Score", "num", 2),
    ("Analyst Count", "Analyst Count", "int", None),
    ("Target Mean", "Target Mean", "num", 2),
    ("Target High", "Target High", "num", 2),
    ("Target Low", "Target Low", "num", 2),
    ("Employees", "Employees", "int", None),
    ("Country", "Country", "text", None),
    ("Website", "Website", "text", None),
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
    p = market_config(market)["table"]
    df = storage.read_scan_table(p)
    if df is None:
        return None
    cfg = market_config(market)

    cols = []
    for key, label, kind, dec in COL_SPECS + FUNDAMENTAL_COLUMNS:
        if key not in df.columns:
            continue
        # A column that is empty for every row carries no information, so it is
        # dropped rather than rendered as a blank strip.
        if kind == "text" and key not in ("symbol", "name", "sector"):
            values = df[key].dropna().astype(str).str.strip()
            if values.empty or not values.any():
                continue
        c = {
            "key": key,
            "label": f"Price ({cfg['currency']})" if key == "price" else label,
            "kind": kind,
        }
        if dec is not None:
            c["dec"] = dec
        # filter bounds for numeric columns (skipped when constant or all-null)
        if kind in ("num", "int", "rsi", "pct", "money"):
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
    # The exchange comes from the index's own `market` field. The two original
    # markets carry it explicitly; anything else is resolved from its JSON.
    source = market_config(market).get("source_market")
    if source is None:
        source = "us" if market == "us" else "india"
    if source == "us":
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


def _session_clock(market: str, now: datetime) -> dict:
    """The exchange's trading session for one market, as seen from `now`.

    Returns the open and close instants of the session that is either live
    right now or next to open, plus a `state` the UI can switch on:

      open    - trading now; `closes_at` is when it shuts
      pre     - before today's open; `opens_at` is when it starts
      closed  - after today's close; `opens_at` is the next session's open
      weekend - the market is shut for the weekend

    The exchange comes from the index's own `market` field, so an Indian index
    uses 09:15-15:30 IST and a US index uses 09:30-16:00 New York.
    """
    source = market_config(market).get("source_market")
    if source is None:
        source = "us" if market == "us" else "india"
    if source == "us":
        zone = ZoneInfo("America/New_York")
        open_hour, open_minute = 9, 30
        close_hour, close_minute = 16, 0
    else:
        zone = ZoneInfo("Asia/Kolkata")
        open_hour, open_minute = 9, 15
        close_hour, close_minute = 15, 30

    local = now.astimezone(zone)
    open_today = local.replace(
        hour=open_hour, minute=open_minute, second=0, microsecond=0)
    close_today = local.replace(
        hour=close_hour, minute=close_minute, second=0, microsecond=0)

    def next_weekday_open(start: datetime) -> datetime:
        candidate = start
        while candidate.weekday() >= 5:
            candidate += timedelta(days=1)
        return candidate

    if local.weekday() >= 5:
        state = "weekend"
        opens_at = next_weekday_open(open_today + timedelta(days=1))
        closes_at = opens_at.replace(hour=close_hour, minute=close_minute)
    elif local < open_today:
        state = "pre"
        opens_at = open_today
        closes_at = close_today
    elif local <= close_today:
        state = "open"
        opens_at = open_today
        closes_at = close_today
    else:
        state = "closed"
        opens_at = next_weekday_open(open_today + timedelta(days=1))
        closes_at = opens_at.replace(hour=close_hour, minute=close_minute)

    # The instant the countdown counts down to: the close while trading, the
    # next open otherwise.
    target = closes_at if state == "open" else opens_at
    return {
        "market": market,
        "source_market": source,
        "state": state,
        "timezone": str(zone),
        "opens_at": opens_at.astimezone(timezone.utc).isoformat(),
        "closes_at": closes_at.astimezone(timezone.utc).isoformat(),
        "target": target.astimezone(timezone.utc).isoformat(),
        "remaining_ms": max(0, int((target - now).total_seconds() * 1000)),
        "server_now": now.isoformat(),
    }


@app.get("/api/session-clock")
def session_clock(universe: str | None = None):
    """How long until the selected index's market opens or closes.

    The Intraday header shows this next to the Live toggle. `universe` is the
    Intraday dropdown's key; it is mapped to the daily market that covers it so
    the exchange and its hours are correct for NIFTY (IST) or S&P 500 (ET).
    """
    key = universe or _DEFAULT_UNIVERSE
    market = _universe_daily_market(key) or key
    try:
        return _session_clock(market, datetime.now(timezone.utc))
    except Exception as exc:
        return JSONResponse(
            {"error": f"session clock failed: {type(exc).__name__}: {exc}"},
            status_code=500,
        )


@app.get("/api/last-updated")
def last_updated() -> dict:
    """Per-market load stamps, per-action refresh stamps, and candle status."""
    return {
        "markets": {
            market: _daily_candle_status(market)
            for market in market_keys()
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


@app.post("/api/load-indices/jobs")
def load_indices_job(workers: int | None = None):
    """Start Load Indices as a background job that reports progress.

    The synchronous endpoint above is fine for a script, but the UI needs a
    percentage while the nine lists download. This wraps the same
    `Load_Indices` call in the shared progress-job machinery, so the menu can
    poll `/api/update-data/jobs/{id}` exactly like the incremental loads do.
    """
    worker_count = _intraday_default_workers() if workers is None else workers
    if not 1 <= worker_count <= _intraday_max_workers():
        return JSONResponse(
            {"ok": False,
             "error": f"workers must be between 1 and {_intraday_max_workers()}"},
            status_code=400,
        )
    return _start_progress_job(_run_load_indices_job, worker_count,
                               key="load-indices")


def _run_load_indices_job(job_id: str, worker_count: int) -> None:
    """Run Load Indices in a worker thread, publishing per-list progress."""
    def report(done: int, total: int) -> None:
        _update_job(job_id, progress=round(100 * done / max(1, total)))

    try:
        result = load_indices_lists(workers=worker_count, progress=report)
    except Exception as exc:  # noqa: BLE001 - surface the message, never crash
        message = f"{type(exc).__name__}: {exc}"
        _write_error_report("load_indices_errors.json", {
            "error": message,
            "at": datetime.now(timezone.utc).isoformat(),
        })
        _update_job(job_id, status="failed", ok=False, error=message,
                    log=message)
        return

    failed = [r for r in result["results"] if not r["ok"]]
    summary = "; ".join(f"{r['label']}: {r['error']}" for r in failed)
    lines = [
        ("✓ " if r["ok"] else "✗ ") + r["label"] +
        (f" — {r['count']} records" if r["ok"] else f" — {r['error']}")
        for r in result["results"]
    ]
    header = (
        f"Loaded {result['loaded']}/{result['total']} lists into data/indices/ "
        f"({result['removed']} old file(s) removed)."
        + (f" Failed: {summary}" if summary else "")
    )
    _update_job(
        job_id,
        status="completed",
        ok=bool(result["ok"]),
        progress=100,
        log=header + ("\n" + "\n".join(lines) if lines else ""),
        error=None if result["ok"] else header,
        results=result["results"],
    )


def _market_cli_args(market: str | None) -> list[str]:
    """The `update-data` flags that select one market.

    The two original markets keep their dedicated `--usa` / `--india` flags;
    every other index is passed through `--market <key>`.
    """
    if not market:
        return []
    if market == "us":
        return ["--usa"]
    if market == "india":
        return ["--india"]
    return ["--market", market]


@app.post("/api/update-data/jobs")
def start_update_job(market: str | None = None, scan_workers: int | None = None,
                     download_workers: int | None = None):
    """Start an incremental update and return its job ID for progress polling."""
    if market is not None and not _is_market(market):
        return JSONResponse(
            {"ok": False, "error": f"unknown market '{market}'"},
            status_code=400,
        )
    if market:
        status = _daily_candle_status(market)
        if not status["enabled"]:
            next_close = datetime.fromisoformat(status["next_close"])
            zone = ZoneInfo("America/New_York"
                            if market_config(market).get("source_market") == "us"
                            else "Asia/Kolkata")
            return JSONResponse(
                {
                    "ok": False,
                    "error": (
                        f"This market candle is already current. "
                        f"Next update available after "
                        f"{next_close.astimezone(zone).strftime('%d %b %Y, %H:%M %Z')}."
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
    extra = _market_cli_args(market)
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
    # A daily market is backed by its own scan database, so it is resolved
    # first. That covers the two original markets and every index the user has
    # selected and loaded, whose table lives at data/db/<stem>_Table_Data.sqlite3.
    if _is_market(market):
        p = payload(market)
        if p is not None:
            return p
        # The scan table has not been built yet (the user loaded the universe
        # but has not run an incremental load). Fall through to the index JSON
        # so the table still renders with the tickers and company names, just
        # without prices — the same thing the Intraday tab does.
        universe = _chart_universe(market)
        if universe is not None:
            return _universe_skeleton(market, universe)
        return JSONResponse(
            {"error": "no data", "task": "update-data"}, status_code=404
        )

    universe = _chart_universe(market)
    if universe is not None:
        return _universe_skeleton(market, universe)
    # A fresh install has no data/indices/ at all, so every key is unknown.
    # That is the first-run case, not a bad request: answer "no data" so the UI
    # shows the setup guide instead of a red error banner.
    if not _INDICES_DIR.exists() or not any(_INDICES_DIR.glob("*.json")):
        return JSONResponse(
            {"error": "no data", "task": "load-indices"}, status_code=404
        )
    return JSONResponse({"error": f"unknown market '{market}'"}, status_code=404)


def _universe_skeleton(market: str, universe: str) -> dict:
    """A price-less table built from one index's JSON membership.

    Used before the scan database exists, so selecting an index shows its
    tickers and company names immediately instead of an empty grid.
    """
    records = _universe_records(universe)
    columns = [
        {"key": "symbol", "label": "Ticker", "kind": "text"},
        {"key": "name", "label": "Name", "kind": "text"},
        {"key": "sector", "label": "Sector", "kind": "text"},
    ]
    return {
        "market": market,
        "label": _universe_config(universe)["label"],
        "currency": _universe_currency(universe),
        "columns": columns,
        "rows": [
            [
                record["symbol"],
                record.get("name", ""),
                record.get("sector", ""),
            ]
            for record in records
        ],
        "n": len(records),
        "skeleton": True,
    }


def _universe_config(universe: str | None = None) -> dict:
    """Config for one intraday universe, keyed by its ticker-list file stem.

    The list is `data/indices/<key>.json` and its cache is
    `data/db/<key>.sqlite3`. The indices folder is the only source of
    universes, so what "Load Indices" writes is exactly what the dropdowns
    offer.
    """
    key = universe or _DEFAULT_UNIVERSE
    if not key or Path(key).name != key or key in _NON_UNIVERSE_JSON:
        raise ValueError(f"unknown intraday universe '{key}'")
    detail = _INDICES_DIR / (key + _INTRADAY_LIST_SUFFIX)
    if not detail.exists():
        raise ValueError(f"unknown intraday universe '{key}'")
    return {
        "key": key,
        "label": key,
        "detail": detail,
        "cache": DB_DIR / (key + ".sqlite3"),
        "error_prefix": re.sub(r"[^a-z0-9]+", "_", key.lower()).strip("_"),
    }


def _universe_keys() -> list[str]:
    """The Intraday dropdown's universes, in `_INTRADAY_UNIVERSES` order.

    Only lists that actually exist in data/indices/ are returned, so a missing
    JSON never produces a dead dropdown entry.
    """
    if not _INDICES_DIR.exists():
        return []
    return [
        key for key in _INTRADAY_UNIVERSES
        if (_INDICES_DIR / (key + _INTRADAY_LIST_SUFFIX)).is_file()
    ]


def _universe_records(universe: str | None = None) -> list[dict]:
    """Load one intraday universe's ticker list and normalize its metadata.

    Two on-disk shapes are accepted: a bare list and the envelope
    "Load Indices" writes (`{"records": [...], "count": n, ...}`).
    """
    cfg = _universe_config(universe)
    detail = cfg["detail"]
    if not detail.exists():
        raise FileNotFoundError(
            f"{detail.name} was not found; refresh the {cfg['label']} list first"
        )
    # `utf-8-sig` tolerates a byte-order mark, which Windows editors and
    # PowerShell's `Set-Content -Encoding UTF8` both add. Plain `utf-8` would
    # reject the file with "Unexpected UTF-8 BOM".
    payload = json.loads(detail.read_text(encoding="utf-8-sig"))
    if isinstance(payload, dict):
        records = payload.get("records")
    else:
        records = payload
    if not isinstance(records, list) or not records:
        raise ValueError(f"{detail.name} is empty or invalid")
    normalized_records = []
    for record in records:
        if not isinstance(record, dict) or not record.get("symbol"):
            raise ValueError(f"{detail.name} contains an invalid ticker record")
        company_name = str(record.get("company_name") or record.get("name") or "").strip()
        normalized_records.append({
            "symbol": str(record["symbol"]).strip().upper(),
            "name": company_name.removesuffix(" Limited").rstrip(),
            "sector": record.get("sector") or "",
        })
    return normalized_records


def _session_ids(index: pd.DatetimeIndex,
                 zone: ZoneInfo = _INDIA_ZONE) -> np.ndarray:
    """Per-bar trading-session number, 0-based and increasing with time.

    Bars are grouped by their calendar date **in the exchange's own timezone**,
    which is what the Pine script's session break line marks and what
    ``ta.vwap`` rebases on. Grouping a US session by IST date would put the
    whole 09:30-16:00 ET window on the following Indian day and split it in two,
    so the zone has to come from the universe rather than a constant.
    """
    local = index.tz_convert(zone) if index.tz is not None else index
    days = local.normalize().asi8
    new_session = np.empty(days.shape, dtype=bool)
    new_session[0] = True
    np.not_equal(days[1:], days[:-1], out=new_session[1:])
    return np.cumsum(new_session) - 1


def _session_vwap(close: np.ndarray, volume: np.ndarray,
                  index: pd.DatetimeIndex,
                  zone: ZoneInfo = _INDIA_ZONE) -> np.ndarray:
    """Session-anchored VWAP (``ta.vwap`` semantics) as a plain float array.

    ``ta.vwap`` restarts every trading day, so the running traded value and
    volume are rebased at each session's first bar. Doing that with cumulative
    sums and a per-bar session id avoids the ``groupby`` that dominated the
    signal cost.
    """
    segment = _session_ids(index, zone)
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
                   minutes: int = _ORB_MINUTES,
                   zone: ZoneInfo = _INDIA_ZONE,
                   open_hm: tuple[int, int] = _NSE_OPEN
                   ) -> tuple[np.ndarray, np.ndarray]:
    """Per-session opening-range high/low, matching the Pine script's ORB.

    ``orbHigh``/``orbLow`` are the extremes of the first ``minutes`` of the
    exchange's session, reset at each new day. Pine builds them bar by bar, so
    bars still inside the window see the running extreme and every later bar
    sees the finished range. A session with no opening-window bars at all
    yields NaN.

    The window is read from the universe's own exchange, not hard-coded: an
    S&P 500 session opens at 09:30 ET, so measuring it against 09:15 IST found
    no bars at all and every US signal came out empty.
    """
    session = _session_ids(index, zone)
    local = index.tz_convert(zone) if index.tz is not None else index
    minute_of_day = local.hour.to_numpy() * 60 + local.minute.to_numpy()
    open_minute = open_hm[0] * 60 + open_hm[1]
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


def _ema_vwap_distance(bars: pd.DataFrame,
                       universe: str | None = None) -> float:
    """EMA(5) minus the session-anchored VWAP on the latest bar.

    This is the Pine script's ``DISTANCE`` plot: ``ta.ema(close, 5) - ta.vwap``.
    It is an intraday quantity — the VWAP rebases every session — so it is
    computed from the intraday bars, not the daily candles, and the session
    boundary follows the universe's exchange.
    """
    if bars.empty:
        return np.nan
    close_series = bars["Close"]
    close = close_series.to_numpy(dtype=float)
    volume = bars["Volume"].fillna(0).to_numpy(dtype=float)
    ema5 = close_series.ewm(span=5, adjust=False).mean().to_numpy()
    vwap = _session_vwap(close, volume, bars.index,
                         _session_window(universe)[0])
    return float(ema5[-1] - vwap[-1])


def _signal_state(bars: pd.DataFrame,
                  universe: str | None = None) -> str | None:
    """Latest Pine "Shama ORB, VWAP, EMA5 + MACD" signal state.

    The EMA(5)/VWAP crossover sets the direction, and the two indicators the
    Pine script only plotted are now required as confirmation on the latest bar:

    * **ORB** — a buy needs the close above the session's opening-range high, a
      sell needs it below the opening-range low. Inside the range the market has
      not picked a side, so there is no signal.
    * **MACD histogram** — a buy needs ``hist > 0``, a sell needs ``hist < 0``.

    Session boundaries and the opening window come from `universe`'s exchange,
    so the same logic works for the NSE and the S&P 500 sessions.

    Returns "buy", "sell", or None when the crossover state and both
    confirmations do not agree.
    """
    if len(bars) < 2:
        return None

    zone, open_hm, _close_hm = _session_window(universe)
    close_series = bars["Close"]
    close = close_series.to_numpy(dtype=float)
    volume = bars["Volume"].fillna(0).to_numpy(dtype=float)
    ema5 = close_series.ewm(span=5, adjust=False).mean().to_numpy()
    vwap = _session_vwap(close, volume, bars.index, zone)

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
    if not buy_at.size and not sell_at.size:
        return None

    orb_high, orb_low = _opening_range(
        bars["High"].to_numpy(dtype=float),
        bars["Low"].to_numpy(dtype=float),
        bars.index,
        zone=zone,
        open_hm=open_hm,
    )
    hist = _macd_histogram(close_series)

    # The state is the most recent crossover that actually passed its own
    # confirmation, not the most recent raw crossover. Confirming the last raw
    # crossover against the *latest* bar instead would let the column read
    # "buy" while no buy ever fired — which is exactly what made the Signal
    # column disagree with the buy/sell counters and the chart's arrows.
    for i in sorted(set(buy_at.tolist()) | set(sell_at.tolist()), reverse=True):
        if i < 1:
            continue
        # A bar can only cross one way; buy wins a tie, matching the loop order
        # the Pine script used.
        if i in buy_at:
            direction = "buy"
            confirmed = close[i] > orb_high[i] and hist[i] > 0
        elif i in sell_at:
            direction = "sell"
            confirmed = close[i] < orb_low[i] and hist[i] < 0
        else:
            continue
        if confirmed:
            return direction
    return None


def _signal_crossovers(bars: pd.DataFrame,
                       universe: str | None = None) -> list[tuple[int, str, float]]:
    """Every confirmed buy/sell crossover in `bars`, oldest first.

    `_signal_state` answers "what is the state on the last bar". This answers
    "when did each signal fire", which is what the chart's arrows and the
    signal log need. The rules are identical — EMA(5)/VWAP crossover, confirmed
    by the opening-range break and the MACD histogram — but they are evaluated
    on every bar instead of only the last one.

    Returns ``[(timestamp_seconds, "buy"|"sell", close), ...]``.
    """
    if len(bars) < 2:
        return []

    zone, open_hm, _close_hm = _session_window(universe)
    close_series = bars["Close"]
    close = close_series.to_numpy(dtype=float)
    volume = bars["Volume"].fillna(0).to_numpy(dtype=float)
    ema5 = close_series.ewm(span=5, adjust=False).mean().to_numpy()
    vwap = _session_vwap(close, volume, bars.index, zone)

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
    if not buy_at.size and not sell_at.size:
        return []

    orb_high, orb_low = _opening_range(
        bars["High"].to_numpy(dtype=float),
        bars["Low"].to_numpy(dtype=float),
        bars.index,
        zone=zone,
        open_hm=open_hm,
    )
    hist = _macd_histogram(close_series)

    # The index is UTC; the log stores epoch seconds so it lines up with the
    # chart's own time keys. `asi8`'s unit depends on the pandas build
    # (microseconds here, nanoseconds elsewhere), so convert through the
    # timestamps rather than dividing a raw integer.
    stamps = pd.DatetimeIndex(bars.index)
    if stamps.tz is None:
        stamps = stamps.tz_localize("UTC")
    epochs = [int(t.timestamp()) for t in stamps.tz_convert("UTC")]

    out: list[tuple[int, str, float]] = []
    for i in sorted(set(buy_at.tolist()) | set(sell_at.tolist())):
        if i < 1:
            continue
        # A bar can only cross one way; buy wins a tie, matching _signal_state.
        if i in buy_at:
            direction = "buy"
        elif i in sell_at:
            direction = "sell"
        else:
            continue
        if direction == "buy":
            confirmed = close[i] > orb_high[i] and hist[i] > 0
        else:
            confirmed = close[i] < orb_low[i] and hist[i] < 0
        if not confirmed:
            continue
        value = float(close[i])
        if not np.isfinite(value):
            continue
        out.append((int(epochs[i]), direction, value))
    return out


def _record_signals(symbol: str, bars: pd.DataFrame,
                    universe: str | None = None) -> int:
    """Append any new crossovers for one ticker to the signal log.

    `INSERT OR IGNORE` on the (symbol, timestamp, signal) primary key makes this
    idempotent: re-running a refresh over the same bars adds nothing, so the log
    only ever grows by genuinely new signals.
    """
    crossovers = _signal_crossovers(bars, universe)
    if not crossovers:
        return 0
    created = datetime.now(timezone.utc).isoformat()
    rows = [(symbol.upper(), ts, sig, price, created)
            for ts, sig, price in crossovers]
    connection = _open_intraday_cache(universe)
    try:
        before = connection.total_changes
        connection.executemany(
            """
            INSERT OR IGNORE INTO signal_log
            (symbol, timestamp, signal, price, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            rows,
        )
        connection.commit()
        return connection.total_changes - before
    finally:
        connection.close()


def _read_signals(symbol: str, universe: str | None = None,
                  since: int | None = None) -> list[dict]:
    """One ticker's logged signals, oldest first, for the chart's arrows."""
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return []
    connection = sqlite3.connect(cache_db, timeout=30)
    try:
        if since is None:
            rows = connection.execute(
                """
                SELECT timestamp, signal, price FROM signal_log
                WHERE symbol = ? ORDER BY timestamp
                """,
                (symbol.upper(),),
            ).fetchall()
        else:
            rows = connection.execute(
                """
                SELECT timestamp, signal, price FROM signal_log
                WHERE symbol = ? AND timestamp >= ? ORDER BY timestamp
                """,
                (symbol.upper(), int(since)),
            ).fetchall()
    except sqlite3.Error:
        return []
    finally:
        connection.close()
    return [{"time": int(ts), "signal": sig, "price": price}
            for ts, sig, price in rows]


def _signal_counts(universe: str | None = None,
                   interval: str = "1m") -> dict[str, dict[str, int]]:
    """Buy and sell totals per ticker, computed from the cached bars.

    The counts used to come from a `GROUP BY` over `signal_log`, but that table
    only grows while a refresh runs: a ticker whose bars were cached before the
    log existed showed 0 even though its chart drew arrows. Worse, the log and
    the table's Signal column disagreed — `_signal_state` confirmed the last raw
    crossover against the *latest* bar, while the log confirmed each crossover on
    its *own* bar, so a ticker could read "buy" with no buy in the log.

    Counting the crossovers in the same bars the table is built from makes the
    two agree by construction. `interval` matters: the Signal column is computed
    on the resampled bars, so the counts must be too, or a 5m row would show a
    signal from 5m bars next to a count from 1m bars.

    It costs ~3.5 ms per ticker (~0.7 s for 200), which is small next to the
    indicator pass that runs alongside it.
    """
    cache_db = _universe_config(universe)["cache"]
    if not cache_db.exists():
        return {}
    counts: dict[str, dict[str, int]] = {}
    try:
        records = _universe_records(universe)
    except (OSError, ValueError):
        return {}
    for record in records:
        symbol = record["symbol"].upper()
        try:
            bars = _read_intraday_cache(record["symbol"], universe)
            if bars is None or bars.empty:
                continue
            shown = _resample_intraday_bars(bars, interval)
            if shown.empty:
                continue
            crossovers = _signal_crossovers(shown, universe)
        except (sqlite3.Error, OSError, ValueError, KeyError):
            continue
        bucket = {"buy": 0, "sell": 0}
        for _ts, sig, _price in crossovers:
            if sig in bucket:
                bucket[sig] += 1
        counts[symbol] = bucket
    return counts


def _day_change_pct(bars: pd.DataFrame,
                    previous_close: float | None = None,
                    latest_close: float | None = None,
                    universe: str | None = None) -> float:
    """Percent change from the previous session's close to the latest close.

    This is the convention every quote page uses: ``(last - prev) / prev``,
    where **both** ends are official daily closes.

    Using the last 1-minute bar as the numerator is not good enough. Yahoo's
    1-minute series stops at 15:29 and misses the 15:30-15:40 closing auction,
    so it can differ from the official close by several tenths of a percent —
    on a volatile name more than half a percent. That error lands directly in
    the % column, which is why a few tickers looked wrong while the baseline
    was already correct.

    `previous_close` and `latest_close` are the official closes of the prior
    and current sessions. When either is missing the cached bars are used
    instead, which keeps a fresh cache showing something rather than a blank.

    The session split uses the universe's own exchange date. Grouping an S&P
    500 session by IST date puts one New York day across two Indian dates, so
    the "latest session" held only part of the day.
    """
    if bars.empty:
        return np.nan
    zone = _session_window(universe)[0]
    session = bars.index.tz_convert(zone).date
    latest_session = session[-1]
    session_bars = bars[session == latest_session]
    if session_bars.empty:
        return np.nan

    last = latest_close
    if last is None or not np.isfinite(last) or last <= 0:
        last = float(session_bars["Close"].iloc[-1])
    if not np.isfinite(last):
        return np.nan

    baseline = previous_close
    if baseline is None or not np.isfinite(baseline) or baseline <= 0:
        earlier = bars[session < latest_session]
        if earlier.empty:
            # Only one session cached: fall back to its first bar so a fresh
            # cache still shows something rather than a blank cell.
            baseline = float(session_bars["Close"].iloc[0])
        else:
            baseline = float(earlier["Close"].iloc[-1])
    if not np.isfinite(baseline) or baseline == 0:
        return np.nan
    return (last - baseline) / baseline * 100


def _cached_session_dates(universe: str | None = None,
                          count: int = 2) -> list[date]:
    """The newest `count` trading days present in the intraday cache.

    The cache is authoritative for which sessions exist, so this is what the
    daily price files are matched against. Deriving it from the data (rather
    than walking back weekdays) keeps it correct across holidays.
    """
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return []
    connection = sqlite3.connect(cfg["cache"], timeout=30)
    try:
        rows = connection.execute(
            "SELECT DISTINCT timestamp FROM minute_bars "
            "ORDER BY timestamp DESC LIMIT 2000"
        ).fetchall()
    finally:
        connection.close()
    days: list[date] = []
    seen: set[date] = set()
    for (timestamp,) in rows:
        day = datetime.fromtimestamp(
            int(timestamp), timezone.utc).astimezone(_INDIA_ZONE).date()
        if day not in seen:
            seen.add(day)
            days.append(day)
            if len(days) == count:
                break
    return days


def _latest_session_date(universe: str | None = None) -> date | None:
    """The newest trading day in the intraday cache."""
    days = _cached_session_dates(universe, 1)
    return days[0] if days else None


def _previous_session_date(universe: str | None = None) -> date | None:
    """The trading day before the newest cached session.

    A history that is missing the previous session must not silently
    contribute an older close, so callers match this date exactly.
    """
    days = _cached_session_dates(universe, 2)
    return days[1] if len(days) > 1 else None


def _cached_daily_closes(session: date,
                         universe: str | None = None) -> dict[str, float]:
    """Official closes already stored for one session, keyed by symbol."""
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return {}
    connection = sqlite3.connect(cfg["cache"], timeout=30)
    try:
        rows = connection.execute(
            "SELECT symbol, close FROM daily_closes WHERE session = ?",
            (session.isoformat(),),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        connection.close()
    return {str(symbol).upper(): float(close) for symbol, close in rows}


def _cached_daily_closes_fresh(session: date,
                               universe: str | None = None,
                               max_age: float = 60.0) -> dict[str, float]:
    """Cached closes for one session, but only if they were written recently.

    A live session's close moves all day, so a value cached at 09:20 would
    freeze the Price column until the next `update-data`. Rather than throwing
    the cache away entirely — which forces a Yahoo round-trip on every refresh —
    the row is reused while it is younger than `max_age` seconds. That keeps
    back-to-back refreshes free while still tracking the live price.
    """
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return {}
    connection = sqlite3.connect(cfg["cache"], timeout=30)
    try:
        rows = connection.execute(
            "SELECT symbol, close, updated_at FROM daily_closes "
            "WHERE session = ?",
            (session.isoformat(),),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        connection.close()
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=max_age)
    fresh: dict[str, float] = {}
    for symbol, close, updated_at in rows:
        if updated_at:
            try:
                written = datetime.fromisoformat(str(updated_at))
            except ValueError:
                written = None
            if written is not None:
                if written.tzinfo is None:
                    written = written.replace(tzinfo=timezone.utc)
                if written < cutoff:
                    continue
        fresh[str(symbol).upper()] = float(close)
    return fresh


def _store_daily_closes(session: date, closes: dict[str, float],
                        universe: str | None = None) -> None:
    """Persist official closes so they are fetched once per session, not per tick."""
    if not closes:
        return
    written = datetime.now(timezone.utc).isoformat()
    connection = _open_intraday_cache(universe)
    try:
        connection.executemany(
            "INSERT OR REPLACE INTO daily_closes "
            "(symbol, session, close, updated_at) VALUES (?, ?, ?, ?)",
            [(symbol, session.isoformat(), close, written)
             for symbol, close in closes.items()],
        )
        connection.commit()
    finally:
        connection.close()


def _cached_daily_volumes_fresh(session: date,
                                universe: str | None = None,
                                max_age: float = 60.0) -> dict[str, float]:
    """Stored official volumes for one session, if written within `max_age`.

    Volume only grows during a session, so a value a minute old is close enough
    for RVOL while still tracking the market — and it removes the last Yahoo
    round-trip from a back-to-back refresh.
    """
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return {}
    connection = sqlite3.connect(cfg["cache"], timeout=30)
    try:
        rows = connection.execute(
            "SELECT symbol, volume, updated_at FROM daily_volumes "
            "WHERE session = ?",
            (session.isoformat(),),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        connection.close()
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=max_age)
    fresh: dict[str, float] = {}
    for symbol, volume, updated_at in rows:
        if updated_at:
            try:
                written = datetime.fromisoformat(str(updated_at))
            except ValueError:
                written = None
            if written is not None:
                if written.tzinfo is None:
                    written = written.replace(tzinfo=timezone.utc)
                if written < cutoff:
                    continue
        fresh[str(symbol).upper()] = float(volume)
    return fresh


def _store_daily_volumes(session: date, volumes: dict[str, float],
                         universe: str | None = None) -> None:
    """Persist official volumes so RVOL does not re-download them every tick."""
    if not volumes:
        return
    written = datetime.now(timezone.utc).isoformat()
    connection = _open_intraday_cache(universe)
    try:
        connection.executemany(
            "INSERT OR REPLACE INTO daily_volumes "
            "(symbol, session, volume, updated_at) VALUES (?, ?, ?, ?)",
            [(symbol, session.isoformat(), volume, written)
             for symbol, volume in volumes.items()],
        )
        connection.commit()
    finally:
        connection.close()


def _fetch_daily_closes(symbols: list[str], session: date,
                        workers: int = 8,
                        universe: str | None = None) -> dict[str, float]:
    """Yahoo's official close for one session, for the symbols that need it.

    One batched daily request, so this is a single round-trip rather than one
    per ticker. It only runs when the daily price files are missing the session,
    and the result is cached, so in steady state it never runs at all.
    """
    return _fetch_daily_batch(symbols, session, workers, universe)[0]


def _fetch_daily_volumes(symbols: list[str], session: date,
                         workers: int = 8,
                         universe: str | None = None) -> dict[str, float]:
    """Yahoo's official volume for one session, for the symbols that need it."""
    return _fetch_daily_batch(symbols, session, workers, universe)[1]


# One Yahoo daily request returns Close *and* Volume, so asking for them
# separately doubled the network cost of every refresh. The result is memoised
# for a short window: the close and volume lookups happen back to back inside
# one refresh, and a 60s TTL also keeps a live session's Price column fresh
# without re-downloading on every tick.
_DAILY_BATCH_TTL = 60.0
# An empty answer means Yahoo has no row for that session yet — the exchange has
# not opened, or the session is a holiday. While the market is shut that cannot
# change, so it is cached far longer than a real result; otherwise every refresh
# pays the full download again to learn the same nothing. While the market is
# open the answer can flip at any moment, so it keeps the normal TTL.
_DAILY_BATCH_EMPTY_TTL = 900.0
_DAILY_BATCH_CACHE: dict[tuple, tuple[float, dict, dict]] = {}
_DAILY_BATCH_LOCK = threading.Lock()

# How long a stored close or volume for the *live* session may be reused. Short
# enough that Price and RVOL still track the market, long enough that
# back-to-back refreshes skip the Yahoo round-trip entirely.
_LIVE_DAILY_TTL = 60.0


def _fetch_daily_batch(symbols: list[str], session: date,
                       workers: int = 8,
                       universe: str | None = None
                       ) -> tuple[dict[str, float], dict[str, float]]:
    """Yahoo's close and volume for one session, in a single download.

    Returns ``(closes, volumes)``. Both come from the same `yf.download` call,
    so the second lookup is free. Results are cached for `_DAILY_BATCH_TTL`
    seconds, keyed by universe and session — the symbol set is deliberately not
    part of the key, because a refresh asks for the same universe twice (once
    for closes, once for volumes) and a partial first request would otherwise
    miss the cache.
    """
    if not symbols:
        return {}, {}
    key = (universe or "", session.isoformat())
    now = time.monotonic()
    with _DAILY_BATCH_LOCK:
        hit = _DAILY_BATCH_CACHE.get(key)
        if hit is not None:
            cached_closes, cached_volumes = hit[1], hit[2]
            empty = not cached_closes and not cached_volumes
            ttl = _DAILY_BATCH_TTL
            if empty and not _market_open(universe):
                ttl = _DAILY_BATCH_EMPTY_TTL
            if now - hit[0] < ttl:
                # An empty result is a valid answer — Yahoo has no row for this
                # session yet — and must be reused too, otherwise every refresh
                # pays the full download again for nothing.
                if empty:
                    return cached_closes, cached_volumes
                # Only reuse when the cache actually covers what was asked for.
                if all(s.upper() in cached_closes or s.upper() in cached_volumes
                       for s in symbols):
                    return cached_closes, cached_volumes

    yahoo_symbols = {
        symbol: _intraday_yahoo_symbol(universe, symbol)
        for symbol in symbols
    }
    try:
        frame = yf.download(
            tickers=list(yahoo_symbols.values()),
            period="7d",
            interval="1d",
            auto_adjust=True,
            group_by="ticker",
            progress=False,
            threads=max(1, min(workers, len(symbols))),
            timeout=60,
        )
    except Exception:
        return {}, {}
    if frame is None or frame.empty:
        return {}, {}
    if isinstance(frame.columns, pd.MultiIndex):
        level = next(
            (lv for lv in range(frame.columns.nlevels)
             if set(map(str, frame.columns.get_level_values(lv)))
             & set(yahoo_symbols.values())),
            None,
        )
        if level is None:
            return {}, {}
    else:
        level = None

    closes: dict[str, float] = {}
    volumes: dict[str, float] = {}
    for symbol, yahoo_symbol in yahoo_symbols.items():
        try:
            if level is None:
                sub = frame
            else:
                sub = frame.xs(yahoo_symbol, axis=1, level=level, drop_level=True)
        except (KeyError, ValueError):
            continue
        if "Close" not in sub.columns:
            continue
        sub = sub.dropna(subset=["Close"])
        if sub.empty:
            continue
        index = pd.to_datetime(sub.index)
        if index.tz is not None:
            index = index.tz_convert(_INDIA_ZONE).tz_localize(None)
        match = sub.loc[index.normalize() == pd.Timestamp(session)]
        if match.empty:
            continue
        value = float(match["Close"].iloc[-1])
        if np.isfinite(value) and value > 0:
            closes[symbol.upper()] = value
        if "Volume" in match.columns:
            volume = float(match["Volume"].iloc[-1])
            if np.isfinite(volume) and volume > 0:
                volumes[symbol.upper()] = volume

    with _DAILY_BATCH_LOCK:
        _DAILY_BATCH_CACHE[key] = (time.monotonic(), closes, volumes)
    return closes, volumes


def _previous_closes(symbols: list[str],
                     universe: str | None = None,
                     workers: int = 8) -> dict[str, float]:
    """Official previous-session close per symbol.

    Three sources, cheapest first:

    1. `daily_closes` in the universe's SQLite cache — one query, no I/O.
    2. The daily bars written by `pixi run update-data` — a few ms of disk.
    3. One batched Yahoo daily request, only for whatever is still missing.

    The row is matched by *date*, not by position: the newest row is the
    current (still forming) session, and a ticker that missed a day would
    otherwise silently shift the baseline by a whole session. Anything still
    unresolved is omitted, and the caller falls back to the cached bars.
    """
    session = _previous_session_date(universe)
    if session is None:
        return {}
    return _session_closes(symbols, session, universe, workers)


def _latest_closes(symbols: list[str],
                   universe: str | None = None,
                   workers: int = 8) -> dict[str, float]:
    """Official close of the newest cached session, per symbol.

    The % column needs this as its numerator: the last 1-minute bar stops at
    15:29 and misses the closing auction, so it is not the official close.

    The daily bars are deliberately **not** used here. Their newest row is the
    session still in progress, so its "close" is just the last traded price at
    the moment `update-data` ran — a partial value that would make % disagree
    with every quote page. Only the SQLite cache and a live Yahoo daily request
    are trusted for the current session.
    """
    session = _latest_session_date(universe)
    if session is None:
        return {}
    return _session_closes(symbols, session, universe, workers,
                           allow_files=False)


def _session_closes(symbols: list[str], session: date,
                    universe: str | None = None,
                    workers: int = 8,
                    allow_files: bool = True) -> dict[str, float]:
    """Official close for one session, resolved from the cheapest source.

    `allow_files=False` skips the daily bars, which are only authoritative
    for sessions that have already finished.
    """
    try:
        market = _universe_daily_market(universe)
    except ValueError:
        return {}
    if market is None:
        return {}

    closes = _cached_daily_closes(session, universe)
    # While the session is still live, a cached "close" for it is only as fresh
    # as the moment it was first fetched. Rather than dropping the cache — which
    # forces a Yahoo round-trip on every refresh — reuse it while it is younger
    # than the TTL, so back-to-back refreshes are free but Price still tracks
    # the live market.
    if session == _latest_session_date(universe) and _market_open(universe):
        closes = _cached_daily_closes_fresh(session, universe, _LIVE_DAILY_TTL)
    wanted = [s for s in symbols if s.upper() not in closes]
    if not wanted:
        return closes

    if allow_files:
        bars_path = market_config(market)["bars"]
        from_files: dict[str, float] = {}
        for symbol in wanted:
            series = storage.read_bars_column(
                bars_path, symbol, "Close", session)
            if series is None or series.empty:
                continue
            value = float(series.iloc[-1])
            if np.isfinite(value) and value > 0:
                from_files[symbol.upper()] = value
        closes.update(from_files)
        _store_daily_closes(session, from_files, universe)

    missing = [s for s in wanted if s.upper() not in closes]
    if missing:
        fetched = _fetch_daily_closes(missing, session, workers, universe)
        closes.update(fetched)
        _store_daily_closes(session, fetched, universe)
    return closes


def _latest_volumes(symbols: list[str],
                    universe: str | None = None,
                    workers: int = 8) -> dict[str, float]:
    """Official traded volume for the newest cached session, per symbol.

    The intraday cache's volume is the sum of the 1-minute bars, which stop at
    15:29 and therefore miss the closing auction — measured at 74-94% of the
    official figure. RVOL compares today's volume against a 20-day average, so
    that shortfall lands directly in the column.

    The daily bars are not used while the session is live: their newest row is
    the session still in progress, so its volume is a snapshot from whenever
    `update-data` ran. Once the session has closed that row is final, so the
    bars become the cheapest and most accurate source and no download is needed.
    """
    session = _latest_session_date(universe)
    if session is None:
        return {}
    return _session_volumes(symbols, session, universe, workers,
                            allow_files=not _market_open(universe))


def _session_volumes(symbols: list[str], session: date,
                     universe: str | None = None,
                     workers: int = 8,
                     allow_files: bool = True) -> dict[str, float]:
    """Official volume for one session, from the daily bars or Yahoo.

    `allow_files=False` skips the daily bars, which are only authoritative for
    sessions that have already finished.
    """
    try:
        market = _universe_daily_market(universe)
    except ValueError:
        return {}
    if market is None:
        return {}

    volumes: dict[str, float] = {}
    wanted = list(symbols)
    if allow_files:
        bars_path = market_config(market)["bars"]
        wanted = []
        for symbol in symbols:
            series = storage.read_bars_column(
                bars_path, symbol, "Volume", session)
            if series is None or series.empty:
                wanted.append(symbol)
                continue
            value = float(series.iloc[-1])
            if np.isfinite(value) and value > 0:
                volumes[symbol.upper()] = value
            else:
                wanted.append(symbol)

    # A live session's volume is still growing, so a stored value is only
    # reusable while it is recent. Same TTL as the close: back-to-back refreshes
    # then cost nothing, but RVOL still tracks the market.
    if wanted and session == _latest_session_date(universe) and _market_open(universe):
        cached = _cached_daily_volumes_fresh(session, universe, _LIVE_DAILY_TTL)
        for symbol in list(wanted):
            value = cached.get(symbol.upper())
            if value is not None:
                volumes[symbol.upper()] = value
                wanted.remove(symbol)

    if wanted:
        fetched = _fetch_daily_volumes(wanted, session, workers, universe)
        volumes.update(fetched)
        _store_daily_volumes(session, fetched, universe)
    return volumes


def _universe_daily_market(universe: str | None) -> str | None:
    """Which daily market's price files cover this intraday universe.

    The intraday lists are Indian indices, so they map to the `india` daily
    prices. A universe with no daily coverage simply gets no official baseline
    and falls back to the cached bars.

    Any index the user selected resolves through `market_config()`, so a list
    that was never hard-coded here still gets its own daily bars.
    """
    key = universe or _DEFAULT_UNIVERSE
    if key in _INTRADAY_DAILY_MARKET:
        return _INTRADAY_DAILY_MARKET[key]
    if _is_market(key):
        return key
    return None


def _daily_bars(symbol: str, universe: str | None = None,
                latest_volume: float | None = None) -> pd.DataFrame | None:
    """One ticker's daily candles, repaired and free of the partial session.

    The intraday table's ADX, RVOL, MACD and Stoch RSI are daily-candle
    indicators, so they read this frame instead of the 1-minute cache. ADX(14)
    and RVOL(20) need 14 and 20 daily bars, which is far more history than the
    five sessions the intraday cache holds — so the daily bars are the base.

    The bars written by `update-data` are not directly usable, though:

    * Its newest row is the session **still in progress**, so its "close" is
      just the last traded price at the moment the job ran. Feeding that to an
      EMA or an ATR makes every daily indicator drift during the day.
    * It can be missing whole sessions. 46 of the 200 NIFTY 200 files were
      missing the previous trading day, which silently shifts every rolling
      window by one bar.

    So the frame is repaired against the intraday cache, which is authoritative
    for which sessions exist and holds the official close for each of them: the
    partial current row is replaced, and any missing session is filled in.

    Returns None when neither source has data, so the caller can fall back to
    the intraday bars rather than blank the cell.
    """
    try:
        market = _universe_daily_market(universe)
    except ValueError:
        return None
    if market is None:
        return None

    path = market_config(market)["bars"]
    # Only the tail is needed: the longest daily window is Stoch RSI's ~36
    # sessions, so reading the ticker's entire history is wasted I/O.
    frame = storage.read_bars(path, symbol.upper(), limit=_DAILY_READ_LIMIT)
    if frame is not None and not frame.empty:
        required = {"Open", "High", "Low", "Close", "Volume"}
        if not required.issubset(frame.columns):
            frame = None
    if frame is not None and not frame.empty:
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        if frame.index.tz is None:
            frame.index = frame.index.tz_localize(_INDIA_ZONE)
        else:
            frame.index = frame.index.tz_convert(_INDIA_ZONE)
        frame = _repair_daily_bars(frame, symbol, universe, latest_volume)
        if frame is not None and len(frame) >= 2:
            return frame

    # No usable daily history: fall back to whatever the intraday cache can give.
    return _daily_bars_from_intraday(symbol, universe)


def _repair_daily_bars(frame: pd.DataFrame, symbol: str,
                       universe: str | None = None,
                       latest_volume: float | None = None
                       ) -> pd.DataFrame | None:
    """Replace the partial current session and fill any missing sessions.

    The intraday cache is authoritative for which sessions exist and what their
    official close is, so it is used to correct the history rather than to
    replace it (it only holds five sessions, not enough for ADX(14)).

    `latest_volume` is the official traded volume for the current session. The
    intraday cache's own volume stops at 15:29 and misses the closing auction,
    so it is only a fallback.
    """
    intraday = _daily_bars_from_intraday(symbol, universe)
    if intraday is None or intraday.empty:
        return frame

    latest = intraday.index[-1].normalize()
    # Drop the cached row for the session still in progress: its close is a
    # snapshot from whenever `update-data` last ran, not the official close.
    frame = frame[frame.index.normalize() < latest]
    if frame.empty:
        return intraday

    # Fill any session the history is missing, then append the current one.
    missing = intraday[~intraday.index.normalize().isin(
        frame.index.normalize())]
    if not missing.empty:
        frame = pd.concat([frame, missing]).sort_index()
    frame = frame[~frame.index.duplicated(keep="last")]

    if latest_volume is not None and np.isfinite(latest_volume) and latest_volume > 0:
        frame.loc[frame.index.normalize() == latest, "Volume"] = latest_volume
    return frame


def _daily_bars_from_intraday(symbol: str,
                              universe: str | None = None
                              ) -> pd.DataFrame | None:
    """Daily OHLCV aggregated from the intraday cache, one row per session.

    The intraday cache is the only local source that is guaranteed to contain
    every session the table is showing, so aggregating it gives daily candles
    that line up with the % column and never carry a partial session.
    """
    bars = _read_intraday_cache(symbol, universe)
    if bars is None or bars.empty:
        return None
    local = bars.tz_convert(_INDIA_ZONE)
    daily = local.resample("1D").agg({
        "Open": "first",
        "High": "max",
        "Low": "min",
        "Close": "last",
        "Volume": "sum",
    })
    daily = daily.dropna(subset=["Open", "High", "Low", "Close"])
    if daily.empty:
        return None
    return daily


def _daily_indicator_values(symbol: str,
                            universe: str | None = None,
                            latest_volume: float | None = None) -> dict | None:
    """ADX, RVOL, MACD and Stoch RSI from the ticker's daily candles.

    These four columns are daily-timeframe indicators. Computing them on
    intraday bars produced values on a completely different scale (MACD in
    single digits instead of tens, ADX roughly half), so they are read from the
    daily bars and only fall back to intraday bars when no daily history exists.

    `latest_volume` is the official traded volume for the current session; the
    intraday cache's volume misses the closing auction, which would understate
    RVOL by 6-26%.
    """
    daily = _daily_bars(symbol, universe, latest_volume)
    computed: dict = {}
    if daily is not None and len(daily) >= 2:
        try:
            values = _intraday_indicators(daily, daily, None)
        except (KeyError, ValueError, TypeError):
            values = None
        if values is not None:
            computed = {
                "adx": values["adx"],
                "rvol": values["rvol"],
                "macd": values["macd"],
                "stoch_rsi": values["stoch_rsi"],
            }

    # A frame with enough sessions for every rolling window is authoritative.
    enough = daily is not None and len(daily) >= _DAILY_INDICATOR_MIN_BARS
    if enough and not _missing(computed):
        return computed

    # Otherwise the scan table is the better source: it stores the same four
    # indicators computed over each ticker's full daily history. That matters
    # most for a short frame, where five intraday sessions aggregated into daily
    # candles put MACD on a completely different scale from the real series.
    fallback = _scan_indicator_values(symbol, universe)
    if fallback is None:
        if not enough:
            _report_short_history(symbol, universe)
        return computed or None
    if not enough:
        return fallback
    # Enough sessions but a blank cell: keep the computed values and fill gaps.
    merged = dict(fallback)
    merged.update({key: value for key, value in computed.items()
                   if not pd.isna(value)})
    return merged


def _missing(values: dict) -> bool:
    """True when any of the four daily indicators came out NaN."""
    return any(pd.isna(values.get(key))
               for key in ("adx", "rvol", "macd", "stoch_rsi"))


def _report_short_history(symbol: str, universe: str | None) -> None:
    """Record a symbol that has no daily history from either source.

    A single scan touches every symbol, so the list is de-duplicated and the
    write is best effort: diagnostics must never turn a table render into a 500.
    """
    if symbol in _SHORT_HISTORY_REPORTED:
        return
    _SHORT_HISTORY_REPORTED.add(symbol)
    try:
        _write_error_report("intraday_short_history.json", {
            "universe": universe,
            "symbols": sorted(_SHORT_HISTORY_REPORTED),
            "needed": f"{_DAILY_INDICATOR_MIN_BARS}+ daily bars "
                      "for ADX/RVOL/S-RSI",
            "fix": "pixi run update-data",
        })
    except Exception:  # noqa: BLE001 - diagnostics never break a scan
        log.warning("%s has no daily history for ADX/RVOL/S-RSI", symbol)


def _scan_indicator_values(symbol: str,
                           universe: str | None = None) -> dict | None:
    """The same four indicators, taken from the daily scan table.

    `update-data` computes ADX, RVOL, MACD and S-RSI over each ticker's full
    daily history and writes them to `<Market>_Table_Data.sqlite3`. That history
    is often missing from the chart database the intraday code reads (the S&P
    500 chart file held 161 of 503 symbols), so this is what keeps those
    columns populated for the rest.

    Returns None when the scan table has no row for the symbol either.
    """
    table = _scan_indicator_table(universe)
    if table is None:
        return None
    return table.get(symbol.upper())


def _scan_indicator_table(universe: str | None) -> dict[str, dict] | None:
    """Every symbol's four daily indicators, read once per scan-table version.

    A scan asks for all ~500 symbols, so opening a connection per symbol would
    dominate the request. The table is keyed by file mtime, so a fresh
    `update-data` run is picked up without restarting the server.
    """
    global _SCAN_INDICATOR_CACHE
    try:
        market = _universe_daily_market(universe)
        if market is None:
            return None
        path = market_config(market)["table"]
        stamp = path.stat().st_mtime_ns
    except (ValueError, KeyError, OSError):
        return None

    with _SCAN_INDICATOR_LOCK:
        cached = _SCAN_INDICATOR_CACHE
        if cached is not None and cached[0] == path and cached[1] == stamp:
            return cached[2]

    values: dict[str, dict] = {}
    connection = None
    try:
        connection = sqlite3.connect(path, timeout=30)
        for row in connection.execute(
            'SELECT symbol, ADX, RVOL, MACD, "S-RSI" FROM scan_table'
        ):
            if row[0] is None:
                continue
            values[str(row[0]).upper()] = {
                "adx": None if row[1] is None else float(row[1]),
                "rvol": None if row[2] is None else float(row[2]),
                "macd": None if row[3] is None else float(row[3]),
                "stoch_rsi": None if row[4] is None else float(row[4]),
            }
    except (sqlite3.Error, pd.errors.DatabaseError, OSError):
        return None
    finally:
        if connection is not None:
            connection.close()
    if not values:
        return None

    with _SCAN_INDICATOR_LOCK:
        _SCAN_INDICATOR_CACHE = (path, stamp, values)
    return values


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
                         adx_bars: pd.DataFrame | None = None,
                         previous_close: float | None = None,
                         latest_close: float | None = None,
                         universe: str | None = None) -> dict:
    """Compute the latest ADX, relative volume, MACD line, Stoch RSI, and signals.

    `adx_bars` lets the caller pin ADX to a fixed timeframe (the table always
    uses 5-minute bars) while the other indicators follow the displayed bars.
    `previous_close` and `latest_close` are the official daily closes used by
    the % column. `universe` selects the exchange whose session boundaries the
    VWAP, Distance and Signal columns reset on.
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
    signal = _signal_state(bars, universe)
    return {
        "signal": signal,
        "distance": _ema_vwap_distance(bars, universe),
        "change_pct": _day_change_pct(bars, previous_close, latest_close, universe),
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
                           interval: str,
                           previous_close: float | None = None,
                           symbol: str | None = None,
                           universe: str | None = None,
                           latest_close: float | None = None,
                           latest_volume: float | None = None) -> dict:
    """Price + indicators for one ticker.

    Every column is a **daily**-candle indicator except two, which are
    intraday by nature:

    * **Distance** — ``EMA(5) - session VWAP``. The VWAP rebases every NSE
      session, so it only means anything on intraday bars.
    * **Signal** — the EMA(5)/VWAP crossover state machine, also session-based.

    When no daily history exists the daily columns fall back to the intraday
    bars so the cells are never blanked.
    """
    shown = _resample_intraday_bars(bars, interval)
    if shown.empty:
        raise ValueError("no bars at this interval")
    indicators = _intraday_indicators(shown, None, previous_close, latest_close,
                                      universe)
    # Log every crossover this ticker produced, so the chart can draw one arrow
    # per signal at the exact minute it fired. Idempotent, so a re-run over the
    # same bars adds nothing.
    if symbol:
        try:
            _record_signals(symbol, shown, universe)
        except (sqlite3.Error, OSError, ValueError):
            # A logging failure must never break the refresh.
            pass
    daily = _daily_indicator_values(symbol, universe, latest_volume) if symbol else None
    if daily is not None:
        indicators.update(daily)
    # Price is the latest traded price. While the session is live that must be
    # the newest intraday bar, otherwise the column would only move once a day.
    # Outside trading hours the official close is correct (and is what a
    # screener or quote page reports).
    price = None
    if _market_open(universe):
        price = float(shown["Close"].iloc[-1])
    if price is None or not np.isfinite(price) or price <= 0:
        price = latest_close
    if price is None or not np.isfinite(price) or price <= 0:
        price = shown["Close"].iloc[-1]
    return {"price": price, **indicators}


def _indicator_chunk(payload: tuple) -> dict:
    """Worker entry point: read a slice of symbols and compute their rows.

    Runs in a child process, so it must be a module-level function and must not
    touch the parent's state. Reading inside the worker keeps the DataFrames out
    of the pickled payload; the closes are small enough to send along.
    """
    symbols, universe, interval, limit, previous_closes, latest_closes, latest_volumes = payload
    frames = _read_intraday_frames(symbols, universe, limit)
    rows = {}
    for symbol in symbols:
        bars = frames.get(symbol.upper())
        try:
            if bars is None or bars.empty:
                raise ValueError("no cached bars")
            rows[symbol.upper()] = _compute_indicator_row(
                bars, interval, previous_closes.get(symbol.upper()),
                symbol, universe, latest_closes.get(symbol.upper()),
                latest_volumes.get(symbol.upper()))
        except (KeyError, ValueError):
            rows[symbol.upper()] = None
    return rows


def _compute_indicator_rows(symbols: list[str], interval: str,
                            universe: str | None = None,
                            workers: int = 0,
                            timings: dict | None = None,
                            previous_closes: dict[str, float] | None = None,
                            latest_closes: dict[str, float] | None = None,
                            latest_volumes: dict[str, float] | None = None
                            ) -> dict[str, dict | None]:
    """Indicator rows for many tickers, in parallel when it pays off.

    Falls back to a single-process pass whenever the pool is unavailable or the
    batch is too small to amortise the inter-process pipe.
    """
    if not symbols:
        return {}
    if previous_closes is None:
        previous_closes = _previous_closes(symbols, universe)
    if latest_closes is None:
        latest_closes = _latest_closes(symbols, universe)
    if latest_volumes is None:
        latest_volumes = _latest_volumes(symbols, universe)
    pool = None
    if workers > 1 and len(symbols) >= _INDICATOR_POOL_MIN_SYMBOLS:
        pool = _indicator_pool()
    if pool is not None:
        size = max(1, -(-len(symbols) // _INDICATOR_POOL_WORKERS))
        payloads = [
            (symbols[i:i + size], universe, interval, _INTRADAY_READ_LIMIT,
             {s.upper(): previous_closes[s.upper()]
              for s in symbols[i:i + size] if s.upper() in previous_closes},
             {s.upper(): latest_closes[s.upper()]
              for s in symbols[i:i + size] if s.upper() in latest_closes},
             {s.upper(): latest_volumes[s.upper()]
              for s in symbols[i:i + size] if s.upper() in latest_volumes})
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
            rows[symbol.upper()] = _compute_indicator_row(
                bars, interval, previous_closes.get(symbol.upper()),
                symbol, universe, latest_closes.get(symbol.upper()),
                latest_volumes.get(symbol.upper()))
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
            distance REAL,
            refreshed_at TEXT NOT NULL,
            last_bar_ts INTEGER,
            bar_count INTEGER,
            indicator_version INTEGER,
            PRIMARY KEY (interval, symbol)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_closes (
            symbol TEXT NOT NULL,
            session TEXT NOT NULL,
            close REAL NOT NULL,
            updated_at TEXT,
            PRIMARY KEY (symbol, session)
        )
        """
    )
    # Every buy/sell crossover, stamped with the exact minute bar that produced
    # it. The chart draws one arrow per row, so this is the durable record —
    # the `signal` column on intraday_table only holds the latest state.
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS signal_log (
            symbol TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            signal TEXT NOT NULL,
            price REAL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (symbol, timestamp, signal)
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_signal_log_ts "
        "ON signal_log(timestamp)"
    )
    # Older caches predate these columns; add them in place.
    columns = {
        row[1] for row in connection.execute("PRAGMA table_info(intraday_table)")
    }
    close_columns = {
        row[1] for row in connection.execute("PRAGMA table_info(daily_closes)")
    }
    # `updated_at` lets a live session reuse a close that is only seconds old
    # instead of re-fetching it from Yahoo on every refresh.
    if "updated_at" not in close_columns:
        connection.execute(
            "ALTER TABLE daily_closes ADD COLUMN updated_at TEXT")
    # Official traded volume, stored the same way as the close: RVOL is the only
    # column that needs it, and re-downloading it on every refresh was the
    # single largest remaining cost once the close was cached.
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_volumes (
            symbol TEXT NOT NULL,
            session TEXT NOT NULL,
            volume REAL NOT NULL,
            updated_at TEXT,
            PRIMARY KEY (symbol, session)
        )
        """
    )
    if "signal" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN signal TEXT")
    if "change_pct" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN change_pct REAL")
    # `distance` is the intraday EMA(5) - session VWAP column.
    if "distance" not in columns:
        connection.execute("ALTER TABLE intraday_table ADD COLUMN distance REAL")
    # `last_bar_ts`/`bar_count` let Live skip tickers whose bars did not change.
    if "last_bar_ts" not in columns:
        connection.execute(
            "ALTER TABLE intraday_table ADD COLUMN last_bar_ts INTEGER")
    if "bar_count" not in columns:
        connection.execute(
            "ALTER TABLE intraday_table ADD COLUMN bar_count INTEGER")
    # Rows written by an older indicator methodology must not be reused.
    if "indicator_version" not in columns:
        connection.execute(
            "ALTER TABLE intraday_table ADD COLUMN indicator_version INTEGER")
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


# US regular session, in ET. Only used for the S&P 500 intraday universe; the
# Indian lists use the NSE window above.
_US_OPEN = (9, 30)
_US_CLOSE = (16, 0)
_US_ZONE = ZoneInfo("America/New_York")


def _session_window(universe: str | None) -> tuple[ZoneInfo, tuple[int, int],
                                                   tuple[int, int]]:
    """The exchange zone and open/close times for one intraday universe.

    The intraday lists are not all Indian: S&P 500 trades in New York. Reading
    the window from the universe's own indices JSON (`market` / `source_market`)
    is what makes the "market is open" state correct for both.
    """
    try:
        source = market_config(universe or _DEFAULT_UNIVERSE).get("source_market")
    except (KeyError, ValueError):
        source = None
    if source == "us":
        return _US_ZONE, _US_OPEN, _US_CLOSE
    return _INDIA_ZONE, _NSE_OPEN, _NSE_CLOSE


def _market_open(universe: str | None = None,
                 now: datetime | None = None) -> bool:
    """Whether this universe's exchange session is currently trading.

    Live polls every minute; outside these hours Yahoo has nothing new to give,
    so the whole download can be skipped and the cached table returned as-is.
    """
    zone, open_hm, close_hm = _session_window(universe)
    local_now = (now or datetime.now(timezone.utc)).astimezone(zone)
    if local_now.weekday() >= 5:
        return False
    open_at = local_now.replace(
        hour=open_hm[0], minute=open_hm[1], second=0, microsecond=0)
    close_at = local_now.replace(
        hour=close_hm[0], minute=close_hm[1], second=0, microsecond=0)
    return open_at <= local_now <= close_at


def _nse_market_open(now: datetime | None = None) -> bool:
    """Whether the NSE cash session is trading (kept for existing callers)."""
    return _market_open(None, now)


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
    try:
        return yf.download(**options)
    except Exception as exc:  # noqa: BLE001 - surface the real reason
        # A rate limit is the common failure and reads as "no data" otherwise,
        # which sends the user looking for a bug in the ticker list.
        if "rate limit" in str(exc).lower() or "429" in str(exc):
            raise RuntimeError(
                "Yahoo Finance is rate-limiting 1-minute downloads. "
                "Wait a few minutes and try again, or lower the worker count."
            ) from exc
        raise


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


def _universe_currency(universe: str | None) -> str:
    """The currency an intraday universe's prices are quoted in.

    Read from the index's own JSON, so a US list shows USD and an Indian one
    INR instead of every universe being labelled INR.
    """
    try:
        return market_config(universe or _DEFAULT_UNIVERSE).get("currency") or "INR"
    except KeyError:
        return "INR"


def _intraday_yahoo_symbol(universe: str | None, symbol: str,
                           records: list[dict] | None = None) -> str:
    """The Yahoo ticker for one intraday universe member.

    A record that carries its own `yahoo_symbol` (commodities, cryptos,
    currencies) uses it verbatim. Otherwise the suffix comes from the index's
    own `market` field, so a US list gets bare tickers and an Indian one gets
    `.NS` — the old hard-coded `.NS` broke every non-Indian universe.
    """
    if records:
        for record in records:
            if record.get("symbol") == symbol:
                explicit = record.get("yahoo_symbol")
                if explicit:
                    return str(explicit)
                break
    if symbol in _FNO_INDEX_YAHOO_SYMBOLS:
        return _FNO_INDEX_YAHOO_SYMBOLS[symbol]
    try:
        suffix = market_config(universe or _DEFAULT_UNIVERSE).get("suffix", "")
    except KeyError:
        suffix = ".NS"
    return symbol + suffix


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
        symbol: _intraday_yahoo_symbol(universe, symbol, records)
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
            f"Yahoo Finance returned no {cfg['label']} 1-minute data. "
            "If this repeats, Yahoo is likely rate-limiting — wait a few "
            "minutes and retry with fewer workers.")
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


def _combined_bars(symbol: str, market: str,
                   universe: str | None) -> pd.DataFrame | None:
    """Daily candles stitched onto the cached minute bars.

    The two sources overlap: the daily database holds a bar for every session
    up to the last completed one, and the intraday cache holds minute bars for
    the last few sessions. Stitching them naively would draw the same session
    twice — once as a daily candle and again as a cluster of minute candles.

    So the daily series is truncated to sessions strictly *before* the first
    session the minute cache covers, and the minute bars supply everything from
    there on. The result is one continuous, non-overlapping series: months of
    daily candles, then a fine-grained tail.

    Returns None when neither source has data.
    """
    daily = None
    if _is_market(market):
        daily = storage.read_bars(market_config(market)["bars"], symbol)
    if daily is not None and not daily.empty:
        daily = daily.copy()
        daily.index = pd.to_datetime(daily.index).tz_localize(None).normalize()
        daily = daily.sort_index()
        daily = daily.dropna(subset=["Open", "High", "Low", "Close"])
        daily = daily[~daily.index.duplicated(keep="last")]

    minute = None
    if universe is not None:
        try:
            minute = _read_intraday_cache(symbol, universe)
        except Exception:
            minute = None
    if minute is not None and minute.empty:
        minute = None

    if minute is not None:
        # The cache is UTC; the daily bars are naive local dates. Compare on
        # the exchange's own calendar so a session never lands on two dates.
        zone = _exchange_time_zone(market)
        local_days = minute.index.tz_convert(zone).normalize()
        first_minute_day = local_days.min().tz_localize(None)
        if daily is not None and not daily.empty:
            daily = daily[daily.index < first_minute_day]
        # Re-index the minute bars onto naive local timestamps so both halves
        # share one index type.
        minute = minute.copy()
        minute.index = minute.index.tz_convert(zone).tz_localize(None)

    if daily is None or daily.empty:
        return minute
    if minute is None or minute.empty:
        return daily
    combined = pd.concat([daily, minute])
    combined = combined[~combined.index.duplicated(keep="last")]
    return combined.sort_index()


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
                   interval: str,
                   signal_counts: dict[str, dict[str, int]] | None = None
                   ) -> tuple[list[list], list[tuple]]:
    """Turn per-symbol indicator dicts into table rows + snapshot rows."""
    rows = []
    snapshot_rows = []
    counts = signal_counts or {}
    refreshed_at = datetime.now(timezone.utc).isoformat()
    for record in records:
        values = indicator_rows.get(record["symbol"].upper())
        if values is None:
            values = {
                "price": None, "signal": None, "change_pct": None, "adx": None,
                "distance": None, "rvol": None, "macd": None, "stoch_rsi": None,
            }
        tally = counts.get(record["symbol"].upper()) or {}
        merged = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "buy_count": tally.get("buy", 0),
            "sell_count": tally.get("sell", 0),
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
            _py(merged["distance"]),
            refreshed_at,
            values.get("last_bar_ts"),
            values.get("bar_count"),
            _INDICATOR_VERSION,
        ))
    return rows, snapshot_rows


def _previous_indicator_rows(interval: str,
                             universe: str | None = None) -> dict[str, dict]:
    """The last snapshot's indicator values, keyed by symbol.

    Live reuses these for tickers that received no new bar, so a quiet minute
    costs one aggregate query instead of 200 indicator recomputations.

    Rows written by an older indicator methodology are discarded: the snapshot
    carries `indicator_version`, and a mismatch forces a full recompute so a
    change to how a column is derived takes effect on the next refresh instead
    of being masked by the reuse path.
    """
    cfg = _universe_config(universe)
    if not cfg["cache"].exists():
        return {}
    connection = _open_intraday_cache(universe, create=False)
    try:
        rows = connection.execute(
            """
            SELECT symbol, price, change_pct, adx, rvol, macd, stoch_rsi,
                   signal, distance, last_bar_ts, bar_count, indicator_version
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
            "distance": distance,
            "last_bar_ts": last_bar_ts,
            "bar_count": bar_count,
            "indicator_version": indicator_version,
        }
        for (symbol, price, change_pct, adx, rvol, macd, stoch_rsi, signal,
             distance, last_bar_ts, bar_count, indicator_version) in rows
    }


def _build_intraday_response(interval: str, workers: int,
                             progress: Callable[[int, int], None] | None = None,
                             universe: str | None = None,
                             timings: dict | None = None,
                             need_rvol: bool = True) -> dict:
    cfg = _universe_config(universe)
    t_records = time.monotonic()
    records = _universe_records(universe)
    if timings is not None:
        timings.setdefault("phases", {})["read_records"] = round(
            time.monotonic() - t_records, 3)
    cache = _sync_intraday_cache(workers, records, progress, universe, timings)
    symbols = [record["symbol"] for record in records]
    total = max(1, len(records) * 3)

    t_indicators = time.monotonic()
    # Which tickers actually moved? One aggregate query answers it, and the
    # rest keep the indicator values already in the snapshot table.
    t_fingerprint = time.monotonic()
    fingerprint = _intraday_fingerprint(symbols, universe)
    t_previous = time.monotonic()
    previous = _previous_indicator_rows(interval, universe)
    # Official daily closes for both ends of the % ratio. The numerator matters
    # as much as the baseline: the last 1-minute bar stops at 15:29 and misses
    # the closing auction, so it is not the official close.
    previous_closes = _previous_closes(symbols, universe)
    latest_closes = _latest_closes(symbols, universe)
    # RVOL is the only column that needs the official traded volume, and it
    # costs a Yahoo round-trip of its own. When the user has hidden it, skip
    # the fetch entirely and let the column stay blank.
    latest_volumes = _latest_volumes(symbols, universe) if need_rvol else {}
    if timings is not None:
        phases = timings.setdefault("phases", {})
        phases["fingerprint"] = round(t_previous - t_fingerprint, 3)
        phases["snapshot_read"] = round(time.monotonic() - t_previous, 3)
    indicator_rows: dict[str, dict | None] = {}
    stale = []
    # Every column the snapshot stores. A row missing any of them is not
    # reusable: it was written by an older methodology or a failed refresh, and
    # reusing it would keep that cell blank forever because the bars never
    # change again.
    required_values = ("adx", "distance", "rvol", "macd", "stoch_rsi")
    for symbol in symbols:
        key = symbol.upper()
        current = fingerprint.get(key)
        cached = previous.get(key)
        has_values = cached is not None and all(
            cached.get(name) is not None for name in required_values)
        if (has_values and current is not None
                and cached.get("last_bar_ts") == current[0]
                and cached.get("bar_count") == current[1]
                and cached.get("indicator_version") == _INDICATOR_VERSION):
            indicator_rows[key] = cached
        else:
            stale.append(symbol)

    if timings is not None:
        timings.setdefault("phases", {})["reused_symbols"] = len(symbols) - len(stale)
        timings["phases"]["recomputed_symbols"] = len(stale)
        timings["phases"]["pool_spawns"] = _INDICATOR_POOL_SPAWNS

    if stale:
        computed = _compute_indicator_rows(
            stale, interval, universe, workers, timings,
            previous_closes, latest_closes, latest_volumes)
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

    rows, snapshot_rows = _intraday_rows(
        records, indicator_rows, interval,
        _signal_counts(universe, interval))

    t_snapshot = time.monotonic()
    connection = _open_intraday_cache(universe)
    try:
        connection.execute("DELETE FROM intraday_table WHERE interval = ?", (interval,))
        connection.executemany(
            """
            INSERT INTO intraday_table
            (interval, symbol, name, sector, price, change_pct, adx, rvol, macd,
             stoch_rsi, signal, distance, refreshed_at, last_bar_ts, bar_count,
             indicator_version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            snapshot_rows,
        )
        connection.commit()
    finally:
        connection.close()
    if timings is not None:
        timings["phases"]["snapshot_write"] = round(
            time.monotonic() - t_snapshot, 3)
        # Everything after the download: the part that scales with ticker count
        # rather than with the network.
        timings["phases"]["compute_total"] = round(
            time.monotonic() - t_indicators, 3)

    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": _universe_currency(universe),
        "interval": interval,
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "n": len(rows),
        "cache": cache,
        "columns": _intraday_columns(universe),
        "rows": rows,
    }

def _empty_intraday_response(interval: str, cfg: dict,
                             records: list[dict],
                             universe: str | None = None) -> dict:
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
            None, None, None, None, None, None, None, None,
            0, 0,
        ]
        for record in records
    ]
    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": _universe_currency(universe),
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
        "columns": _intraday_columns(universe),
        "rows": rows,
    }


def _build_cached_intraday_response(interval: str,
                                    universe: str | None = None) -> dict:
    """Build the table from SQLite without contacting Yahoo or spawning workers."""
    cfg = _universe_config(universe)
    records = _universe_records(universe)
    # Read-only: never create the cache just to render an empty table.
    if not cfg["cache"].exists():
        return _empty_intraday_response(interval, cfg, records, universe)
    try:
        connection = _open_intraday_cache(universe, create=False)
        try:
            snapshot = pd.read_sql_query(
                """
                SELECT symbol, name, sector, price, change_pct, adx, rvol, macd,
                       stoch_rsi, signal, distance, refreshed_at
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
    except (sqlite3.Error, pd.errors.DatabaseError):
        # A cache that is mid-write, half-created, or from an older schema must
        # not break the table. Show the universe with blank cells; the next
        # incremental load rebuilds it.
        return _empty_intraday_response(interval, cfg, records, universe)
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
        counts = _signal_counts(universe, interval)
        for record in records:
            cached = cached_by_symbol.get(record["symbol"])
            tally = counts.get(record["symbol"].upper()) or {}
            rows.append([
                record["symbol"],
                record.get("name", ""),
                record.get("sector", ""),
                _py(cached.price) if cached else None,
                _py(cached.change_pct) if cached else None,
                _py(cached.adx) if cached else None,
                _py(cached.distance) if cached else None,
                _py(cached.rvol) if cached else None,
                _py(cached.macd) if cached else None,
                _py(cached.stoch_rsi) if cached else None,
                _py(cached.signal) if cached else None,
                tally.get("buy", 0),
                tally.get("sell", 0),
            ])
        refreshed_at = str(snapshot["refreshed_at"].iloc[0]) if "refreshed_at" in snapshot else datetime.now(timezone.utc).isoformat()
        return {
            "market": "nifty200",
            "label": cfg["label"],
            "currency": _universe_currency(universe),
            "interval": interval,
            "refreshed_at": refreshed_at,
            "n": len(rows),
            "cache": snapshot_counts,
            "columns": _intraday_columns(universe),
            "rows": rows,
        }

    rows = []
    cached_stocks = 0
    cached_bars = 0
    symbols = [record["symbol"] for record in records]
    # The 1m snapshot is already in the table, so this path only runs for the
    # other intervals — where the indicators must be recomputed from bars.
    indicator_rows = _compute_indicator_rows(
        symbols, interval, universe, _intraday_default_workers(),
        previous_closes=_previous_closes(symbols, universe),
        latest_closes=_latest_closes(symbols, universe),
        latest_volumes=_latest_volumes(symbols, universe))
    cached_stocks = sum(1 for values in indicator_rows.values() if values)
    cached_bars = _intraday_bar_count(symbols, universe)
    counts = _signal_counts(universe, interval)

    for record in records:
        values = indicator_rows.get(record["symbol"].upper())
        if values is None:
            values = {
                "price": None, "signal": None, "change_pct": None, "adx": None,
                "distance": None, "rvol": None, "macd": None, "stoch_rsi": None,
            }
        tally = counts.get(record["symbol"].upper()) or {}
        merged = {
            "symbol": record["symbol"],
            "name": record.get("name", ""),
            "sector": record.get("sector", ""),
            "buy_count": tally.get("buy", 0),
            "sell_count": tally.get("sell", 0),
            **values,
        }
        rows.append([_py(merged[column["key"]]) for column in _INTRADAY_COLUMNS])

    return {
        "market": "nifty200",
        "label": cfg["label"],
        "currency": _universe_currency(universe),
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
        "columns": _intraday_columns(universe),
        "rows": rows,
    }


# ---- intraday timing log ---------------------------------------------------
# Every incremental refresh appends one row to data/logs/incr_refresh_log.xlsx,
# so worker counts and download times can be compared over time — and the file
# opens directly in Excel. The UI reads the same workbook, so there is one
# source of truth rather than a JSON mirror that can drift.
_TIMINGS_FILE = _LOGS_DIR / "incr_refresh_log.xlsx"
_TIMINGS_LOCK = threading.Lock()
_TIMINGS_LIMIT = 500
# Column order in the workbook. Kept in one place so the writer and the reader
# cannot disagree about which cell holds what.
_TIMINGS_COLUMNS = [
    ("universe", "Universe"),
    ("started_at", "Start"),
    ("finished_at", "End"),
    ("seconds", "Time (s)"),
    ("download_seconds", "Download (s)"),
    ("workers", "Workers"),
    ("ok", "OK"),
    # Per-stage breakdown, so a slow refresh can be attributed to the network,
    # the indicator maths, or the SQLite write instead of guessed at.
    ("lock_wait", "Lock wait (s)"),
    ("download_wait", "DL wait (s)"),
    ("parse_seconds", "Parse (s)"),
    ("write_seconds", "Bars write (s)"),
    ("fingerprint_seconds", "Fingerprint (s)"),
    ("snapshot_read_seconds", "Snap read (s)"),
    ("indicators_seconds", "Indicators (s)"),
    ("snapshot_write_seconds", "Snap write (s)"),
    ("compute_seconds", "Compute (s)"),
    ("recomputed", "Recomputed"),
    ("reused", "Reused"),
    ("new_bars", "New bars"),
]


def _read_timings() -> list[dict]:
    """Every logged refresh, oldest first, read from the workbook.

    A missing or unreadable file is treated as an empty log: the timing record
    is diagnostic, so it must never break a refresh or the UI.
    """
    if not _TIMINGS_FILE.exists():
        return []
    try:
        from openpyxl import load_workbook
        workbook = load_workbook(_TIMINGS_FILE, read_only=True, data_only=True)
    except Exception:
        return []
    try:
        sheet = workbook.active
        rows = sheet.iter_rows(values_only=True)
        try:
            header = next(rows)
        except StopIteration:
            return []
        # Map the sheet's own header back to our keys, so a column reordered by
        # hand in Excel still reads correctly.
        labels = {str(value).strip(): index
                  for index, value in enumerate(header) if value is not None}
        positions = {}
        for key, label in _TIMINGS_COLUMNS:
            if label in labels:
                positions[key] = labels[label]
        out = []
        for values in rows:
            if values is None or all(v is None for v in values):
                continue
            record = {}
            for key, index in positions.items():
                value = values[index] if index < len(values) else None
                record[key] = value
            if record.get("universe") is None:
                continue
            out.append(record)
        return out
    finally:
        try:
            workbook.close()
        except Exception:
            pass


def _write_timings(rows: list[dict]) -> None:
    """Rewrite the whole workbook from `rows` (oldest first).

    Excel has no append API, so each write rebuilds the sheet. The log is
    capped at `_TIMINGS_LIMIT` rows, which keeps the rewrite cheap.
    """
    from openpyxl import Workbook
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "refresh_log"
    sheet.append([label for _key, label in _TIMINGS_COLUMNS])
    for row in rows:
        sheet.append([row.get(key) for key, _label in _TIMINGS_COLUMNS])
    # Freeze the header and size the columns so the file is readable in Excel.
    sheet.freeze_panes = "A2"
    for index, (key, label) in enumerate(_TIMINGS_COLUMNS, start=1):
        width = 22 if key in ("started_at", "finished_at") else max(10, len(label) + 2)
        sheet.column_dimensions[sheet.cell(row=1, column=index).column_letter].width = width
    _LOGS_DIR.mkdir(parents=True, exist_ok=True)
    temp = _TIMINGS_FILE.with_suffix(".xlsx.tmp")
    workbook.save(temp)
    os.replace(temp, _TIMINGS_FILE)


def _record_intraday_timing(universe: str | None, started_at: datetime,
                            seconds: float, workers: int, ok: bool,
                            phases: dict | None = None) -> None:
    """Append one timing row (best effort; never masks the job's own result)."""
    try:
        cfg = _universe_config(universe)
    except ValueError:
        return
    finished = started_at + timedelta(seconds=float(seconds))
    row = {
        "universe": cfg["key"],
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": finished.isoformat(timespec="seconds"),
        "seconds": round(float(seconds), 3),
        "workers": int(workers),
        "ok": bool(ok),
    }
    # The Yahoo fetch time is the one phase worth surfacing on its own: it is
    # the part of the job that depends on the network rather than the CPU, so
    # it is what explains a slow refresh.
    if phases:
        if phases.get("download") is not None:
            row["download_seconds"] = round(float(phases["download"]), 3)
        # Flatten the stage timings into their own columns. A workbook cell
        # cannot hold a nested dict, and one column per stage is what makes the
        # sheet sortable and filterable in Excel.
        for key, column in (
            ("lock_wait", "lock_wait"),
            ("download_wait", "download_wait"),
            ("parse", "parse_seconds"),
            ("write", "write_seconds"),
            ("fingerprint", "fingerprint_seconds"),
            ("snapshot_read", "snapshot_read_seconds"),
            ("indicators", "indicators_seconds"),
            ("snapshot_write", "snapshot_write_seconds"),
            ("compute_total", "compute_seconds"),
        ):
            if phases.get(key) is not None:
                row[column] = round(float(phases[key]), 3)
        for key, column in (
            ("recomputed_symbols", "recomputed"),
            ("reused_symbols", "reused"),
            ("upsert_rows", "new_bars"),
        ):
            if phases.get(key) is not None:
                row[column] = int(phases[key])
    try:
        with _TIMINGS_LOCK:
            rows = _read_timings()
            rows.append(row)
            rows = rows[-_TIMINGS_LIMIT:]
            _write_timings(rows)
    except Exception:
        # A locked workbook (open in Excel) or a missing openpyxl must not fail
        # the refresh that produced the timing.
        pass


@app.get("/api/intraday/timings")
def intraday_timings(universe: str | None = None, limit: int = 200):
    """Timing history for the refresh log, oldest first."""
    rows = _read_timings()
    if universe:
        rows = [r for r in rows if r.get("universe") == universe]
    limit = max(1, min(int(limit or 200), _TIMINGS_LIMIT))
    return {"timings": rows[-limit:], "file": _TIMINGS_FILE.name}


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
            _write_timings(rows)
        except Exception as exc:
            return JSONResponse(
                {"ok": False, "error": f"Could not clear timings: {exc}"},
                status_code=500,
            )
    return {"ok": True, "remaining": len(rows)}


def _run_intraday_job(job_id: str, interval: str, workers: int,
                      universe: str | None = None,
                      need_rvol: bool = True) -> None:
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
            need_rvol=need_rvol,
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
                        universe: str | None,
                        need_rvol: bool = True) -> JSONResponse:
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
                               key, need_rvol, key="intraday-" + key)


def _run_intraday_sync(interval: str, workers: int | None,
                       universe: str | None,
                       force: bool = False,
                       need_rvol: bool = True) -> dict | JSONResponse:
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
    if not force and not _market_open(key):
        # Live tick with the market shut: serve the cache, touch nothing.
        result = _build_cached_intraday_response(interval, key)
        result["market_closed"] = True
        return result
    started_at = datetime.now(timezone.utc)
    started_monotonic = time.monotonic()
    timings: dict = {}
    try:
        result = _build_intraday_response(
            interval, worker_count, universe=key, timings=timings,
            need_rvol=need_rvol)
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
    """The Intraday dropdown: NIFTY 200, NIFTY 500 and S&P 500."""
    return {
        "universes": [
            {"key": key, "label": key, **_universe_status(key)}
            for key in _universe_keys()
        ],
        "default": _DEFAULT_UNIVERSE,
    }


@app.get("/api/indices")
def indices_catalogue():
    """Every list in data/indices/, with its metadata, for the dropdowns.

    The Investment and Intraday dropdowns both read this, so a list appears in
    the UI as soon as "Load Indices" writes its JSON.

    `_INVESTMENT_EXCLUDED` removes lists that are intraday-only. NIFTY 200 is
    a trading universe for the Intraday tab, not an investment index, so it is
    offered there but not in the Investment dropdown.
    """
    entries = []
    if _INDICES_DIR.exists():
        for path in sorted(_INDICES_DIR.glob("*.json"), key=lambda p: p.stem.lower()):
            if path.stem in _INVESTMENT_EXCLUDED:
                continue
            entry = {"key": path.stem, "label": path.stem}
            try:
                payload = json.loads(path.read_text(encoding="utf-8-sig"))
            except (OSError, ValueError):
                payload = None
            if isinstance(payload, dict):
                entry.update({
                    "label": payload.get("label") or path.stem,
                    "kind": payload.get("kind"),
                    "count": payload.get("count"),
                    "loaded_at": payload.get("loaded_at"),
                    "market": payload.get("market"),
                    "currency": payload.get("currency"),
                })
            entries.append(entry)
    return {"indices": entries, "count": len(entries)}


@app.post("/api/intraday/{universe}/jobs")
def start_intraday_universe_job(universe: str, interval: str = "1m",
                                workers: int | None = None,
                                force: bool = True,
                                need_rvol: bool = True):
    """Start an intraday refresh for one universe; poll the shared job status.

    This is the Incremental Load button, so it defaults to `force=true` and
    always contacts Yahoo. `need_rvol=false` skips the volume download when the
    RVOL column is hidden.
    """
    return _start_intraday_job(interval, workers, universe, need_rvol)


@app.post("/api/intraday/{universe}")
def intraday_universe(universe: str, interval: str = "5m",
                      workers: int | None = None, force: bool = False,
                      need_rvol: bool = True):
    """Refresh and cache one universe's 1-minute bars, then return indicators.

    `force=true` (the Incremental Load button) always contacts Yahoo; the Live
    poll leaves it off so a closed market costs nothing.
    """
    return _run_intraday_sync(interval, workers, universe, force=force,
                              need_rvol=need_rvol)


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
            payload = json.loads(cfg["detail"].read_text(encoding="utf-8-sig"))
            records = payload.get("records") if isinstance(payload, dict) else payload
            list_ready = isinstance(records, list) and bool(records)
        except (OSError, ValueError):
            list_ready = False

    # `cache_ready` means the cache file exists (the list refresh creates it
    # with an empty schema). `cache_has_bars` says whether the incremental load
    # has actually filled it, which is what the first-run flow waits for.
    cache_exists = cfg["cache"].exists()
    cache_has_bars = False
    refreshed_at = None
    if cache_exists:
        try:
            connection = sqlite3.connect(
                f"file:{cfg['cache'].as_posix()}?mode=ro", uri=True, timeout=10
            )
            try:
                cache_has_bars = connection.execute(
                    "SELECT 1 FROM minute_bars LIMIT 1"
                ).fetchone() is not None
                # The Data Load menu shows one section per universe, so each
                # needs its own "last updated" stamp rather than the stamp of
                # whichever universe the table happens to be displaying.
                row = connection.execute(
                    "SELECT MAX(refreshed_at) FROM intraday_table WHERE interval = '1m'"
                ).fetchone()
                refreshed_at = row[0] if row else None
            finally:
                connection.close()
        except sqlite3.Error:
            cache_has_bars = False

    return {
        "list_ready": list_ready,
        "cache_ready": cache_exists,
        "cache_has_bars": cache_has_bars,
        "refreshed_at": refreshed_at,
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
        # (S&P_500_Table_Data / NIFTY_500_Table_Data). The first-run prompt uses these to show the same
        # guided flow as Intraday-FNO when a market has never been loaded.
        "markets": {
            market: {
                "list_ready": market_config(market)["detail"].exists(),
                "table_ready": storage.scan_table_exists(market_config(market)["table"]),
            }
            for market in market_keys()
        },
    }


# ---- chart data -----------------------------------------------------------
# Resample rule per interval. Anything coarser than daily is aggregated from
# the daily cache; NIFTY 200 intraday bars are fetched separately from Yahoo.
_RESAMPLE = {"1D": None, "1W": "W-FRI", "1M": "ME"}


def _chart_time(timestamp, intraday: bool, zone: str = "Asia/Kolkata"):
    """One bar's time key: a date string for daily bars, epoch seconds otherwise.

    An intraday key is absolute (epoch seconds), so a naive timestamp has to be
    attached to the exchange's own clock before it is converted. Labelling a New
    York bar as IST shifted the whole S&P 500 intraday series by 10.5 hours.
    """
    if not intraday:
        return pd.Timestamp(timestamp).strftime("%Y-%m-%d")
    t = pd.Timestamp(timestamp)
    if t.tzinfo is None:
        t = t.tz_localize(zone)
    return int(t.timestamp())


def _combined_chart_time(timestamp, zone: str = "Asia/Kolkata"):
    """Time key for the combined series.

    Lightweight Charts needs one consistent time type per series, so the whole
    combined series is expressed in epoch seconds. A daily bar sits at the
    session's opening bell, which keeps it ordered before that day's minute
    bars instead of colliding with them at midnight.

    Naive stamps are localised on the exchange's clock, not IST: an S&P 500
    minute bar read as IST instead of New York time landed 10.5 hours early, so
    the combined view showed 05:27 for a 15:57 ET bar.
    """
    t = pd.Timestamp(timestamp)
    if t.tzinfo is None:
        t = t.tz_localize(zone)
    return int(t.timestamp())


def _series(index, values, nd=2, intraday: bool = False,
            combined: bool = False, zone: str = "Asia/Kolkata"):
    """[(date, value)] -> [{time, value}] with NaN dropped (Lightweight Charts
    rejects nulls, so gaps are simply omitted)."""
    out = []
    for t, v in zip(index, values):
        if v is None or pd.isna(v):
            continue
        out.append({
            "time": (_combined_chart_time(t, zone) if combined
                     else _chart_time(t, intraday, zone)),
            "value": round(float(v), nd),
        })
    return out


def _exchange_time_zone(market: str | None) -> str:
    """The IANA zone of the exchange a market or universe trades on.

    Every chart timestamp is epoch seconds, which is zone-less. The chart has to
    know which clock to print those in, and the answer differs per universe: an
    Indian list trades on IST and the S&P 500 on New York time. Falls back to
    IST, which is where every other universe lives.
    """
    try:
        source = market_config(market or _DEFAULT_UNIVERSE).get("source_market")
    except (KeyError, ValueError):
        source = None
    return str(_US_ZONE if source == "us" else _INDIA_ZONE)


def _chart_payload(market: str, symbol: str, currency: str, interval: str,
                   df: pd.DataFrame, intraday: bool = False) -> dict | JSONResponse:
    combined = interval == _COMBINED_INTERVAL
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

    # The combined series is already at its final granularity (daily history
    # plus minute tail), so it must never be resampled.
    rule = None if (intraday or combined) else _RESAMPLE.get(interval.upper())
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
    # The exchange clock every epoch key and label is expressed in.
    zone = _exchange_time_zone(market)
    # The combined series mixes daily dates with minute timestamps, so it uses
    # one epoch-seconds key for every bar.
    time_of = (_combined_chart_time if combined
               else (lambda t: _chart_time(t, intraday, zone)))
    candles = [{
        "time": time_of(t, zone) if combined else time_of(t),
        "open": round(float(o), 2), "high": round(float(h), 2),
        "low": round(float(l), 2), "close": round(float(c), 2),
    } for t, o, h, l, c in zip(df.index, df["Open"], df["High"],
                               df["Low"], df["Close"])]
    volume = [] if vol is None else [
        {"time": time_of(t, zone) if combined else time_of(t), "value": int(v),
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
        # The exchange's IANA zone. The chart sends epoch seconds, and the
        # library formats those in UTC unless told otherwise, so the client
        # needs the zone to label the crosshair and the axis correctly.
        "timeZone": _exchange_time_zone(market),
        "interval": interval.upper(),
        "bars": len(candles),
        "candles": candles,
        "volume": volume,
        "sma20": _series(df.index, sma20, intraday=intraday, combined=combined,
                         zone=zone),
        "sma50": _series(df.index, sma50, intraday=intraday, combined=combined,
                         zone=zone),
        "sma200": _series(df.index, sma200, intraday=intraday, combined=combined,
                          zone=zone),
        "rsi14": _series(df.index, rsi14, 1, intraday, combined=combined,
                         zone=zone),
        "macd": _series(df.index, macd_line, 4, intraday, combined=combined,
                        zone=zone),
        "macdSignal": _series(df.index, macd_sig, 4, intraday, combined=combined,
                              zone=zone),
        "macdHist": _series(df.index, macd_hist, 4, intraday, combined=combined,
                            zone=zone),
        # Buy/sell arrows. Only the intraday and combined views have a signal
        # log, because the crossover is a session-based intraday rule.
        "signals": _chart_signals(symbol, market, interval, intraday, combined,
                                  df),
    }


def _chart_signals(symbol: str, market: str, interval: str,
                   intraday: bool, combined: bool,
                   df: pd.DataFrame | None = None) -> list[dict]:
    """Every buy/sell crossover in the bars the chart is about to draw.

    The crossovers are recomputed from the displayed frame rather than read
    from `signal_log`. The log only grows while a refresh runs, so a ticker
    whose bars were cached before the log existed would show almost no arrows —
    and a chart of older history would show none at all. Recomputing means the
    arrows always match the candles on screen, and the count is the full set of
    signals in the visible range.

    Each entry carries the bar time, the direction, and the candle's own
    close so the arrow can be pinned to the bar it fired on.
    """
    if not (intraday or combined):
        return []
    universe = _chart_universe(market)
    if universe is None:
        return []
    if df is None or df.empty:
        return []
    try:
        crossovers = _signal_crossovers(df, universe)
    except (sqlite3.Error, OSError, ValueError, KeyError):
        return []
    if not crossovers:
        return []
    # Only bars the chart actually contains can carry a marker; Lightweight
    # Charts rejects a time the series does not hold.
    present = {_chart_time(t, True, _exchange_time_zone(market))
               for t in df.index}
    return [{"time": ts, "signal": sig, "price": price}
            for ts, sig, price in crossovers if ts in present]


# The Intraday tab charts one universe at a time. The UI sends the universe key
# as the chart market, so any list in data/ works without a lookup table.
def _chart_universe(market: str) -> str | None:
    """The universe key when `market` names an intraday list, else None.

    Every index in data/indices/ is a valid intraday universe, including the
    two daily ones (SNP 500, NIFTY 500) — the caller decides between daily and
    intraday bars from the requested interval.
    """
    try:
        return _universe_config(market)["key"]
    except ValueError:
        return None


@app.get("/api/prices/{market}/{symbol}")
def prices(market: str, symbol: str, interval: str = "1D"):
    """OHLCV and indicators for a ticker's chart interval."""
    # The Investment dropdown sends the indices key, so map it back to the
    # daily market whose bar database holds the candles. The original key is
    # kept because the intraday cache is addressed by the indices key, not by
    # the daily market it maps to.
    index_key = market
    market = _DAILY_MARKET_BY_INDEX.get(market, market)
    # The combined view: daily history plus the cached minute tail, in one
    # series. It needs both sources, so it is resolved before the split below.
    if interval == _COMBINED_INTERVAL:
        universe = _chart_universe(index_key) or _chart_universe(market)
        df = _combined_bars(symbol, market, universe)
        if df is None or df.empty:
            return JSONResponse(
                {"error": f"no price data for {symbol}"}, status_code=404)
        currency = (_universe_currency(universe) if universe is not None
                    else market_config(market)["currency"])
        return _chart_payload(market, symbol, currency, interval, df,
                              intraday=True)
    # Every index in data/indices/ is both a daily market and an intraday
    # universe, so the requested interval decides which one serves the chart:
    # 1m/2m/5m come from the intraday cache, anything else from the daily bars.
    wants_intraday = _is_intraday_interval(interval)
    if _is_market(market) and not wants_intraday:
        cfg = market_config(market)
        df = storage.read_bars(cfg["bars"], symbol)
        if df is None or df.empty:
            return JSONResponse(
                {"error": f"no price data for {symbol}"}, status_code=404)
        return _chart_payload(market, symbol, cfg["currency"], interval, df)

    universe = _chart_universe(index_key) or _chart_universe(market)
    if universe is not None:
        if not wants_intraday:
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
        return _chart_payload(market, symbol, _universe_currency(universe),
                              interval, df, intraday=True)

    return JSONResponse({"error": f"unknown market '{market}'"}, status_code=404)


# ---- strategies / indicators ----------------------------------------------
# Every module under src/indicators that exposes INDICATOR + compute() is
# auto-registered (see src/indicators/__init__.py). The UI lists them under the
# "Custom" group of the indicator menu and fetches one's overlay from
# /api/strategies/{id}/apply.

def _load_bars(market: str, symbol: str, interval: str) -> pd.DataFrame | None:
    """The same OHLC frame the chart shows, so overlays line up with candles."""
    index_key = market
    market = _DAILY_MARKET_BY_INDEX.get(market, market)
    # Same split as /api/prices: the interval decides daily vs intraday, so an
    # index that is both still gets the right frame for its overlay.
    wants_intraday = _is_intraday_interval(interval)
    if _is_market(market) and not wants_intraday:
        df = storage.read_bars(market_config(market)["bars"], symbol)
        if df is None or df.empty:
            return None
    else:
        universe = _chart_universe(index_key) or _chart_universe(market)
        if universe is None:
            return None
        if not wants_intraday:
            return None
        return _intraday_bars(symbol, interval, universe)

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
    if not _is_market(market) and _chart_universe(market) is None \
            and market not in _DAILY_MARKET_BY_INDEX:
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


# ---- BullBot chat ---------------------------------------------------------
# The floating chat in Trading.html talks to AI/deepagent.py, which answers
# with GitHub Copilot using the VS Code login the user already has.
@app.get("/api/chat/status")
def chat_status() -> dict:
    """Whether the chat can reach Copilot, and as whom."""
    try:
        return {"ok": True, **deepagent.status()}
    except Exception as exc:  # noqa: BLE001 - never break the UI over this
        return {"ok": False, "connected": False, "error": str(exc)}


@app.post("/api/chat")
async def chat(request: Request) -> dict:
    """Answer one chat question.

    Body: {"message": str, "history": [{"role", "content"}], "context": {...}}
    """
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001 - an empty body is a client bug, not a crash
        body = {}
    message = str(body.get("message") or "").strip()
    if not message:
        return JSONResponse(
            {"ok": False, "error": "Ask me something first."}, status_code=400)
    history = body.get("history")
    context = body.get("context")
    try:
        # The Copilot call is blocking, so it runs in a worker thread and the
        # event loop stays free for the table's own polling.
        result = await asyncio.to_thread(
            deepagent.ask, message,
            history if isinstance(history, list) else None,
            context if isinstance(context, dict) else None,
        )
    except Exception as exc:  # noqa: BLE001 - report, never 500 the chat
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    return result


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


@app.get("/AI/{name:path}")
def ai_asset(name: str) -> FileResponse:
    """Serve the AI folder's images (the BullBot chat icon)."""
    f = (ROOT / "AI" / name).resolve()
    if not f.is_relative_to((ROOT / "AI").resolve()) or not f.is_file():
        return JSONResponse({"error": "not found"}, status_code=404)
    return FileResponse(f)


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