"""Trading data pipeline - two steps, one module.

  STEP 2 Incremental Load data from year 2000 (Yahoo Finance, SQLite cache)
  STEP 3 : Adding indicators to each symbol (writes the UI scan table)

Index membership is not fetched here. Every universe is a JSON in
data/indices/, written by `Load_Indices` (`pixi run load_indices`); this
module only reads that folder.

Outputs (under data/):
  indices/*.json             every tradable universe (written by Load_Indices)
  db/<Index>_Chart_Data.sqlite3   daily OHLCV (daily_bars)
  db/<Index>_Table_Data.sqlite3   flattened table the UI displays
  logs/last_updated.json     {"markets": {...}, "universe_refresh": {...}}
  logs/                      every failure report (fetch_errors_<market>.json, ...)

Incremental by default: a normal run reads each market's own stamp from
logs/last_updated.json, asks Yahoo only for bars from that date onwards, and
UPSERTS them into the existing SQLite history. `--force` is the only mode that
re-downloads the full 2000-onward history and overwrites every file.

Run with:
    pixi run load_indices                   # rebuild data/indices/
    pixi run update-data                    # both markets, incremental append
    pixi run update-data --usa              # USA only
    pixi run update-data --india            # India only
    pixi run update-data --force            # full reload from 2000, overwrite
    pixi run update-data --usa --start 2023-01-01 --interval 1d
                                            # custom Yahoo download window
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import os
import sys
import threading
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

import yfinance as yf

import storage
from indicators import smart_money

log = logging.getLogger("trading")


# ======================================================================
# Shared config - paths + per-market settings
# ======================================================================
ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)
# Everything that is not a loadable cache lives here: the run stamps and every
# failure report. Keeping them out of the data folder means the app can never
# mistake a log file for market data.
LOGS_DIR = DATA_DIR / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)
# Backwards-compatible alias: the folder used to be called `error/`.
ERROR_DIR = LOGS_DIR
# Every index / universe list the "Load Indices" action writes. One JSON per
# list, so the app can offer them all in the Investment and Intraday dropdowns
# without any code change.
INDICES_DIR = DATA_DIR / "indices"
INDICES_DIR.mkdir(parents=True, exist_ok=True)
# Every SQLite database lives here: daily bars, scan tables and the per-universe
# intraday caches. One storage engine, one folder.
DB_DIR = DATA_DIR / "db"
DB_DIR.mkdir(parents=True, exist_ok=True)

# Each market: its own cache files so two indices never touch each other's
# data. The detail file is the single source of truth for index membership —
# the symbol list is derived from it. Daily bars and the scan table are SQLite
# databases under data/db/.
#
# The two original markets keep their short keys ("us" / "india") because the
# API, the run stamps and the UI all address them that way. Every other index
# in data/indices/ is addressed by its file stem ("NIFTY 200", "Commodities",
# ...) and resolved on demand by `market_config()`.
MARKETS = {
    "us": {
        "label": "SNP 500",
        "suffix": "",            # Yahoo symbol = display symbol
        "currency": "USD",
        "source_market": "us",   # exchange whose session hours apply
        "detail": INDICES_DIR / "SNP 500.json",
        "bars": DB_DIR / "S&P_500_Chart_Data.sqlite3",
        "table": DB_DIR / "S&P_500_Table_Data.sqlite3",
    },
    "india": {
        "label": "NIFTY 500",
        "suffix": ".NS",         # Yahoo symbol = display symbol + ".NS"
        "currency": "INR",
        "source_market": "india",
        "detail": INDICES_DIR / "NIFTY 500.json",
        "bars": DB_DIR / "NIFTY_500_Chart_Data.sqlite3",
        "table": DB_DIR / "NIFTY_500_Table_Data.sqlite3",
    },
}
for _m in MARKETS.values():
    _m["bars"].parent.mkdir(parents=True, exist_ok=True)

# Indices keys that are backed by one of the two original daily markets.
_DAILY_MARKET_BY_INDEX = {"SNP 500": "us", "NIFTY 500": "india"}

# Yahoo suffix per indices `market` field. "global" lists (commodities, cryptos,
# currencies) already carry a full Yahoo ticker in `yahoo_symbol`, so they need
# no suffix.
_SUFFIX_BY_MARKET = {"us": "", "india": ".NS", "global": ""}
_CURRENCY_BY_MARKET = {"us": "USD", "india": "INR", "global": "USD"}


def db_stem(label: str) -> str:
    """The `data/db/` file stem for an index label.

    Matches the existing convention exactly: "S&P 500" -> "S&P_500",
    "NIFTY 500" -> "NIFTY_500". Only characters that are illegal in a Windows
    filename are replaced, so the names stay readable.
    """
    cleaned = "".join(
        "_" if ch in '<>:"/\\|?*' or ch.isspace() else ch
        for ch in str(label).strip()
    )
    return cleaned or "index"


def _read_index_json(key: str) -> dict | None:
    """The parsed indices JSON for one key (None when it does not exist)."""
    path = INDICES_DIR / (key + ".json")
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def market_config(market: str) -> dict:
    """Config for one daily market, resolved from data/indices/ on demand.

    The two original markets ("us" / "india") are returned as-is. Any other
    key is looked up as an indices JSON file stem, so a list that "Load
    Indices" wrote becomes a loadable market with no code change. Its cache
    files follow the same `data/db/` naming convention as the originals.
    """
    if market in MARKETS:
        return MARKETS[market]
    payload = _read_index_json(market)
    if payload is None:
        raise KeyError(f"unknown market '{market}'")
    label = str(payload.get("label") or market)
    source = str(payload.get("market") or "us")
    stem = db_stem(label)
    return {
        "key": market,
        "label": label,
        "suffix": _SUFFIX_BY_MARKET.get(source, ""),
        "currency": str(payload.get("currency")
                        or _CURRENCY_BY_MARKET.get(source, "USD")),
        "detail": INDICES_DIR / (market + ".json"),
        "bars": DB_DIR / f"{stem}_Chart_Data.sqlite3",
        "table": DB_DIR / f"{stem}_Table_Data.sqlite3",
        "source_market": source,
        "kind": payload.get("kind"),
    }


def market_keys() -> list[str]:
    """Every loadable daily market: the two originals plus every indices JSON."""
    keys = list(MARKETS)
    if INDICES_DIR.exists():
        for path in sorted(INDICES_DIR.glob("*.json"), key=lambda p: p.stem.lower()):
            if path.stem in _DAILY_MARKET_BY_INDEX:
                continue
            if path.stem not in keys:
                keys.append(path.stem)
    return keys


def yahoo_symbol_for(market: str, symbol: str) -> str:
    """The Yahoo ticker for a display symbol.

    A record that carries its own `yahoo_symbol` (commodities, cryptos,
    currencies) uses it verbatim; otherwise the market's suffix is appended
    (India needs `.NS`).
    """
    detail = get_details(market).get(symbol) or {}
    explicit = detail.get("yahoo_symbol")
    if explicit:
        return str(explicit)
    return symbol + market_config(market)["suffix"]


# ======================================================================
# Index membership
#   Every universe is a JSON in data/indices/, written by `Load_Indices`
#   (`pixi run load_indices`). `update-data` only ever reads that folder —
#   it never fetches a membership list itself.
# ======================================================================
HEADERS = {"User-Agent": "Mozilla/5.0 (trading-scraper; research use)"}
US_WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
IN_NSE_URL = "https://archives.nseindia.com/content/indices/ind_nifty500list.csv"


def _read_index_records(path: Path) -> list[dict]:
    """The `records` list from an indices JSON.

    Accepts both the envelope "Load Indices" writes (`{"records": [...]}`) and
    a bare list, so a hand-written file still works.
    """
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    records = payload.get("records") if isinstance(payload, dict) else payload
    if not isinstance(records, list):
        raise ValueError(f"{path.name} does not contain a record list")
    return records


def load_tickers(market: str) -> list[str] | None:
    """Cached index membership for a market (None when the file is missing).

    The symbol list is derived from the index-membership file, which is the
    single source of truth — there is no separate symbol-only ticker file.
    """
    p = market_config(market)["detail"]
    if not p.exists():
        return None
    return sorted({r["symbol"] for r in _read_index_records(p)})


# ======================================================================
# LOAD INDICES : every tradable universe in one folder
#   `Load_Indices()` rebuilds data/indices/ from scratch: one JSON per list,
#   each carrying every data point its source exposes (not just names).
#   The app reads that folder to populate the Investment and Intraday
#   dropdowns, so adding a list here is all it takes to offer it in the UI.
# ======================================================================
# NSE's daily "all indices" close file. It is the only public source that
# enumerates every official index in one request, and it carries the day's
# OHLC, points change, P/E, P/B and dividend yield per index.
NSE_INDEX_CLOSE_URL = (
    "https://archives.nseindia.com/content/indices/ind_close_all_{ddmmyyyy}.csv"
)
# NSE's ETF master: symbol, underlying asset, security name, listing date,
# market lot, ISIN, face value and the ETF's asset class.
NSE_ETF_URL = "https://archives.nseindia.com/content/equities/eq_etfseclist.csv"
# NIFTY 200 constituents (the same file the NIFTY 200 refresh uses).
NSE_NIFTY200_URL = (
    "https://archives.nseindia.com/content/indices/ind_nifty200list.csv"
)

# Yahoo universes: (file stem, label, [(symbol, name, group)]).
# `group` is the asset class shown in the Sector column, so the table stays
# readable without a per-row lookup.
YAHOO_COMMODITIES = [
    ("GC=F", "Gold", "Precious Metals"),
    ("SI=F", "Silver", "Precious Metals"),
    ("PL=F", "Platinum", "Precious Metals"),
    ("PA=F", "Palladium", "Precious Metals"),
    ("HG=F", "Copper", "Base Metals"),
    ("ALI=F", "Aluminium", "Base Metals"),
    ("CL=F", "Crude Oil (WTI)", "Energy"),
    ("BZ=F", "Brent Crude", "Energy"),
    ("NG=F", "Natural Gas", "Energy"),
    ("RB=F", "RBOB Gasoline", "Energy"),
    ("HO=F", "Heating Oil", "Energy"),
    ("ZC=F", "Corn", "Agriculture"),
    ("ZW=F", "Wheat", "Agriculture"),
    ("ZS=F", "Soybean", "Agriculture"),
    ("ZM=F", "Soybean Meal", "Agriculture"),
    ("ZL=F", "Soybean Oil", "Agriculture"),
    ("KC=F", "Coffee", "Softs"),
    ("SB=F", "Sugar", "Softs"),
    ("CT=F", "Cotton", "Softs"),
    ("CC=F", "Cocoa", "Softs"),
    ("LE=F", "Live Cattle", "Livestock"),
    ("HE=F", "Lean Hogs", "Livestock"),
]
YAHOO_CRYPTOS = [
    ("BTC-USD", "Bitcoin", "Large Cap"),
    ("ETH-USD", "Ethereum", "Large Cap"),
    ("BNB-USD", "BNB", "Large Cap"),
    ("SOL-USD", "Solana", "Large Cap"),
    ("XRP-USD", "XRP", "Large Cap"),
    ("ADA-USD", "Cardano", "Large Cap"),
    ("DOGE-USD", "Dogecoin", "Meme"),
    ("AVAX-USD", "Avalanche", "Smart Contract"),
    ("DOT-USD", "Polkadot", "Smart Contract"),
    ("LINK-USD", "Chainlink", "Oracle"),
    ("LTC-USD", "Litecoin", "Payments"),
    ("BCH-USD", "Bitcoin Cash", "Payments"),
    ("XLM-USD", "Stellar", "Payments"),
    ("TRX-USD", "TRON", "Smart Contract"),
    ("ATOM-USD", "Cosmos", "Interoperability"),
]
YAHOO_CURRENCIES = [
    ("USDINR=X", "USD/INR", "USD"),
    ("EURINR=X", "EUR/INR", "EUR"),
    ("GBPINR=X", "GBP/INR", "GBP"),
    ("JPYINR=X", "JPY/INR", "JPY"),
    ("AUDINR=X", "AUD/INR", "AUD"),
    ("CADINR=X", "CAD/INR", "CAD"),
    ("CHFINR=X", "CHF/INR", "CHF"),
    ("SGDINR=X", "SGD/INR", "SGD"),
    ("HKDINR=X", "HKD/INR", "HKD"),
    ("AEDINR=X", "AED/INR", "AED"),
    ("CNYINR=X", "CNY/INR", "CNY"),
    ("DX-Y.NYB", "US Dollar Index", "Index"),
]


def _write_index_json(stem: str, payload: dict) -> Path:
    """Atomically write one indices/<stem>.json and return its path."""
    path = INDICES_DIR / (stem + ".json")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".json.tmp")
    try:
        temp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(temp, path)
    finally:
        if temp.exists():
            temp.unlink()
    return path


def _index_payload(stem: str, label: str, kind: str,
                   records: list[dict], **extra) -> dict:
    """The envelope every indices/*.json shares.

    `records` is the ticker list the app consumes; `extra` carries whatever
    else the source exposed (index-level metrics, source URL, counts) so the
    file is useful on its own, not just as a symbol list.
    """
    return {
        "key": stem,
        "label": label,
        "kind": kind,
        "source": extra.pop("source", None),
        "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "count": len(records),
        "records": records,
        **extra,
    }


def _load_sp500() -> dict:
    """S&P 500 from Wikipedia, with every column the table exposes."""
    html = requests.get(US_WIKI_URL, headers=HEADERS, timeout=30).text
    tables = pd.read_html(io.BytesIO(html.encode("utf-8")))
    for t in tables:
        cols = [str(c).strip() for c in t.columns]
        if "Symbol" not in cols:
            continue
        t = t.rename(columns={c: str(c).strip() for c in t.columns})
        records = []
        for r in t.to_dict("records"):
            symbol = str(r.get("Symbol", "")).strip().upper()
            if not symbol:
                continue
            records.append({
                "symbol": symbol.replace(".", "-"),
                "name": str(r.get("Security", "")).strip(),
                "sector": str(r.get("GICS Sector", "")).strip(),
                "headquarters": str(r.get("Headquarters Location", "")).strip(),
                "date_added": str(r.get("Date added", "")).strip(),
                "cik": str(r.get("CIK", "")).strip(),
                "founded": str(r.get("Founded", "")).strip(),
            })
        if not records:
            break
        return _index_payload(
            "SNP 500", "S&P 500", "equity", records,
            source=US_WIKI_URL, market="us", currency="USD", suffix="",
        )
    raise RuntimeError("S&P 500 table not found on the Wikipedia page")


def _load_nifty500() -> dict:
    """NIFTY 500 from NSE's official constituents CSV."""
    r = requests.get(IN_NSE_URL, headers=HEADERS, timeout=30)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    df = df[df["Series"] == "EQ"].drop_duplicates(subset="Symbol")
    records = [{
        "symbol": str(row["Symbol"]).strip().upper(),
        "name": str(row["Company Name"]).strip(),
        "sector": str(row["Industry"]).strip(),
        "series": str(row["Series"]).strip(),
        "isin": str(row["ISIN Code"]).strip(),
    } for row in df.to_dict("records")]
    return _index_payload(
        "NIFTY 500", "NIFTY 500", "equity", records,
        source=IN_NSE_URL, market="india", currency="INR", suffix=".NS",
    )


def _load_nifty200() -> dict:
    """NIFTY 200 from NSE's official constituents CSV."""
    r = requests.get(NSE_NIFTY200_URL, headers=HEADERS, timeout=30)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    if "Series" in df.columns:
        df = df[df["Series"] == "EQ"]
    df = df.drop_duplicates(subset="Symbol")
    records = [{
        "symbol": str(row["Symbol"]).strip().upper(),
        "name": str(row["Company Name"]).strip(),
        "sector": str(row["Industry"]).strip(),
        "series": str(row.get("Series", "")).strip(),
        "isin": str(row.get("ISIN Code", "")).strip(),
    } for row in df.to_dict("records")]
    return _index_payload(
        "NIFTY 200", "NIFTY 200", "equity", records,
        source=NSE_NIFTY200_URL, market="india", currency="INR", suffix=".NS",
    )


def _load_india_indices() -> dict:
    """Every official NSE index, with the day's OHLC and valuation metrics.

    NSE publishes one CSV per trading day. The current day's file may not
    exist yet (or the market may be closed), so the loader walks back up to
    ten calendar days until one is found.
    """
    today = datetime.now(timezone.utc).astimezone(
        ZoneInfo("Asia/Kolkata")).date()
    frame = None
    used_url = None
    for back in range(10):
        day = today - timedelta(days=back)
        url = NSE_INDEX_CLOSE_URL.format(ddmmyyyy=day.strftime("%d%m%Y"))
        try:
            r = requests.get(url, headers=HEADERS, timeout=25)
        except requests.RequestException:
            continue
        if r.ok and len(r.content) > 500:
            frame = pd.read_csv(io.StringIO(r.text))
            used_url = url
            break
    if frame is None:
        raise RuntimeError(
            "NSE's daily all-indices file was not found for the last 10 days"
        )

    def num(value):
        try:
            out = float(str(value).replace(",", ""))
        except (TypeError, ValueError):
            return None
        return out if out == out else None

    records = []
    for row in frame.to_dict("records"):
        name = str(row.get("Index Name", "")).strip()
        if not name:
            continue
        records.append({
            "symbol": name,
            "name": name,
            "sector": "Index",
            "date": str(row.get("Index Date", "")).strip(),
            "open": num(row.get("Open Index Value")),
            "high": num(row.get("High Index Value")),
            "low": num(row.get("Low Index Value")),
            "close": num(row.get("Closing Index Value")),
            "points_change": num(row.get("Points Change")),
            "change_pct": num(row.get("Change(%)")),
            "volume": num(row.get("Volume")),
            "turnover_cr": num(row.get("Turnover (Rs. Cr.)")),
            "pe": num(row.get("P/E")),
            "pb": num(row.get("P/B")),
            "div_yield": num(row.get("Div Yield")),
        })
    return _index_payload(
        "INDIA Indices", "INDIA Indices", "index", records,
        source=used_url, market="india", currency="INR", suffix="",
    )


def _load_india_etfs() -> dict:
    """Every ETF listed on NSE, with its underlying and asset class."""
    r = requests.get(NSE_ETF_URL, headers=HEADERS, timeout=30)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    records = []
    for row in df.to_dict("records"):
        symbol = str(row.get("Symbol", "")).strip().upper()
        if not symbol:
            continue
        records.append({
            "symbol": symbol,
            "name": str(row.get("SecurityName", "")).strip(),
            "sector": str(row.get("ETF Underlying", "")).strip(),
            "underlying": str(row.get("Underlying Asset", "")).strip(),
            "underlying_key": str(row.get("Underlying Key", "")).strip(),
            "listing_date": str(row.get("DateofListing", "")).strip(),
            "market_lot": str(row.get("MarketLot", "")).strip(),
            "isin": str(row.get("ISINNumber", "")).strip(),
            "face_value": str(row.get("FaceValue", "")).strip(),
        })
    return _index_payload(
        "INDIA ETF's", "INDIA ETF's", "etf", records,
        source=NSE_ETF_URL, market="india", currency="INR", suffix=".NS",
    )


def _load_yahoo_universe(stem: str, label: str, kind: str,
                         entries: list[tuple[str, str, str]]) -> dict:
    """A Yahoo-sourced universe (commodities, crypto, currencies).

    Each entry is (yahoo symbol, display name, group). The live quote is
    fetched so the file carries a price and day change, not just names.
    """
    records = []
    for yahoo_symbol, name, group in entries:
        record = {
            "symbol": yahoo_symbol,
            "name": name,
            "sector": group,
            "yahoo_symbol": yahoo_symbol,
        }
        try:
            fast = yf.Ticker(yahoo_symbol).fast_info
            for key, out in (("last_price", "price"),
                             ("previous_close", "prev_close"),
                             ("currency", "currency"),
                             ("year_high", "year_high"),
                             ("year_low", "year_low")):
                try:
                    value = fast[key]
                except (KeyError, TypeError):
                    continue
                if value is None:
                    continue
                record[out] = value if isinstance(value, str) else float(value)
            price = record.get("price")
            prev = record.get("prev_close")
            if price is not None and prev:
                record["change_pct"] = round((price / prev - 1) * 100, 2)
        except Exception as exc:  # noqa: BLE001 - a dead ticker must not fail the list
            record["error"] = f"{type(exc).__name__}: {exc}"
        records.append(record)
    return _index_payload(
        stem, label, kind, records,
        source="Yahoo Finance", market="global", currency="USD", suffix="",
    )


# The nine lists "Load Indices" builds, in the order they are reported.
LOAD_INDICES_TASKS = [
    ("SNP 500", "S&P 500", _load_sp500),
    ("NIFTY 500", "NIFTY 500", _load_nifty500),
    ("NIFTY 200", "NIFTY 200", _load_nifty200),
    ("INDIA Indices", "INDIA Indices", _load_india_indices),
    ("INDIA ETF's", "INDIA ETF's", _load_india_etfs),
    ("Commodities", "Commodities",
     lambda: _load_yahoo_universe("Commodities", "Commodities", "commodity",
                                  YAHOO_COMMODITIES)),
    ("Cryptos", "Cryptos",
     lambda: _load_yahoo_universe("Cryptos", "Cryptos", "crypto",
                                  YAHOO_CRYPTOS)),
    ("Currency", "Currency",
     lambda: _load_yahoo_universe("Currency", "Currency", "currency",
                                  YAHOO_CURRENCIES)),
]


def _run_index_task(stem: str, label: str, loader) -> dict:
    """Run one loader and write its JSON. Never raises: returns a result dict."""
    try:
        payload = loader()
        if not payload.get("records"):
            raise ValueError("the source returned no records")
        path = _write_index_json(stem, payload)
        return {
            "key": stem,
            "label": label,
            "ok": True,
            "count": payload["count"],
            "file": path.name,
        }
    except Exception as exc:  # noqa: BLE001 - one bad list must not stop the rest
        return {
            "key": stem,
            "label": label,
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
        }


def Load_Indices(workers: int | None = None,
                 progress: Callable[[int, int], None] | None = None) -> dict:
    """Rebuild data/indices/ with every tradable universe.

    Steps, in order:
      1. delete every existing JSON in data/indices/
      2. load all nine lists in parallel, one JSON each
      3. verify each file parses and holds records; failures are written to
         data/logs/load_indices_errors.json and reported in the result

    Returns a summary dict the API hands straight to the UI:
    `{ok, loaded, failed, total, results: [...], errors_file}`.
    """
    INDICES_DIR.mkdir(parents=True, exist_ok=True)

    # ---- 1. clear the folder so a removed list cannot linger
    removed = 0
    for path in INDICES_DIR.glob("*.json"):
        try:
            path.unlink()
            removed += 1
        except OSError as exc:
            log.warning("could not delete %s: %s", path.name, exc)

    # ---- 2. load every list in parallel
    total = len(LOAD_INDICES_TASKS)
    worker_count = max(1, min(workers or total, total))
    results: list[dict] = []
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        futures = {
            executor.submit(_run_index_task, stem, label, loader): stem
            for stem, label, loader in LOAD_INDICES_TASKS
        }
        for done, future in enumerate(as_completed(futures), 1):
            results.append(future.result())
            if progress:
                progress(done, total)

    # ---- 3. verify what landed on disk
    order = {stem: i for i, (stem, _l, _f) in enumerate(LOAD_INDICES_TASKS)}
    results.sort(key=lambda r: order.get(r["key"], 99))
    for result in results:
        if not result["ok"]:
            continue
        path = INDICES_DIR / result["file"]
        try:
            payload = json.loads(path.read_text(encoding="utf-8-sig"))
            records = payload.get("records")
            if not isinstance(records, list) or not records:
                raise ValueError("file holds no records")
            result["count"] = len(records)
        except (OSError, ValueError) as exc:
            result["ok"] = False
            result["error"] = f"verification failed: {type(exc).__name__}: {exc}"

    loaded = [r for r in results if r["ok"]]
    failed = [r for r in results if not r["ok"]]

    errors_file = None
    if failed:
        errors_file = "load_indices_errors.json"
        try:
            LOGS_DIR.mkdir(parents=True, exist_ok=True)
            (LOGS_DIR / errors_file).write_text(
                json.dumps({
                    "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "removed": removed,
                    "failed": failed,
                }, indent=2),
                encoding="utf-8",
            )
        except OSError:
            errors_file = None

    if loaded:
        write_refresh_last_updated("load_indices")

    log.info("Load Indices: %d/%d lists written to data/indices/ (%d removed)",
             len(loaded), total, removed)
    for result in failed:
        log.error("  %s failed: %s", result["label"], result["error"])

    return {
        "ok": not failed,
        "loaded": len(loaded),
        "failed": len(failed),
        "total": total,
        "removed": removed,
        "results": results,
        "errors_file": errors_file,
    }


def get_details(market: str) -> dict[str, dict]:
    """display symbol -> {name, sector}, from the cached detail file."""
    p = market_config(market)["detail"]
    if not p.exists():
        return {}
    return {r["symbol"]: r for r in _read_index_records(p)}

def _load_universe(market: str) -> list[str] | None:
    """Read the cached ticker list for one market.

    Membership is never fetched here: `update-data` only reads data/indices/.
    A missing list is reported with the command that rebuilds it.
    """
    cfg = market_config(market)
    try:
        tickers = load_tickers(market)
    except Exception as e:  # noqa: BLE001 - report, skip this market, keep going
        log.error("[%s] index list unreadable (%s): %s: %s",
                  cfg["label"], cfg["detail"].name, type(e).__name__, e)
        return None
    if tickers is None:
        log.error("[%s] index list missing (%s) - run `pixi run load_indices` first",
                  cfg["label"], cfg["detail"].name)
        return None
    log.info("[%s] universe: %d tickers (cached)", cfg["label"], len(tickers))
    return tickers
# ======================================================================
# STEP 2 Incremental Load data from year 2000
#   Daily OHLCV per ticker symbol from Yahoo Finance, cached in SQLite.
#
#   data/logs/last_updated.json holds ONE timestamp PER MARKET. A normal run
#   reads the stamp of each market it is about to update, asks Yahoo only for
#   bars from that date onwards, and upserts them into the existing history
#   (deduped on date). `--force` is the only mode that re-downloads the full
#   2000-onward history and overwrites.
# ======================================================================
DEFAULT_START = "2000-01-01"  # full history from 2000 unless --start/--period given
OVERLAP_DAYS = 7              # re-fetch this many days before the market stamp
# Seconds a single Yahoo fundamentals request may take. `get_info()` has no
# timeout of its own, so without this one stalled response blocks a scan worker.
_FUNDAMENTALS_TIMEOUT = 15.0

LAST_UPDATED_FILE = LOGS_DIR / "last_updated.json"
_LAST_UPDATED_LOCK = threading.Lock()

# Independent stamps for the "refresh" actions in the Data Load menu. They are
# separate from `markets` (which tracks the price/indicator loads) so refreshing
# one list never makes another look refreshed.
REFRESH_KEYS = {
    "load_indices": "Load Indices",
}
# File each refresh action writes. Used to seed a stamp for data that was
# generated before the stamps existed, so the button never shows "never".
REFRESH_FILES = {
    "load_indices": INDICES_DIR,
}


def _read_last_updated_file() -> dict:
    """Parsed last_updated.json (empty dict when missing or unreadable).

    `utf-8-sig` tolerates a BOM, which editors and PowerShell add when the
    file is rewritten by hand.
    """
    try:
        raw = json.loads(LAST_UPDATED_FILE.read_text(encoding="utf-8-sig"))
    except (FileNotFoundError, ValueError, TypeError):
        return {}
    return raw if isinstance(raw, dict) else {}


def _update_last_updated_file(mutate) -> None:
    """Serialised, atomic read-modify-write of last_updated.json.

    The USA and India loads can run at the same time, so the write is
    serialised and the file is replaced atomically — otherwise one entry can
    be lost or a reader can see a half-written file.

    The parent folder is re-created on every write: `data/` is git-ignored and
    a fresh clone (or a user who deleted it) has no `data/logs/` yet, and the
    module-level mkdir only runs at import time.
    """
    with _LAST_UPDATED_LOCK:
        existing = _read_last_updated_file()
        existing.pop("last_updated", None)   # drop the old global stamp
        mutate(existing)
        LAST_UPDATED_FILE.parent.mkdir(parents=True, exist_ok=True)
        temp = LAST_UPDATED_FILE.with_suffix(".json.tmp")
        temp.write_text(json.dumps(existing, indent=2), encoding="utf-8")
        temp.replace(LAST_UPDATED_FILE)


def read_market_last_updated(market: str) -> str | None:
    """Timestamp of the last successful update for one daily market.

    There is no global stamp: each market owns its own entry, so a run for one
    market can never make another look fresh.
    """
    if not market:
        return None
    markets = _read_last_updated_file().get("markets")
    if isinstance(markets, dict) and isinstance(markets.get(market), str):
        return markets[market]
    return None


def write_last_updated(ts: str | None = None, market: str | None = None) -> str:
    """Stamp one daily market's last successful run."""
    if not market:
        raise ValueError("write_last_updated needs a market key")
    ts = ts or datetime.now(timezone.utc).isoformat(timespec="seconds")

    def mutate(existing: dict) -> None:
        markets = existing.get("markets")
        if not isinstance(markets, dict):
            markets = {}
        markets[market] = ts
        existing["markets"] = markets

    _update_last_updated_file(mutate)
    return ts


def read_refresh_last_updated(key: str) -> str | None:
    """Timestamp of the last successful run of one refresh action.

    Falls back to the mtime of the file the action writes, so data generated
    before these stamps existed still shows a date instead of "never". That
    fallback is then persisted, so `last_updated.json` stays the single source
    of truth for every refresh date.
    """
    if key not in REFRESH_KEYS:
        return None
    stamps = _read_last_updated_file().get("universe_refresh")
    if isinstance(stamps, dict) and isinstance(stamps.get(key), str):
        return stamps[key]
    source = REFRESH_FILES.get(key)
    if source is None or not source.exists():
        return None
    seeded = datetime.fromtimestamp(
        source.stat().st_mtime, timezone.utc
    ).isoformat(timespec="seconds")
    try:
        write_refresh_last_updated(key, seeded)
    except OSError:
        pass   # read-only data dir: still report the date
    return seeded


def write_refresh_last_updated(key: str, ts: str | None = None) -> str:
    """Stamp one refresh action (index list or F&O list) independently."""
    if key not in REFRESH_KEYS:
        raise ValueError(f"unknown refresh key '{key}'")
    ts = ts or datetime.now(timezone.utc).isoformat(timespec="seconds")

    def mutate(existing: dict) -> None:
        stamps = existing.get("universe_refresh")
        if not isinstance(stamps, dict):
            stamps = {}
        stamps[key] = ts
        existing["universe_refresh"] = stamps

    _update_last_updated_file(mutate)
    return ts


def _incremental_start(last_updated: str | None) -> str:
    """First date to ask Yahoo for on an incremental run.

    `last_updated` minus OVERLAP_DAYS, so weekend/holiday gaps, late Yahoo
    corrections and tickers that failed last time all get picked up again.
    Falls back to DEFAULT_START when there is no timestamp yet.
    """
    if not last_updated:
        return DEFAULT_START
    try:
        d = datetime.fromisoformat(last_updated)
    except ValueError:
        return DEFAULT_START
    return (d - timedelta(days=OVERLAP_DAYS)).strftime("%Y-%m-%d")


OHLC = ["Open", "High", "Low", "Close"]


def _drop_incomplete_bars(df: pd.DataFrame) -> pd.DataFrame:
    """Remove rows without a complete OHLC set.

    Yahoo returns a placeholder row for the session that is still trading:
    Volume is populated but Open/High/Low/Close are NaN. Keeping that row
    poisons everything downstream — the scan table's last close becomes NaN
    and the chart endpoint cannot JSON-encode the bar. Dropping it means the
    cache always ends on the last *completed* session.
    """
    cols = [c for c in OHLC if c in df.columns]
    if not cols:
        return df
    out = df.dropna(subset=cols)
    if "Volume" in out.columns:
        out = out.assign(Volume=out["Volume"].fillna(0))
    return out


def _merge_bars(bars_path: Path, symbol: str,
                new: pd.DataFrame) -> pd.DataFrame:
    """Merge `new` bars into the cached SQLite history, newest wins.

    The database is the source of truth, so the merge reads it back, dedupes on
    date and returns the combined frame. The caller writes the result.
    """
    old = storage.read_bars(bars_path, symbol)
    if old is None or old.empty:
        return _drop_incomplete_bars(new)
    old.index = pd.to_datetime(old.index).tz_localize(None).normalize()
    old.index.name = "date"
    combined = pd.concat([old, new])
    combined = combined[~combined.index.duplicated(keep="last")].sort_index()
    # A previously cached in-progress bar may still be sitting in `old`.
    return _drop_incomplete_bars(combined)


def last_completed_session(market: str) -> date:
    """Date of the most recent finished trading session for one market.

    The exchange is chosen from the index's own `market` field, so a newly
    selected Indian list closes at 15:30 IST and a US one at 16:00 ET.
    """
    source = market_config(market).get("source_market", market)
    is_us = source == "us"
    zone = ZoneInfo("America/New_York" if is_us else "Asia/Kolkata")
    close_hour, close_minute = (16, 0) if is_us else (15, 30)
    local = datetime.now(timezone.utc).astimezone(zone)
    close_today = local.replace(hour=close_hour, minute=close_minute,
                                second=0, microsecond=0)
    if local.weekday() < 5 and local >= close_today:
        session = close_today
    else:
        session = close_today - timedelta(days=1)
    while session.weekday() >= 5:
        session -= timedelta(days=1)
    return session.date()


def market_last_bar_date(market: str) -> date | None:
    """Newest daily bar date cached for one market (None = no data yet)."""
    return storage.latest_bar_date(market_config(market)["bars"])


def market_is_current(market: str) -> bool:
    """True when this market's cached bars already include the last session.

    Data-driven on purpose: a run stamp (or a fresh file mtime) can be newer
    than the bars themselves, which used to make a stale market look current
    and block its refresh until the next close.
    """
    last_bar = market_last_bar_date(market)
    return last_bar is not None and last_bar >= last_completed_session(market)


def _clean_fetch_error(e: Exception) -> str:
    """One-line human-readable error (yfinance 404s arrive as raw JSON)."""
    try:
        desc = (json.loads(str(e)).get("quoteSummary", {})
                .get("error", {}).get("description"))
    except (ValueError, AttributeError):
        desc = None
    return f"HTTP 404: {desc}" if desc else f"{type(e).__name__}: {e}"


# Yahoo Finance fundamentals, as (output column, info key, kind).
# `kind` drives formatting in the UI: "money" is a large currency amount,
# "ratio" a plain decimal, "pct" a 0-1 fraction rendered as a percentage,
# "int" a whole number, "text" a string.
#
# Every key here is present for both US and Indian tickers. `marketCap` and
# `sharesOutstanding` are the exception: Yahoo leaves them null in `.info` for
# NSE symbols, so they are read from `fast_info` instead (see
# `fetch_fundamentals`).
FUNDAMENTAL_SPECS = [
    ("Market Cap", "marketCap", "money"),
    ("Enterprise Value", "enterpriseValue", "money"),
    ("Trailing P/E", "trailingPE", "ratio"),
    ("Forward P/E", "forwardPE", "ratio"),
    ("PEG Ratio", "pegRatio", "ratio"),
    ("Price/Book", "priceToBook", "ratio"),
    ("Price/Sales", "priceToSalesTrailing12Months", "ratio"),
    ("EV/Revenue", "enterpriseToRevenue", "ratio"),
    ("EV/EBITDA", "enterpriseToEbitda", "ratio"),
    ("EPS (TTM)", "trailingEps", "ratio"),
    ("EPS (Forward)", "forwardEps", "ratio"),
    ("Dividend Rate", "dividendRate", "ratio"),
    ("Dividend Yield", "dividendYield", "pct"),
    ("Payout Ratio", "payoutRatio", "pct"),
    ("Beta", "beta", "ratio"),
    ("52W Change", "52WeekChange", "pct"),
    ("Revenue", "totalRevenue", "money"),
    ("Revenue Growth", "revenueGrowth", "pct"),
    ("Gross Profit", "grossProfits", "money"),
    ("Gross Margin", "grossMargins", "pct"),
    ("Operating Margin", "operatingMargins", "pct"),
    ("Profit Margin", "profitMargins", "pct"),
    ("EBITDA", "ebitda", "money"),
    ("EBITDA Margin", "ebitdaMargins", "pct"),
    ("Net Income", "netIncomeToCommon", "money"),
    ("EPS Growth", "earningsGrowth", "pct"),
    ("Return on Assets", "returnOnAssets", "pct"),
    ("Return on Equity", "returnOnEquity", "pct"),
    ("Total Cash", "totalCash", "money"),
    ("Total Debt", "totalDebt", "money"),
    ("Debt/Equity", "debtToEquity", "ratio"),
    ("Current Ratio", "currentRatio", "ratio"),
    ("Quick Ratio", "quickRatio", "ratio"),
    ("Free Cash Flow", "freeCashflow", "money"),
    ("Operating Cash Flow", "operatingCashflow", "money"),
    ("Book Value", "bookValue", "ratio"),
    ("Revenue/Share", "revenuePerShare", "ratio"),
    ("Cash/Share", "totalCashPerShare", "ratio"),
    ("Shares Outstanding", "sharesOutstanding", "int"),
    ("Float Shares", "floatShares", "int"),
    ("Insiders Held", "heldPercentInsiders", "pct"),
    ("Institutions Held", "heldPercentInstitutions", "pct"),
    ("Short Ratio", "shortRatio", "ratio"),
    ("Short % of Float", "shortPercentOfFloat", "pct"),
    ("Avg Volume", "averageVolume", "int"),
    ("Avg Volume (10D)", "averageDailyVolume10Day", "int"),
    ("50D Average", "fiftyDayAverage", "ratio"),
    ("200D Average", "twoHundredDayAverage", "ratio"),
    ("Analyst Rating", "recommendationKey", "text"),
    ("Analyst Score", "recommendationMean", "ratio"),
    ("Analyst Count", "numberOfAnalystOpinions", "int"),
    ("Target Mean", "targetMeanPrice", "ratio"),
    ("Target High", "targetHighPrice", "ratio"),
    ("Target Low", "targetLowPrice", "ratio"),
    ("Employees", "fullTimeEmployees", "int"),
    ("Country", "country", "text"),
    ("Website", "website", "text"),
]


def _with_timeout(request, seconds: float):
    """Wrap a session's `request` so every call carries a timeout."""
    def wrapped(*args, **kwargs):
        kwargs.setdefault("timeout", seconds)
        return request(*args, **kwargs)
    return wrapped


def _yahoo_session():
    """A requests session with a hard timeout, for the fundamentals call.

    `Ticker.get_info()` has no timeout of its own, so a single stalled Yahoo
    response can block a scan worker indefinitely. Passing a session with a
    timeout bounds every request it makes.
    """
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (trading-scraper; research use)",
    })
    return session


def fetch_fundamentals(yahoo_symbol: str) -> dict:
    """Yahoo Finance company fundamentals for one ticker.

    Returns a dict keyed by the output column names in `FUNDAMENTAL_SPECS`.
    Missing values are omitted rather than written as None, so the table
    stays sparse and the UI shows a dash.

    `marketCap` and `sharesOutstanding` come from `fast_info` when `.info`
    leaves them null, which is what Yahoo does for NSE symbols.
    """
    session = _yahoo_session()
    session.request = _with_timeout(session.request, _FUNDAMENTALS_TIMEOUT)
    ticker = yf.Ticker(yahoo_symbol, session=session)
    info = ticker.get_info() or {}
    values: dict = {}
    for column, key, _kind in FUNDAMENTAL_SPECS:
        value = info.get(key)
        if value is None or (isinstance(value, float) and value != value):
            continue
        values[column] = value

    # NSE symbols report no marketCap/sharesOutstanding in `.info`.
    if "Market Cap" not in values or "Shares Outstanding" not in values:
        try:
            fast = ticker.fast_info
            if "Market Cap" not in values:
                cap = fast["market_cap"]
                if cap is not None and cap == cap:
                    values["Market Cap"] = float(cap)
            if "Shares Outstanding" not in values:
                shares = fast["shares"]
                if shares is not None and shares == shares:
                    values["Shares Outstanding"] = int(shares)
        except (KeyError, TypeError, ValueError):
            pass
    return values


def fetch_one(yahoo_symbol: str, bars_path: Path, symbol: str,
              start: str | None = None, period: str | None = None,
              interval: str = "1d", merge: bool = True) -> tuple[str, str]:
    """Download one ticker into the market's SQLite bar cache.

    `start` / `period` / `interval` are passed straight to Yahoo. When `start`
    is given it wins over `period` (yfinance ignores period in that case).
    With neither, the full history from DEFAULT_START (2000-01-01) is fetched.

    `merge=True` upserts the downloaded bars into the existing history (deduped
    on date, newest wins) instead of replacing it — that is what makes an
    incremental run cheap. `merge=False` (used by --force) replaces the ticker's
    rows outright.
    """
    try:
        t = yf.Ticker(yahoo_symbol)
        kwargs = {"interval": interval, "auto_adjust": True}
        if start:
            kwargs["start"] = start
        elif period:
            kwargs["period"] = period
        else:
            kwargs["start"] = DEFAULT_START
        df = t.history(**kwargs)
        if df is None or df.empty:
            # Nothing new since the last run: keep the cache as it is.
            if merge and storage.bar_count(bars_path, symbol):
                return yahoo_symbol, "ok"
            return yahoo_symbol, "no data returned (delisted or unknown symbol)"
        df = df[["Open", "High", "Low", "Close", "Volume"]].copy()
        df.index = pd.to_datetime(df.index).tz_localize(None).normalize()
        df.index.name = "date"
        # Drop the in-progress session's NaN placeholder row before it is
        # cached (see _drop_incomplete_bars).
        df = _drop_incomplete_bars(df)
        if df.empty:
            if merge and storage.bar_count(bars_path, symbol):
                return yahoo_symbol, "ok"
            return yahoo_symbol, "no complete bars returned"
        if merge:
            df = _merge_bars(bars_path, symbol, df)
        storage.write_bars(bars_path, symbol, df, replace=not merge)
        return yahoo_symbol, "ok"
    except Exception as e:  # noqa: BLE001 - log and move on, one bad ticker != whole run dies
        return yahoo_symbol, _clean_fetch_error(e)


def update_prices(market: str, symbols: list[str], force: bool = False,
                  workers: int = 16, start: str | None = None,
                  period: str | None = None, interval: str = "1d",
                  since: str | None = None,
                  progress: Callable[[int, int], None] | None = None):
    """Step 2 for one market.

    force=True  -> re-download the full window and REPLACE every symbol.
    force=False -> fetch only bars from `since` onwards and MERGE them into
                   the existing history. A ticker with no cached bars yet
                   still gets a full download from DEFAULT_START.
    """
    cfg = market_config(market)
    suffix = cfg["suffix"]

    # (symbol, start, period, merge)
    jobs: list[tuple[str, str | None, str | None, bool]] = []
    for s in symbols:
        has_bars = storage.bar_count(cfg["bars"], s) > 0
        if force or not has_bars:
            jobs.append((s, start, period, False))       # full window, replace
        elif start:
            jobs.append((s, start, None, True))          # explicit window, merge
        elif period:
            jobs.append((s, None, period, True))         # explicit period, merge
        else:
            jobs.append((s, since, None, True))          # incremental, merge

    # When the market's cached bars already include the last completed session
    # there is nothing new to fetch — but only for tickers that HAVE bars. A
    # ticker with no cached bars at all (a new index member, or one whose
    # earlier download failed) must still get its full history, otherwise it
    # would stay missing forever.
    if not force and market_is_current(market):
        pending = [j for j in jobs if not j[3]]
        if not pending:
            log.info("[%s] data is current (last bar %s) — skipping downloads. "
                     "Use --force to reload anyway.",
                     cfg["label"], market_last_bar_date(market))
            if progress:
                progress(len(symbols), len(symbols))
            return {}
        log.info("[%s] data is current (last bar %s) — fetching the %d ticker(s) "
                 "with no cached bars.",
                 cfg["label"], market_last_bar_date(market), len(pending))
        jobs = pending

    n_full = sum(1 for j in jobs if not j[3])
    # What the incremental jobs actually ask Yahoo for.
    inc_window = start or (f"period={period}" if period else f"start={since}")
    log.info("[%s] %d tickers: %d full, %d incremental (%s)",
             cfg["label"], len(jobs), n_full, len(jobs) - n_full, inc_window)
    if not jobs:
        if progress:
            progress(len(symbols), len(symbols))
        return {}

    results: dict[str, str] = {}
    done = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(fetch_one, s + suffix, cfg["bars"], s,
                          st, per, interval, mg): s
                for s, st, per, mg in jobs}
        for fut in as_completed(futs):
            sym = futs[fut]
            _yahoo, status = fut.result()
            done += 1
            if status != "ok":
                results[sym] = status
            if progress:
                progress(done, len(symbols))
            if done % 25 == 0 or done == len(jobs):
                log.info("  %d/%d done", done, len(jobs))
    if results:
        bad = ERROR_DIR / f"fetch_errors_{market}.json"
        bad.parent.mkdir(parents=True, exist_ok=True)
        bad.write_text(json.dumps(results, indent=2))
        log.warning("[%s] Step 2: %d ticker(s) failed price download — see %s",
                    cfg["label"], len(results), bad)
    return results
# ======================================================================
# STEP 3 : Adding indicators to each symbol
#   Reads the cached daily bars, computes the indicators per ticker,
#   and writes the flat scan table the UI displays.
# ======================================================================
def sma(s: pd.Series, n: int) -> float:
    if len(s) < n:
        return np.nan
    return float(s.tail(n).mean())


def rsi(prices: pd.Series, n: int = 14) -> float:
    if len(prices) < n + 1:
        return np.nan
    d = prices.diff().dropna()
    gain, loss = d.clip(lower=0), -d.clip(upper=0)
    # Wilder smoothing (standard RSI)
    ag = gain.ewm(alpha=1 / n, adjust=False).mean().iloc[-1]
    al = loss.ewm(alpha=1 / n, adjust=False).mean().iloc[-1]
    if al == 0:
        return 100.0
    return float(100 - 100 / (1 + ag / al))


def stoch_rsi(prices: pd.Series, n: int = 14) -> float:
    """Stochastic RSI (0-100), matching the intraday table's S-RSI column.

    RSI(14) is taken over the whole series, then the latest value is normalised
    against the RSI's own 14-bar high/low range.
    """
    if len(prices) < n * 2 + 1:
        return np.nan
    d = prices.diff()
    gain = d.clip(lower=0).ewm(alpha=1 / n, min_periods=n, adjust=False).mean()
    loss = (-d.clip(upper=0)).ewm(alpha=1 / n, min_periods=n, adjust=False).mean()
    rsi_series = 100 - 100 / (1 + gain / loss.replace(0, np.nan))
    low = rsi_series.rolling(n, min_periods=n).min()
    high = rsi_series.rolling(n, min_periods=n).max()
    span = (high - low).replace(0, np.nan)
    value = 100 * (rsi_series - low) / span
    return float(value.iloc[-1])


def macd(prices: pd.Series, fast: int = 12, slow: int = 26, sig: int = 9):
    """Return (macd_line, signal_line, histogram)."""
    if len(prices) < slow + sig:
        return np.nan, np.nan, np.nan
    ema_f = prices.ewm(span=fast, adjust=False).mean()
    ema_s = prices.ewm(span=slow, adjust=False).mean()
    line = ema_f - ema_s
    signal = line.ewm(span=sig, adjust=False).mean()
    return float(line.iloc[-1]), float(signal.iloc[-1]), float((line - signal).iloc[-1])


def atr(high: pd.Series, low: pd.Series, close: pd.Series, n: int = 14) -> float:
    if len(close) < n + 1:
        return np.nan
    pc = close.shift(1)
    tr = pd.concat([(high - low), (high - pc).abs(), (low - pc).abs()], axis=1).max(axis=1)
    return float(tr.ewm(alpha=1 / n, adjust=False).mean().iloc[-1])


def adx(high: pd.Series, low: pd.Series, close: pd.Series,
        n: int = 14) -> float:
    """Wilder's Average Directional Index (0..100) — trend strength, no direction.

    Standard construction: directional movement and true range are smoothed
    with Wilder's alpha (1/n), DI+/DI- give DX, and ADX is the Wilder average
    of DX. Needs ~2n bars before the first value exists.
    """
    if len(close) < 2 * n + 1:
        return np.nan

    up = high.diff()
    down = -low.diff()
    plus_dm = np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = np.where((down > up) & (down > 0), down, 0.0)

    pc = close.shift(1)
    tr = pd.concat([(high - low), (high - pc).abs(), (low - pc).abs()], axis=1).max(axis=1)

    a = 1 / n
    # Wilder smoothing of TR and DM is an EMA with alpha = 1/n.
    tr_s = tr.ewm(alpha=a, adjust=False).mean()
    plus_s = pd.Series(plus_dm, index=high.index).ewm(alpha=a, adjust=False).mean()
    minus_s = pd.Series(minus_dm, index=high.index).ewm(alpha=a, adjust=False).mean()

    di_plus = 100 * plus_s / tr_s
    di_minus = 100 * minus_s / tr_s
    denom = (di_plus + di_minus).replace(0, np.nan)
    dx = 100 * (di_plus - di_minus).abs() / denom

    adx_s = dx.ewm(alpha=a, adjust=False).mean()
    val = adx_s.iloc[-1]
    return float(val) if val == val else np.nan


def rvol(volume: pd.Series, n: int = 20) -> float:
    """Relative volume: today's volume divided by its ``n``-bar simple average.

    1.0 means volume is exactly in line with the recent average, 2.0 means
    twice the average. The average window includes the current bar, matching
    how the chart's ``sma(volume, 20)`` reads.
    """
    if len(volume) < n:
        return np.nan
    avg = float(volume.tail(n).mean())
    if avg <= 0:
        return np.nan
    return float(volume.iloc[-1]) / avg


def obv_last(close: pd.Series, volume: pd.Series, n: int = 14) -> float:
    """OBV slope over the last n bars (normalized per bar) — weak proxy for flow."""
    if len(close) < n + 1:
        return np.nan
    direction = np.sign(close.diff().fillna(0))
    obv = (direction * volume).cumsum()
    return float(obv.tail(n).diff().mean())


def discount_zone(df: pd.DataFrame) -> float | None:
    """-100..+100: how far the last close sits from the Smart Money discount zone.

    Pulled from ``src.indicators.smart_money`` so the scanner and the chart
    indicator can never disagree about where the zone is.
    """
    try:
        return smart_money.discount_zone(df)
    except Exception as exc:  # an indicator bug must not fail the ticker
        log.debug("discount zone failed: %s", exc)
        return None


def premium_zone(df: pd.DataFrame) -> float | None:
    """-100..+100: how far the last close sits from the Smart Money premium zone.

    Mirror of :func:`discount_zone`: 0 inside the premium zone (the sell area),
    -100 at the swing low, clamped to +100 above the swing high.
    """
    try:
        return smart_money.premium_zone(df)
    except Exception as exc:  # an indicator bug must not fail the ticker
        log.debug("premium zone failed: %s", exc)
        return None

def zone_scores(df: pd.DataFrame) -> tuple[float | None, float | None]:
    """Both Smart Money zone scores from a single band pass.

    ``discount_zone`` and ``premium_zone`` each run the full band computation,
    which dominates Step 3. The scan needs both for the same frame, so this
    computes the bands once instead of twice.
    """
    try:
        return smart_money.zone_scores(df)
    except Exception as exc:  # an indicator bug must not fail the ticker
        log.debug("zone scores failed: %s", exc)
        return None, None


def process_ticker(symbol: str, detail: dict, bars_path: Path,
                   yahoo_symbol: str | None = None) -> dict | None:
    df = storage.read_bars(bars_path, symbol)
    if df is None or df.empty:
        return {"symbol": symbol, "error": "no data (fetch failed?)"}
    # Older caches may still hold the in-progress session's NaN row; ignore it
    # so the indicators are computed on completed bars only.
    df = _drop_incomplete_bars(df)
    if len(df) < 60:
        return {"symbol": symbol, "error": f"only {len(df)} bars"}

    close, high, low, vol = df["Close"], df["High"], df["Low"], df["Volume"]
    last = float(close.iloc[-1])
    prev = float(close.iloc[-2])
    d1 = (last / prev - 1) * 100
    d5 = (last / float(close.iloc[-6]) - 1) * 100 if len(close) >= 6 else np.nan
    d21 = (last / float(close.iloc[-22]) - 1) * 100 if len(close) >= 22 else np.nan
    ytd = (last / float(df.iloc[0]["Close"]) - 1) * 100

    ma20, ma50, ma200 = sma(close, 20), sma(close, 50), sma(close, 200)
    r = rsi(close)
    macd_line, macd_sig, macd_hist = macd(close)
    a = atr(high, low, close)
    ob = obv_last(close, vol)
    dz, pz = zone_scores(df)
    adx14 = adx(high, low, close)
    rv = rvol(vol)
    sr = stoch_rsi(close)

    # 52-week range
    year = df.tail(252)
    hi52, lo52 = float(year["High"].max()), float(year["Low"].min())
    off_52w_high = (last / hi52 - 1) * 100

    support, resistance = float(low.tail(21).min()), float(high.tail(21).max())

    # Yahoo fundamentals (market cap, valuation, margins, analyst targets, …).
    # A failure here must not drop the ticker: the technical columns are the
    # point of the table, so the fundamentals are simply left blank.
    fundamentals: dict = {}
    try:
        fundamentals = fetch_fundamentals(yahoo_symbol or symbol)
    except Exception as exc:  # noqa: BLE001 - network/parse issues are expected
        log.debug("fundamentals failed for %s: %s", symbol, exc)

    return {
        "symbol": symbol,
        "name": detail.get("name", ""),
        "sector": detail.get("sector", ""),
        "price": round(last, 2),
        "1D %": round(d1, 2),
        "Discount Zone": (round(dz, 1) if dz is not None and dz == dz else None),
        "Premium Zone": (round(pz, 1) if pz is not None and pz == pz else None),
        "ADX": (round(adx14, 1) if adx14 == adx14 else None),
        "RVOL": (round(rv, 2) if rv == rv else None),
        "MACD": (round(macd_line, 4) if macd_line == macd_line else None),
        "S-RSI": (round(sr, 2) if sr == sr else None),
        "5D %": round(d5, 2),
        "21D %": round(d21, 2),
        "YTD %": round(ytd, 2),
        "RSI(14)": round(r, 1),
        "MACD hist": round(macd_hist, 4),
        "ATR(14)": round(a, 4),
        "OBV slope": round(ob, 2),
        "SMA20": round(ma20, 2) if ma20 == ma20 else None,
        "SMA50": round(ma50, 2) if ma50 == ma50 else None,
        "SMA200": round(ma200, 2) if ma200 == ma200 else None,
        "52W high": round(hi52, 2),
        "52W low": round(lo52, 2),
        "% off 52W high": round(off_52w_high, 1),
        "21D support": round(support, 2),
        "21D resistance": round(resistance, 2),
        "bars": len(df),
        "last bar": str(df.index[-1].date()) if hasattr(df.index[-1], "date") else str(df.index[-1]),
        **fundamentals,
    }

def _fail_reason(symbol: str, row: dict | None, fetch_errors: dict[str, str]) -> str:
    """Label a ticker's failure with the pipeline step where the root cause is."""
    if symbol in fetch_errors:
        return f"Step 2 - Price not found - {symbol}: {fetch_errors[symbol]}"
    err = (row or {}).get("error", "skipped")
    if err.startswith("only ") and "bars" in err:
        return f"Step 3 - Not many bars - {symbol}: {err} (need at least 60)"
    if err == "no data (fetch failed?)":
        return (f"Step 2 - Price not found - {symbol}: "
                f"no price file (earlier download failed)")
    return f"Step 3 - Process failed - {symbol}: {err}"

def build_scan_table(market: str, tickers: list[str],
                     fetch_errors: dict[str, str],
                     progress: Callable[[int, int], None] | None = None,
                     scan_workers: int | None = None) -> None:
    """Step 3: process tickers in parallel and write the scan table."""
    cfg = market_config(market)
    details = get_details(market)
    rows_by_symbol = {}
    logical_cpus = os.cpu_count() or 1
    requested_workers = logical_cpus if scan_workers is None else scan_workers
    if requested_workers < 1:
        raise ValueError("scan_workers must be at least 1")
    workers = min(requested_workers, logical_cpus, len(tickers))
    log.info("[%s] processing scan table with %d worker(s) (%d logical CPUs)",
             cfg["label"], workers, logical_cpus)
    if workers:
        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(
                    process_ticker, sym, details.get(sym, {}), cfg["bars"],
                    yahoo_symbol_for(market, sym),
                ): sym
                for sym in tickers
            }
            for done, future in enumerate(as_completed(futures), 1):
                rows_by_symbol[futures[future]] = future.result()
                if progress:
                    progress(done, len(tickers))

    rows, failed = [], []
    for sym in tickers:
        row = rows_by_symbol.get(sym)
        if row is None or "error" in row:
            failed.append((sym, _fail_reason(sym, row, fetch_errors)))
        else:
            rows.append(row)
    table = pd.DataFrame(rows)
    storage.write_scan_table(cfg["table"], table)
    log.info("[%s] wrote %s: %d rows (%d failed/skipped)",
             cfg["label"], cfg["table"].name, len(table), len(failed))
    if failed:
        for _s, why in failed[:15]:
            log.warning("  %s", why)
# ======================================================================
# Orchestration
#   main()             -> Step 2 + Step 3 (update-data)
#   load_indices_main()-> rebuild data/indices/ (load_indices)
# ======================================================================

def _resolve_markets(usa: bool, india: bool, market: str | None) -> list[str]:
    """Explicit --usa/--india win, then --market, else every loadable market."""
    if usa or india:
        return [m for m, on in (("us", usa), ("india", india)) if on]
    if market and market != "all":
        return [market]
    return market_keys()


def _add_market_args(ap: argparse.ArgumentParser) -> None:
    ap.add_argument("--usa", action="store_true", help="USA market only")
    ap.add_argument("--india", action="store_true", help="India market only")
    # Any indices key ("NIFTY 200", "Commodities", ...) is accepted, plus the
    # two original market keys and "all".
    ap.add_argument("--market", choices=market_keys() + ["all"], default=None,
                    help=argparse.SUPPRESS)


def main():
    ap = argparse.ArgumentParser(
        description="Trading data pipeline (prices -> indicators). "
                    "Index membership comes from data/indices/; run "
                    "`pixi run load_indices` to rebuild it.",
        epilog="Examples:\n"
               "  pixi run update-data --usa\n"
               "  pixi run update-data --india --start 2023-01-01 --period 1d\n"
               "  pixi run update-data --usa --force --interval 1d\n"
               "\n"
               "Default is incremental: bars since each market's stamp in\n"
               "data/logs/last_updated.json are appended to the existing\n"
               "SQLite history. --force is the only mode that re-downloads the\n"
               "full 2000-onward history.\n",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--force", action="store_true",
                    help="full reload: re-download from 2000 and OVERWRITE "
                         "every symbol (default is incremental upsert)")
    ap.add_argument(
        "--scan-workers", type=int, default=None,
        help="processes for scan-table ticker work (default: logical CPU count)",
    )
    ap.add_argument(
        "--download-workers", type=int, default=None,
        help="threads for Yahoo price downloads (default: logical CPU count)",
    )
    _add_market_args(ap)
    # Yahoo download window, passed straight through to yfinance.
    ap.add_argument("--start", default=None,
                    help=f"history start date (default: {DEFAULT_START}); "
                         "overrides --period")
    ap.add_argument("--period", default=None,
                    help="Yahoo period, e.g. 1d, 5d, 1mo, 6mo, 1y, 5y, max "
                         f"(default: full history from {DEFAULT_START})")
    ap.add_argument("--interval", default="1d",
                    help="Yahoo bar interval, e.g. 1d, 1wk, 1mo (default: 1d)")
    args = ap.parse_args()
    if args.scan_workers is not None and args.scan_workers < 1:
        ap.error("--scan-workers must be at least 1")
    if args.download_workers is not None and args.download_workers < 1:
        ap.error("--download-workers must be at least 1")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                        datefmt="%H:%M:%S")

    markets = _resolve_markets(args.usa, args.india, args.market)

    # ---- one incremental window per market ---------------------------------
    # Each market resumes from its own stamp, so a USA run never inherits the
    # India window (or the other way round).
    since_by_market: dict[str, str | None] = {}
    if args.force:
        log.info("Mode: FULL reload (--force) — every ticker re-downloaded")
    else:
        for m in markets:
            stamp = read_market_last_updated(m)
            since_by_market[m] = _incremental_start(stamp)
            log.info("[%s] incremental — last updated %s, fetching from %s",
                     market_config(m)["label"], stamp or "never", since_by_market[m])

    # Describe the Yahoo window once so the log shows what was requested.
    if args.force:
        window = (f"start={args.start}" if args.start
                  else f"period={args.period}" if args.period
                  else f"start={DEFAULT_START}")
    else:
        window = f"start={args.start or 'per-market stamp'} (incremental)"
    log.info("Yahoo window: %s, interval=%s", window, args.interval)

    # ---------------- index membership: read data/indices/ --------------------
    # update-data never rebuilds a list; it only reads the cached JSONs.
    log.info("")
    log.info("Index membership : reading data/indices/ %s", "-" * 10)
    tickers: dict[str, list[str]] = {}
    for m in markets:
        got = _load_universe(m)
        if got is not None:
            tickers[m] = got
    if not tickers:
        log.error("No cached index list for any market - aborting. "
                  "Run `pixi run load_indices` first.")
        return

    # ---------------- STEP 2 Incremental Load data from year 2000 -------------
    log.info("")
    log.info("Step 2 Incremental Load data from year 2000 %s", "-" * 30)

    # update_prices() skips a market whose cached bars already include the
    # last completed session, so a quick re-run costs nothing.
    progress_total = max(1, 2 * sum(len(items) for items in tickers.values()))
    progress_state = {"percent": -1}

    def report_progress(completed: int) -> None:
        percent = min(99, int(completed * 100 / progress_total))
        if percent > progress_state["percent"]:
            progress_state["percent"] = percent
            log.info("PROGRESS:%d/%d", completed, progress_total)

    log.info("PROGRESS:0/%d", progress_total)
    fetch_errors: dict[str, dict[str, str]] = {}
    progress_done = 0
    for m in tickers:
        base = progress_done
        fetch_errors[m] = update_prices(
            m, tickers[m], force=args.force,
            start=args.start, period=args.period, interval=args.interval,
            since=since_by_market.get(m),
            workers=(args.download_workers or args.scan_workers or (os.cpu_count() or 1)),
            progress=lambda done, _total, offset=base: report_progress(offset + done),
        )
        progress_done += len(tickers[m])

    # ---------------- STEP 3: indicators + scan table -------------------------
    log.info("")
    log.info("Step 3 : Adding indicators to each symbol %s", "-" * 30)
    for m in tickers:
        base = progress_done
        build_scan_table(
            m, tickers[m], fetch_errors[m],
            progress=lambda done, _total, offset=base: report_progress(offset + done),
            scan_workers=args.scan_workers,
        )
        progress_done += len(tickers[m])

    # Stamp each market so its next incremental load knows where to resume.
    log.info("")
    for m in tickers:
        write_last_updated(market=m)
        log.info("[%s] last updated: %s", market_config(m)["label"],
                 read_market_last_updated(m))
    log.info("PROGRESS:%d/%d", progress_total, progress_total)


def load_indices_main():
    """CLI entry point: rebuild data/indices/ with every tradable universe."""
    ap = argparse.ArgumentParser(
        description="Load Indices - rebuild data/indices/ with every tradable "
                    "universe (S&P 500, NIFTY 500, NIFTY 200, "
                    "INDIA Indices, INDIA ETF's, Commodities, Cryptos, Currency).",
        epilog="Examples:\n"
               "  pixi run load_indices\n"
               "  pixi run load_indices --workers 4\n",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--workers", type=int, default=None,
                    help="parallel loaders (default: one per list)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                        datefmt="%H:%M:%S")

    log.info("")
    log.info("Load Indices : rebuilding data/indices/ %s", "-" * 30)
    result = Load_Indices(workers=args.workers)
    log.info("")
    for entry in result["results"]:
        if entry["ok"]:
            log.info("  OK   %-16s %d records", entry["label"], entry["count"])
        else:
            log.error("  FAIL %-16s %s", entry["label"], entry["error"])
    log.info("")
    log.info("Done - %d/%d list(s) written to data/indices/",
             result["loaded"], result["total"])
    if result["errors_file"]:
        log.error("Failures recorded in data/logs/%s", result["errors_file"])
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    # `--load-indices` rebuilds data/indices/; everything else runs the
    # update pipeline.
    if "--load-indices" in sys.argv:
        sys.argv.remove("--load-indices")
        sys.exit(load_indices_main())
    else:
        main()
