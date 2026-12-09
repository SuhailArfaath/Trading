"""SQLite storage for every cached dataset.

Everything the pipeline writes lives in `data/db/` as SQLite, so there is one
storage engine and one place to look:

  data/db/S&P_500_Chart_Data.sqlite3     daily OHLCV for the S&P 500 universe
  data/db/NIFTY_500_Chart_Data.sqlite3     daily OHLCV for the NIFTY 500 universe
  data/db/S&P_500_Table_Data.sqlite3       the flattened scan table the UI displays (USA)
  data/db/NIFTY_500_Table_Data.sqlite3       the same for India
  data/db/<universe>.sqlite3    one intraday cache per universe

The daily bars table is keyed `(symbol, date)` so an incremental run is a plain
upsert and a full reload is a delete-then-insert. Dates are stored as ISO
`YYYY-MM-DD` text, which sorts correctly and needs no conversion to read back.

This module is deliberately dependency-free (stdlib + pandas only) so both
`get_data.py` and `api.py` can import it without a cycle.
"""
from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pandas as pd

# Columns every daily bar frame carries, in the order the table declares them.
BAR_COLUMNS = ["Open", "High", "Low", "Close", "Volume"]


def connect(path: Path) -> sqlite3.Connection:
    """Open one database, creating its folder and enabling WAL."""
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=30)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    return connection


# ---------------------------------------------------------------- daily bars
def ensure_bars_schema(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_bars (
            symbol TEXT NOT NULL,
            date   TEXT NOT NULL,
            open   REAL,
            high   REAL,
            low    REAL,
            close  REAL,
            volume REAL,
            PRIMARY KEY (symbol, date)
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_bars_symbol "
        "ON daily_bars(symbol)"
    )


def _frame_to_rows(symbol: str, frame: pd.DataFrame) -> list[tuple]:
    """One DataFrame of OHLCV -> rows ready for executemany."""
    if frame is None or frame.empty:
        return []
    index = pd.to_datetime(frame.index)
    if getattr(index, "tz", None) is not None:
        index = index.tz_localize(None)
    dates = index.normalize().strftime("%Y-%m-%d")
    rows = []
    for day, (_, row) in zip(dates, frame.iterrows()):
        rows.append((
            symbol.upper(),
            day,
            _num(row.get("Open")),
            _num(row.get("High")),
            _num(row.get("Low")),
            _num(row.get("Close")),
            _num(row.get("Volume")),
        ))
    return rows


def _num(value):
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def write_bars(path: Path, symbol: str, frame: pd.DataFrame,
               replace: bool = False) -> int:
    """Upsert one ticker's daily bars. Returns the number of rows written.

    `replace=True` deletes the ticker's existing rows first, which is what a
    full reload (`--force`) needs so a delisted range cannot linger.
    """
    rows = _frame_to_rows(symbol, frame)
    if not rows:
        return 0
    connection = connect(path)
    try:
        ensure_bars_schema(connection)
        if replace:
            connection.execute(
                "DELETE FROM daily_bars WHERE symbol = ?", (symbol.upper(),))
        connection.executemany(
            """
            INSERT INTO daily_bars (symbol, date, open, high, low, close, volume)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, date) DO UPDATE SET
                open = excluded.open, high = excluded.high,
                low = excluded.low, close = excluded.close,
                volume = excluded.volume
            """,
            rows,
        )
        connection.commit()
    finally:
        connection.close()
    return len(rows)


def read_bars(path: Path, symbol: str,
              limit: int | None = None) -> pd.DataFrame | None:
    """One ticker's daily bars as a DatetimeIndex frame (None when absent).

    `limit` keeps only the newest N rows, which is what the indicator code
    needs — it never looks further back than a couple of hundred sessions.
    """
    if not path.exists():
        return None
    connection = connect(path)
    try:
        ensure_bars_schema(connection)
        if limit:
            query = (
                "SELECT date, open, high, low, close, volume FROM ("
                "  SELECT date, open, high, low, close, volume FROM daily_bars"
                "  WHERE symbol = ? ORDER BY date DESC LIMIT ?"
                ") ORDER BY date"
            )
            frame = pd.read_sql_query(
                query, connection, params=(symbol.upper(), int(limit)))
        else:
            frame = pd.read_sql_query(
                "SELECT date, open, high, low, close, volume FROM daily_bars "
                "WHERE symbol = ? ORDER BY date",
                connection, params=(symbol.upper(),))
    finally:
        connection.close()
    if frame.empty:
        return None
    frame.index = pd.to_datetime(frame.pop("date"))
    frame.index.name = "date"
    frame.columns = BAR_COLUMNS
    return frame


def read_bars_column(path: Path, symbol: str, column: str,
                     session: date | None = None) -> pd.Series | None:
    """One column of a ticker's bars, optionally only one session's row.

    Used by the intraday code to look up an official close or volume without
    materialising the whole history.
    """
    if not path.exists():
        return None
    if column not in BAR_COLUMNS:
        raise ValueError(f"unknown bar column '{column}'")
    connection = connect(path)
    try:
        ensure_bars_schema(connection)
        if session is None:
            frame = pd.read_sql_query(
                f"SELECT date, {column.lower()} AS value FROM daily_bars "
                "WHERE symbol = ? ORDER BY date",
                connection, params=(symbol.upper(),))
        else:
            frame = pd.read_sql_query(
                f"SELECT date, {column.lower()} AS value FROM daily_bars "
                "WHERE symbol = ? AND date = ?",
                connection, params=(symbol.upper(), session.isoformat()))
    finally:
        connection.close()
    if frame.empty:
        return None
    frame.index = pd.to_datetime(frame.pop("date"))
    return frame["value"]


def latest_bar_date(path: Path) -> date | None:
    """Newest cached session across every symbol (None = no data yet)."""
    if not path.exists():
        return None
    connection = connect(path)
    try:
        ensure_bars_schema(connection)
        row = connection.execute("SELECT MAX(date) FROM daily_bars").fetchone()
    finally:
        connection.close()
    if not row or not row[0]:
        return None
    try:
        return date.fromisoformat(str(row[0]))
    except ValueError:
        return None


def bar_count(path: Path, symbol: str) -> int:
    """How many daily bars one ticker has cached."""
    if not path.exists():
        return 0
    connection = connect(path)
    try:
        ensure_bars_schema(connection)
        row = connection.execute(
            "SELECT COUNT(*) FROM daily_bars WHERE symbol = ?",
            (symbol.upper(),)).fetchone()
    finally:
        connection.close()
    return int(row[0]) if row else 0


# ---------------------------------------------------------------- scan table
def write_scan_table(path: Path, frame: pd.DataFrame) -> None:
    """Replace the whole scan table with `frame` (one row per ticker)."""
    connection = connect(path)
    try:
        frame.to_sql("scan_table", connection, if_exists="replace", index=False)
        connection.commit()
    finally:
        connection.close()


def read_scan_table(path: Path) -> pd.DataFrame | None:
    """The scan table as a DataFrame (None when it has never been built)."""
    if not path.exists():
        return None
    connection = connect(path)
    try:
        frame = pd.read_sql_query("SELECT * FROM scan_table", connection)
    except (sqlite3.Error, pd.errors.DatabaseError):
        return None
    finally:
        connection.close()
    return None if frame.empty else frame


def scan_table_exists(path: Path) -> bool:
    """True when the scan table has been built and holds at least one row."""
    if not path.exists():
        return False
    connection = connect(path)
    try:
        row = connection.execute(
            "SELECT 1 FROM scan_table LIMIT 1").fetchone()
    except sqlite3.Error:
        return False
    finally:
        connection.close()
    return row is not None
