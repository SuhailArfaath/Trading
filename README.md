# Trading — stock scanner (USA + India)

Scans the **USA (S&P 500)** and **India (Nifty 500)** universes and shows
each ticker's key technical indicators in a sortable, searchable table with
two market tabs.

## What the table shows

Per ticker: price, % change over 1/5/21 days and YTD, RSI(14), MACD
histogram, ATR(14), OBV slope, SMA20/50/200, 52-week high/low, % off the
52-week high, and 21-day support/resistance.

## Setup

```bash
pixi install                              # one time
pixi run refresh_market_index_list        # Step 1: rebuild the index files
pixi run update-data                      # both markets, incremental
pixi run update-data --usa                # USA only
pixi run update-data --india              # India only
pixi run update-data --force              # full reload from 2000, overwrite all
pixi run update-data --usa --force        # full reload, USA only
pixi run ui                               # open http://localhost:8500
```

### Step 1_Refresh_Index_list

Index membership is cached in one file per market under `data/`:

```
tickers_us.json            # symbol, name, sector, sub-sector
tickers_in.json
```

Each record carries the symbol plus its metadata, so the symbol list used by
Step 2 is derived from these files — there are no separate symbol-only ticker
files.

Only `pixi run refresh_market_index_list` rebuilds them. It **deletes** those
files and re-fetches the membership from upstream (Wikipedia for the S&P 500,
NSE's CSV for the Nifty 500).

```bash
pixi run refresh_market_index_list          # both markets
pixi run refresh_market_index_list --usa    # USA only
pixi run refresh_market_index_list --india  # India only
```

`pixi run update-data` (with any of its arguments) **always bypasses** this
step — it reads the cached files and fails with a hint if they are missing.

### Incremental vs. full reload

`data/last_updated.json` records one run stamp **per market** and one stamp
**per refresh action** — there is no global stamp:

```json
{
  "markets": { "us": "2026-11-01T17:58:51+00:00", "india": "2026-11-01T18:04:12+00:00" },
  "universe_refresh": {
    "index_us": "2026-11-01T17:58:51+00:00",
    "index_india": "2026-11-01T18:04:12+00:00",
    "fno_india": "2026-11-01T18:10:03+00:00"
  }
}
```

`markets` tracks the price/indicator loads; `universe_refresh` tracks the three
refresh buttons in the Data Load menu. They are independent, so refreshing one
list never makes another look refreshed. A refresh stamp that has not been
written yet falls back to the mtime of the file that action writes, so data
generated before these stamps existed still shows a date.

A normal `pixi run update-data` is **incremental**:

1. Read that market's own stamp from the file.
2. Ask Yahoo only for bars from `stamp - 7 days` onwards (the 7-day overlap
   re-covers weekends, holidays, late corrections and tickers that failed last
   time).
3. **Append** the new bars to the existing parquet, deduped on date with the
   newest value winning. The 2000-onward history is never truncated.
4. Rewrite that market's entry in `last_updated.json` (atomically, so the USA
   and India loads can run at the same time).

Because each market resumes from its own stamp, a USA run never inherits the
India window (or the other way round).

A ticker with no cached parquet yet still gets a full download from
`2000-01-01`. A market is skipped only when its own cached bars already include
the last completed session — a fresh file timestamp is not enough, because a
run can rewrite the parquet without Yahoo returning the missing session.
Scan-table ticker processing uses a process pool sized to the user-selected
worker count, capped at the number of tickers in the selected market and the
logical CPU count.

`--force` is the **only** mode that re-downloads the full 2000-onward history
and overwrites every parquet file.

### Download window (passed to Yahoo)

`--start`, `--period` and `--interval` are forwarded to Yahoo Finance. `--start`
wins over `--period` when both are given. With neither, an incremental run
resumes from that market's stamp minus 7 days and a `--force` run starts at
**2000-01-01**.

```bash
pixi run update-data --usa --start 2023-01-01        # from a fixed date
pixi run update-data --india --period 5y             # last 5 years
pixi run update-data --usa --period 2y --interval 1wk  # weekly bars
```

| Flag | Meaning | Default |
|---|---|---|
| `--usa` | update the USA market only | — |
| `--india` | update the India market only | — |
| `--start YYYY-MM-DD` | history start date (overrides `--period`) | market stamp − 7d |
| `--period` | Yahoo period: `1d`, `5d`, `1mo`, `6mo`, `1y`, `2y`, `5y`, `max` | incremental window |
| `--interval` | bar size: `1d`, `1wk`, `1mo` | `1d` |
| `--force` | full reload from 2000, overwrite every parquet | off |

Passing neither `--usa` nor `--india` updates both markets.

> **Note:** `--start` / `--period` on an incremental run *merge* into the
> existing parquet, so they narrow what is fetched without destroying history.
> Only `--force` overwrites.

## The UI

The frontend is a single-page app (`Trading.html`) built with:

- **React 19** — the entire app: splash screen + data table (no JSX/Babel —
  written with `React.createElement`)
- **Tailwind CSS 4** — styling (official browser build; generates utilities
  in-page, theme tokens + splash keyframes in a `text/tailwindcss` block).
  Splash animations only animate `transform`/`opacity` and only ever scale
  layers *down* (never up), so they stay on the compositor instead of
  repainting each frame. The data grid mounts after the splash hands over —
  building 500 Tabulator rows *during* the zoom is what made it stutter.
- **Tabulator 6** — the data table (UMD global, no bundler)
- **Lightweight Charts 5** — the ticker chart modal
- **talib-web** — TA-Lib compiled to WebAssembly, for the indicators

On page load, `cdn/mds_logo.png` animates from the center to the top of the
screen before the existing splash screen appears, and stays pinned above it.

All of them are cached in `cdn/` and served from `/cdn/...` by the FastAPI
server, so the app never needs the internet. To pull the latest published
versions into `cdn/`, run `pixi run update-cdn` (or
`python src/update_cdn.py --check` to only report versions).

React 19 no longer publishes a UMD bundle, so `update_cdn.py` downloads the
official CommonJS production builds of `react`, `react-dom`, `react-dom/client`
and `scheduler` and wraps them into the `window.React` / `window.ReactDOM`
globals this build-free page expects.

The FastAPI server (`src/api.py`) serves both the HTML page at `/` and the JSON
scan endpoints at `/api/markets/{us,india}/scan`.

The **Intraday-FNO** tab downloads five days of 1-minute Yahoo Finance
bars on first open and caches them in
`data/tickers_in_fno.sqlite3`. With Live enabled, it checks
for new 1-minute bars every minute, refreshes a two-minute overlap to capture
late Yahoo updates, and upserts only those timestamps into the rolling
five-day cache. An open NIFTY 200 chart reloads its SQLite-backed bars after
each successful refresh, so it does not race the table's cache update. The
Workers selector is shown to the left of Data Load and controls Yahoo
concurrent download threads, daily scan-table processes, and intraday 1-minute
cache updates. It lists every value from 1 through the machine's logical CPU
count. The daily scan-table pool is additionally capped by the selected
market's ticker count. The table and chart's 2m/5m views are aggregated from the cached
1m bars. With Live off, opening the tab performs the initial backfill and the
Intraday-FNO button can refresh the cache manually. The table's ticker,
company, sector, and industry data is loaded directly from
`data/ticker_in_fno.json`; intraday prices and indicators are cached separately
in SQLite.

The table's **Buy** and **Sell** columns are computed on every intraday refresh
(Live tick or Incremental Load) for every FNO ticker. They are a Python port of
the Pine Script in `src/indicators/buy_signal.txt` and
`src/indicators/sell_signal.txt` ("Shama ORB, VWAP, EMA5 + MACD"), using the
script's values unchanged: EMA(5) crossing above session-anchored VWAP sets the
state to `buy`, a cross below sets it to `sell`. The Buy cell shows `buy` only
while the latest crossover is a buy, the Sell cell shows `sell` only while it is
a sell, and the other cell is blank — so at most one of the two is ever filled.
The ORB lines and MACD plots in those scripts are display-only and do not feed
the signal.

Use **Refresh FNO INDIA List** in Data Load to refresh the intraday universe.
Download NSE's **F&O-UDiFF Common Bhavcopy Final**, extract and save it as
`data/Bhav.csv`, then confirm in the prompt. The app collects unique `TckrSymb`
values for `IDO` and `STO` instruments, fetches Yahoo Finance company metadata
using the selected Workers count, and writes `symbol`, `company_name`, `sector`,
and `industry` fields to `data/ticker_in_fno.json`. A trailing ` Limited`
suffix is removed from company names before saving.

The first-run prompt walks through three steps: refresh the F&O list, load the
intraday data, then optionally enable the live feed. Each step shows a
left-to-right light sweep until its file exists, then turns green with a check
mark. Step 2 stays disabled until `data/ticker_in_fno.json` exists, because the
intraday download needs the ticker list. `GET /api/intraday/nifty200/status`
reports `fno_list_ready` and `intraday_cache_ready` from disk, so a user who
already generated the files resumes at the correct step. Completed steps stay
clickable so they can be re-run, and the prompt's Close button reloads the page
and only glows once step 2 is complete. The Data Load menu keeps the plain
button styling used by the S&P 500 and NIFTY 500 sections, except that its
Intraday-FNO-Live button shows a red left-to-right sweep while Live is off.

The USA and India tabs use the same first-run prompt when their
`data/table_*.parquet` is missing. It shows the same centered dialog, the same
welcome text, a Close button, and that market's own section — refresh the index
list, then run the incremental load. There is no Live button, since daily
markets have no live feed. The refresh button turns green with a check once
`data/tickers_*.json` exists, and the incremental button stays disabled until
then and shows a light sweep until `data/table_*.parquet` exists. Once both
steps are done the prompt shows a congratulations message and its Close button
glows. Closing it reloads the page, so the freshly built table is fetched
instead of the empty first-run state. Dismissal is tracked per market, so
closing the USA prompt does not hide the India one.
`GET /api/intraday/nifty200/status` also reports `markets.us` and
`markets.india` with `list_ready` and `table_ready` from disk.

Every prompt dialog puts the logo (with the splash halo, ripple rings and
pulsing glow) at the top centre, with the Close button right-aligned and
vertically centred on the logo.

The USA, India, and Intraday-FNO checkboxes control which market tabs
are available, and at least one must remain selected. The selection and
active market are stored in browser local storage. Data Load has one bordered
section per tab — **USA-S&P 500**, **INDIA-NIFTY 500**, and **Intraday-FNO** —
each with its own index-list refresh and incremental-load buttons. The two
daily loads are independent: they can run at the same time, and each button
updates only its named market and shows its own progress percentage.

A daily incremental button shows `Next in …` and stays disabled only while
that market's cached bars already include the last completed session. The
status is derived from the market's own `last bar` date, so a stale market
stays loadable even when the other market just ran. Each section header is
left-aligned with that market's own last-updated stamp on the right; the
Intraday-FNO header shows the intraday cache's `refreshed_at`.

The three refresh buttons (S&P 500 index list, NIFTY 500 index list, F&O India
list) each carry their own last-refreshed date, right-aligned on the button as
a short `27-Nov` label while the button text stays centered. Those dates come
from the independent `universe_refresh` stamps, so refreshing one list leaves
the other two unchanged.

Each button displays percentage progress. Daily market progress tracks ticker
downloads and scan-table processing; intraday progress tracks batch download,
cache updates, and indicator computation.

Applied chart indicators, including their parameters and duplicate instances,
are also stored in browser local storage. They remain applied when the chart is
closed, another stock is opened, or the page is reloaded.

### Custom indicators (Python, `src/indicators`)

The chart's **Indicators** dropdown lists every indicator found in
`src/indicators/` under a **Custom** group that always sits at the top of the
list. Picking one adds it to the applied indicators, and the backend recomputes
it over the ticker and interval currently on screen, then shades the chart from
its output.

```
src/indicators/
  __init__.py       registry — auto-discovers the modules below
  smart_money.py    Smart Money Concepts (LuxAlgo port)
  smartmoney.txt    the original Pine Script v5 source
```

Adding an indicator is one file: drop a module in `src/indicators/` that
exposes an `INDICATOR` dict and a `compute(df, params)` function. The registry
picks it up on the next server start — no changes to the API or the frontend.
The `group` key is ignored for the UI grouping: every module found here is
shown under **Custom**.

```python
INDICATOR = {
    "id": "my_indicator", "label": "My Indicator", "group": "Custom",
    "description": "...", "color": "#2157f3",
    "params": {"length": 20},          # defaults used by the UI
}

def compute(df, params):               # df: OHLC, indexed by date
    ...                                # -> JSON-ready overlay payload
```

Endpoints:

| Endpoint | Purpose |
|---|---|
| `GET /api/strategies` | catalogue of every indicator in `src/indicators` |
| `GET /api/strategies/{id}/apply?market=&symbol=&interval=` | run one indicator over one ticker |

`params` may be passed as a JSON object to override the defaults, e.g.
`?params={"swingLength":20}`.

`smart_money.py` is a full port of LuxAlgo's *Smart Money Concepts* Pine
script: premium/equilibrium/discount bands, swing + internal BOS/CHoCH,
order blocks with mitigation, EQH/EQL, and strong/weak high & low levels. It
is a pure function of the OHLC frame, so the same code can be unit-tested,
back-tested, or driven bar-by-bar by a strategy.

## Data source & limits

- Ticker lists: USA from Wikipedia "List of S&P 500 companies"; India from
  NSE's official Nifty 500 constituents CSV (both cached under `data/`).
- Prices: Yahoo Finance via `yfinance`, daily bars from 2000-01-01, cached to
  `data/prices_us/<TICKER>.parquet` (USA) and `data/prices_in/<TICKER>.parquet`
  (India; Yahoo symbols carry a `.NS` suffix). Later runs append only the new
  bars — see [Incremental vs. full reload](#incremental-vs-full-reload).
- Failures per ticker are recorded in `data/fetch_errors_<market>.json`.
- `data/last_updated.json` records one run stamp per market (`markets.us`,
  `markets.india`) and one per universe refresh (`universe_refresh.index_us`,
  `universe_refresh.index_india`, `universe_refresh.fno_india`); there is no
  global stamp. The file is git-ignored: it is per-machine state.
- India prices are in INR, USA in USD (each tab labels its currency).
- This is an educational scanner, not financial advice. Yahoo data can lag or
  have gaps; verify anything you actually trade.

## Files

```
pixi.toml            project + tasks (pixi is the only package manager needed)
Trading.html         UI — React 18 + Tailwind 4 single-page app (served at /)
cdn/                 static assets served at /cdn: cached frontend libs (react,
                     react-dom, tailwind, tabulator, lightweight-charts,
                     talib-web) plus the app logo (cdn/logo.png, served at /logo.png)
src/get_data.py      data pipeline: market config, ticker lists (S&P 500 + Nifty 500), price download + indicators
src/api.py           FastAPI backend — serves JSON API + Trading.html
src/run_ui.py        launcher: kills anything on port 8500, then starts src/api.py
src/indicators/      Python indicators (auto-discovered, listed under "Custom" in the indicator menu)
src/update_cdn.py    refreshes cdn/ from unpkg (latest published versions)
data/                cache: prices_us/, prices_in/, table_*.parquet,
                     tickers*_detail.json, last_updated.json
```
