# Trading — stock scanner (USA + India)

Scans the **USA (S&P 500)** and **India (Nifty 500)** universes and shows
each ticker's key technical indicators in a sortable, searchable table with
two market tabs.

## What the table shows

Every column is computed from **daily** candles. Per ticker: the latest close
as Price, the day's % change, Discount/Premium Zone, ADX(14), RVOL, MACD,
Stoch RSI, % off the 52-week high, % change over 5/21 days and YTD, RSI(14),
MACD histogram, ATR(14), OBV slope, SMA20/50/200, 52-week high/low, and 21-day
support/resistance.

The **Industry** column is shown only when the index source provides a finer
grouping than Sector. The S&P 500 list (Wikipedia's GICS Sub-Industry) does;
NSE's NIFTY 500 CSV only carries a broad `Industry`, which is already used as
Sector, so the column is omitted for India rather than rendered blank.

### Yahoo Finance fundamentals

After the technical columns the table appends every company fundamental Yahoo
exposes for both markets. They are fetched once per ticker during Step 3 and
stored in the scan database, so the UI never calls Yahoo.

| Group | Columns |
|---|---|
| Size | Market Cap, Enterprise Value, Shares Outstanding, Float Shares, Avg Volume, Avg Volume (10D) |
| Valuation | Trailing P/E, Forward P/E, PEG Ratio, Price/Book, Price/Sales, EV/Revenue, EV/EBITDA |
| Per share | EPS (TTM), EPS (Forward), Dividend Rate, Dividend Yield, Payout Ratio, Book Value, Revenue/Share, Cash/Share |
| Profitability | Revenue, Revenue Growth, Gross Profit, Gross Margin, Operating Margin, Profit Margin, EBITDA, EBITDA Margin, Net Income, EPS Growth, Return on Assets, Return on Equity |
| Balance sheet | Total Cash, Total Debt, Debt/Equity, Current Ratio, Quick Ratio, Free Cash Flow, Operating Cash Flow |
| Risk & ownership | Beta, 52W Change, Insiders Held, Institutions Held, Short Ratio, Short % of Float |
| Moving averages | 50D Average, 200D Average |
| Analysts | Analyst Rating, Analyst Score, Analyst Count, Target Mean, Target High, Target Low |
| Profile | Employees, Country, Website |

`Market Cap` and `Shares Outstanding` are read from `fast_info` when `.info`
leaves them null, which is what Yahoo does for NSE symbols. Coverage is
complete for the S&P 500 and roughly two thirds of the NIFTY 500 — Yahoo has no
fundamentals for many Indian small caps, and those cells show a dash.

Large currency amounts render compactly (`52.3B`, `5.1T`), and the 0-1
fractions Yahoo returns for margins and yields render as percentages.

## Setup

### macOS — one-shot script

`setup_macos.sh` installs the toolchain, clones the repo, adapts the pixi
workspace to macOS, and installs the Python environment:

```bash
bash setup_macos.sh                    # clones into ~/Trading
bash setup_macos.sh ~/Projects/Trading # or a path you choose
bash setup_macos.sh --skip-vscode      # no GUI app install
```

It installs, in order: Xcode command line tools (checked, not forced),
Homebrew, git, pixi, and VS Code with the Python + Pylance extensions. It is
safe to re-run — every step checks before it acts.

Two things it does that a plain `git clone` does not:

- adds `osx-64` / `osx-arm64` to `platforms` in `pixi.toml` (the committed
  workspace declares `win-64` only), saving the original as `pixi.toml.bak`
- moves the Windows-only `pixi.lock` aside as `pixi.lock.win64.bak`, because
  pixi cannot reuse a win-64 solve on macOS and will re-solve natively

### Any platform — manual

```bash
pixi install                              # one time
pixi run load_indices                     # rebuild data/indices/
pixi run update-data                      # both markets, incremental
pixi run update-data --usa                # USA only
pixi run update-data --india              # India only
pixi run update-data --force              # full reload from 2000, overwrite all
pixi run update-data --usa --force        # full reload, USA only
pixi run ui                               # open http://localhost:8500
```

`pixi run ui` works on Windows, macOS and Linux: `src/run_ui.py` frees port
8500 with `netstat`/`taskkill` on Windows and `lsof`/`SIGTERM` elsewhere.

### Index membership

Index membership lives in one JSON per universe under `data/indices/`:

```
indices/SNP 500.json       # symbol, name, sector, ...
indices/NIFTY 500.json
indices/NIFTY 200.json
```

Each record carries the symbol plus its metadata, so the symbol list used by
the price pipeline is derived from these files — there are no separate
symbol-only ticker files.

`pixi run update-data` (with any of its arguments) only **reads** this folder.
It never fetches a membership list itself; a missing file fails with a hint to
run `pixi run load_indices`.

### Load Universe — every tradable universe in one folder

`data/indices/` holds one JSON per tradable universe. The **Load Universe**
button in the Config menu (and `Load_Indices()` in `src/get_data.py`)
rebuilds the whole folder:

1. deletes every existing JSON in `data/indices/`
2. loads all nine lists **in parallel**, one JSON each
3. verifies each file parses and holds records; failures go to
   `data/logs/load_indices_errors.json` and are listed in the menu's console

The button sits directly under the menu's settings row. Its last-refreshed
date is rendered **inside** the button at the right end, at the same 13 px
size as the label, as a compact `8-Dec`. It runs as a background job
(`POST /api/load-indices/jobs`), so while the lists download it fills
left-to-right with the job's percentage, shows `Loading Universe · 42%`, and
carries a bright sweep travelling the same direction.

| List | Source | Records | What each record carries |
|---|---|---|---|
| `SNP 500` | Wikipedia | 503 | symbol, name, sector, headquarters, date added, CIK, founded |
| `NIFTY 500` | NSE CSV | 496 | symbol, name, sector, series, ISIN |
| `NIFTY 200` | NSE CSV | 200 | symbol, name, sector, series, ISIN |
| `INDIA Indices` | NSE daily all-indices CSV | 146 | index name, date, OHLC, points change, change %, volume, turnover, P/E, P/B, dividend yield |
| `INDIA ETF's` | NSE ETF master | 368 | symbol, security name, asset class, underlying, listing date, market lot, ISIN, face value |
| `Commodities` | Yahoo Finance | 22 | symbol, name, group, live price, previous close, currency, 52W high/low, change % |
| `Cryptos` | Yahoo Finance | 15 | same as Commodities |
| `Currency` | Yahoo Finance | 12 | same as Commodities |

`FNO 200` is no longer part of the universe list, so no Bhavcopy file is
needed. Every list loads from a public source; a failure in one never blocks
the rest.

Every file shares the same envelope, so the app can read any of them:

```json
{
  "key": "INDIA Indices",
  "label": "INDIA Indices",
  "kind": "index",
  "source": "https://archives.nseindia.com/.../ind_close_all_08122026.csv",
  "loaded_at": "2026-12-08T17:19:17+00:00",
  "count": 146,
  "market": "india",
  "currency": "INR",
  "suffix": "",
  "records": [ { "symbol": "Nifty 50", "close": 25935.35, "pe": 21.13, ... } ]
}
```

**Both the Investment and Intraday dropdowns are built from this folder**, so
a list appears in the UI as soon as its JSON exists. `GET /api/indices` returns
the catalogue (key, label, kind, count, loaded_at) and
`GET /api/intraday/universes` returns the same keys with their cache status.

### Incremental vs. full reload

`data/logs/last_updated.json` records one run stamp **per market** and one
stamp **per refresh action** — there is no global stamp:

```json
{
  "markets": { "us": "2026-11-01T17:58:51+00:00", "india": "2026-11-01T18:04:12+00:00" },
  "universe_refresh": {
    "load_indices": "2026-11-01T18:10:03+00:00"
  }
}
```

`markets` tracks the price/indicator loads; `universe_refresh` tracks the
**Load Universe** button in the Config menu. They are independent, so
refreshing the lists never makes a market look refreshed. A refresh stamp that
has not been written yet falls back to the mtime of `data/indices/`, so data
generated before the stamp existed still shows a date.

A normal `pixi run update-data` is **incremental**:

1. Read that market's own stamp from the file.
2. Ask Yahoo only for bars from `stamp - 7 days` onwards (the 7-day overlap
   re-covers weekends, holidays, late corrections and tickers that failed last
   time).
3. **Upsert** the new bars into the existing SQLite history, deduped on date with the
   newest value winning. The 2000-onward history is never truncated.
4. Rewrite that market's entry in `logs/last_updated.json` (atomically, so the
   USA and India loads can run at the same time).

Because each market resumes from its own stamp, a USA run never inherits the
India window (or the other way round).

A ticker with no cached bars yet still gets a full download from
`2000-01-01`. A market is skipped only when its own cached bars already include
the last completed session — a fresh file timestamp is not enough, because a
run can rewrite the cache without Yahoo returning the missing session.
Scan-table ticker processing uses a process pool sized to the user-selected
worker count, capped at the number of tickers in the selected market and the
logical CPU count.

`--force` is the **only** mode that re-downloads the full 2000-onward history
and replaces every symbol's history.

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
| `--force` | full reload from 2000, replace every symbol | off |

Passing neither `--usa` nor `--india` updates both markets.

> **Note:** `--start` / `--period` on an incremental run *merge* into the
> existing history, so they narrow what is fetched without destroying history.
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
The whole sequence is deliberately short: the logo parks after 0.9s, the gold
overlay starts fading at 1.6s and is gone by 2.2s, at which point the data grid
mounts.

All of them are cached in `cdn/` and served from `/cdn/...` by the FastAPI
server, so the app never needs the internet. To pull the latest published
versions into `cdn/`, run `pixi run update-cdn` (or
`python src/update_cdn.py --check` to only report versions).

React 19 no longer publishes a UMD bundle, so `update_cdn.py` downloads the
official CommonJS production builds of `react`, `react-dom`, `react-dom/client`
and `scheduler` and wraps them into the `window.React` / `window.ReactDOM`
globals this build-free page expects.

The FastAPI server (`src/api.py`) serves both the HTML page at `/` and the JSON
scan endpoints at `/api/markets/{key}/scan`, where `{key}` is any list in
`data/indices/`.

The **Intraday** tab downloads five days of 1-minute Yahoo Finance
bars on first open and caches them in
`data/db/<universe>.sqlite3` (e.g. `data/db/NIFTY 200.sqlite3`). With Live
enabled, it checks
for new 1-minute bars every minute, refreshes a two-minute overlap to capture
late Yahoo updates, and upserts only those timestamps into the rolling
five-day cache. Outside the NSE cash session (09:15–15:45 IST, Monday–Friday)
Live serves the cached table without contacting Yahoo, and the header's Live
dot turns grey to say so. An open NIFTY 200 chart reloads its SQLite-backed
bars after each successful refresh, so it does not race the table's cache
update. The Workers selector lives in the Data Load menu's top row and controls
Yahoo concurrent download threads, daily scan-table processes, and intraday
1-minute cache updates. It lists every value from 1 through the machine's
logical CPU count. The daily scan-table pool is additionally capped by the
selected market's ticker count. The table and chart's 2m/5m views are
aggregated from the cached 1m bars. With Live off, opening the tab performs the
initial backfill and the Intraday button can refresh the cache manually. The
table's ticker, company, sector, and industry data is loaded directly from
`data/FNO INDIA.json`; intraday prices and indicators are cached separately
in SQLite.

Every column is computed from each ticker's **daily** candles, read from the
`data/db/NIFTY_500_Chart_Data.sqlite3` written by `pixi run update-data` — that is the
timeframe these indicators are meant to be read on. Computing them on intraday
bars put them on a completely different scale (MACD in single digits instead of
tens, ADX roughly half).

Two columns are intraday by nature and stay on the 1-minute bars:

- **Distance** — `EMA(5) - session VWAP`. The VWAP rebases every NSE session,
  so it only means anything on intraday bars. Index symbols (BANKNIFTY, NIFTY,
  …) carry no volume, so their VWAP — and therefore Distance and RVOL — is
  blank.
- **Signal** — the EMA(5)/VWAP crossover state machine, also session-based.

When a ticker has no daily history the daily columns fall back to the intraday
bars so the cells are never blanked.

The snapshot table carries an `indicator_version`; bumping `_INDICATOR_VERSION`
in `src/api.py` invalidates the Live reuse path so a change to how a column is
derived takes effect on the next refresh instead of being masked by cached
rows. A row missing any indicator value is never reused either, so a ticker
that failed one refresh is retried on the next.

The **%** column, shown right after Price, is the day's change in the same
sense every quote page uses:

$$\text{change} = \frac{\text{latest official close} - \text{previous official close}}{\text{previous official close}} \times 100$$

It renders to two decimals as `5.24%` (negative for a falling day). Trailing
zeros are dropped, so a round number stays short (`5%`, `5.2%`). It is
recomputed on every intraday refresh alongside the other indicators.

**Both ends of that ratio must be official daily closes.** Two shortcuts look
reasonable and are both wrong:

- *Baseline = the current session's first bar.* The 09:15 open usually gaps away
  from yesterday's close, so this overstates or understates the move by the size
  of the gap — several tenths of a percent on a typical day, more than a full
  point on a gapping stock.
- *Numerator = the last 1-minute bar.* Yahoo's 1-minute series stops at **15:29**
  and misses the 15:30–15:40 closing auction, so it can differ from the official
  close by several tenths of a percent. Measured across the NIFTY 200 universe,
  that shortcut alone put the column off by a median of 0.65 pp and up to 3.7 pp
  — which is why a handful of tickers looked wrong even after the baseline was
  fixed.

The **Price** column is also the **official close**, so it matches what a
screener or quote page reports. The last 1-minute bar stops at 15:29 and misses
the closing auction, so it is only a fallback when no official close is
available.

Verified against Chartink's *Shama Intra\** screener: all 63 rows match on both
close and `%`, with a maximum delta of 0.005 pp (rounding).

Official closes come from three sources, cheapest first:

1. `daily_closes` in the universe's SQLite cache — one query, no I/O.
2. The daily bars written by `pixi run update-data` — a few ms of disk.
3. One batched Yahoo daily request, only for whatever is still missing.

The result is cached per session, so in steady state the network step never
runs. The row is matched by **date**, not by position: the newest row is
the current (still forming) session, and a ticker that missed a day would
otherwise silently shift the baseline by a whole session.

The daily bars are only trusted for **finished** sessions. Their newest row is the
session still in progress, so its "close" is just the last traded price at the
moment `update-data` ran — a partial value. The current session's close
therefore comes from the SQLite cache or a live Yahoo daily request, never from
the stored daily bars.

### Daily indicators (ADX, RVOL, MACD, S-RSI)

These four are daily-candle indicators, so they need far more history than the
five sessions the intraday cache holds — ADX(14) needs 14 daily bars and
RVOL(20) needs 20. The daily bars are therefore the base, but they are **repaired
before use**:

- The partial current-session row is dropped and replaced with the official
  close from the intraday cache. Feeding a mid-session price into an EMA or an
  ATR makes every daily indicator drift during the day.
- Any session the history is missing is filled in from the intraday cache.
  46 of the 200 NIFTY 200 files were missing the previous trading day, which
  silently shifted every rolling window by one bar.

Without that repair RVOL reads ~0.15 instead of ~1.0, because the partial
session's volume is compared against a 20-day average that includes it.

The table's **Signal** column is computed on every intraday refresh (Live tick
or Incremental Load) for every FNO ticker. It is a Python port of the Pine
Script in `src/indicators/buy_signal.txt` ("Shama ORB, VWAP, EMA5 + MACD"),
using all three of the script's indicators:

1. **Direction — EMA(5) vs session-anchored VWAP.** EMA(5) crossing above VWAP
   sets the state to `buy`, a cross below sets it to `sell`. This is the
   script's `lastSignal` state machine, unchanged.
2. **ORB confirmation.** The close must be above the session's opening-range
   high for a `buy`, or below the opening-range low for a `sell`. The range is
   the high/low of the first 5 minutes from the 09:15 IST open (`orbLength`),
   reset each session. A close still inside the range means the market has not
   picked a side, so the cell stays empty.
3. **MACD confirmation.** The MACD histogram (`ta.macd(close, 12, 26, 9)`) must
   be positive for a `buy` and negative for a `sell`.

All three must agree on the latest bar; otherwise the cell is empty. Buy and
sell are mutually exclusive by construction — the direction is whichever
crossover happened last — so one column carries both, rendered green for `buy`
and red for `sell`. An empty cell means the crossover state and the ORB/MACD
confirmations do not agree.

The ORB and MACD filters are strict, so expect far fewer populated cells than
the crossover alone produced: on a typical FNO snapshot roughly a quarter of
tickers pass all three checks. The whole computation is vectorised and costs
about 1 ms per ticker.

The intraday chart draws one arrow per signal: a green up arrow below the bar
for a `buy`, a red down arrow above it for a `sell`. The arrows are recomputed
from the bars the chart is about to draw (`_signal_crossovers` over the
displayed frame), not read from the `signal_log` table. The log only grows
while a refresh runs, so a ticker whose bars were cached before the log existed
would have shown almost no arrows, and older history would have shown none.
Recomputing means the arrows always match the candles on screen and the count
is the full set of signals in the visible range.

The **Buy** and **Sell** counter columns are computed the same way, from the
same bars and at the same interval as the Signal column. They used to be a
`GROUP BY` over `signal_log`, which caused two visible bugs: a ticker whose
bars predated the log showed `0` even though its chart drew arrows, and the
Signal column could read `buy` while the buy counter read `0`. The second
happened because `_signal_state` confirmed the last *raw* crossover against the
*latest* bar, while the log confirmed each crossover on its *own* bar. Both
sides now walk the crossovers newest-first and take the first one that passed
its own ORB/MACD confirmation, so the Signal column, the counters, and the
chart's arrows always agree. `signal_log` is still written during refreshes but
no longer backs any of the three.

The FNO INDIA intraday universe is built from `data/FNO INDIA.json`, which is
maintained outside the app. The Bhavcopy-based refresh flow has been removed,
so no `data/Bhav.csv` file is needed. The app reads `symbol`, `company_name`,
`sector`, and `industry` from that JSON; a trailing ` Limited` suffix is
removed from company names when the file is written.

Refreshing a ticker list rewrites the `.json` and never downloads bars; the
incremental load is the only step that fills the cache. What it does to the
`.sqlite3` depends on the universe:

- **NIFTY 200** creates the cache with its schema only — an empty
  `minute_bars` and `intraday_table`, roughly 20 KB.
- **FNO INDIA** leaves the cache untouched when it does not exist, and only
  clears `intraday_table` when it does. Creating one here would leave a stray
  20 KB database behind before the user ever runs an incremental load.

Viewing a universe whose cache does not exist yet returns the full ticker list
with blank indicator cells (`refreshed_at: null`) and leaves the disk
untouched, so no empty database is left behind. The Index dropdown lists only
the intraday universes
(`FNO INDIA`, `NIFTY 200`); the daily index lists (`SNP 500.json`,
`NIFTY 500.json`) are excluded because they belong to the daily tabs.

Every intraday refresh — a Live tick or an Incremental Load — is timed and
appended to `data/logs/intraday_timings.json` with its start time, duration in
seconds, worker count and success flag. The header's **Log** button (left of
Workers) charts that history: x is the job start time, y is the duration, the
duration is written above each bar, and the worker count sits in its own row
just below the axis. `GET /api/intraday/timings` returns the rows (optionally
filtered by `universe`) and `DELETE /api/intraday/timings` clears them, so
worker counts can be compared over time.

Each row also carries a `phases` object with the wall-clock seconds of every
stage, which is what makes a slow tick diagnosable:

| Phase | What it measures |
| --- | --- |
| `lock_wait` | time spent waiting for the cache write lock |
| `download` | the Yahoo Finance request (network-bound, usually the largest) |
| `parse` | splitting the download into per-ticker frames |
| `write` | the SQLite upsert |
| `reused_symbols` | tickers whose last bar did not change, so their indicator row was reused |
| `recomputed_symbols` | tickers that received a new bar and were recomputed |
| `indicators` | resample + indicator computation for the recomputed tickers |
| `snapshot_write` | rewriting `intraday_table` |

### Live refresh cost

A Live tick only does the work that changed:

1. **Market-hours gate.** Outside the NSE cash session (09:15–15:45 IST,
   Monday–Friday) the server answers from the cache and never contacts Yahoo,
   so a closed market costs one SQLite read. The Incremental Load button sends
   `force=true` and always downloads.
2. **One aggregate query** (`SELECT symbol, MAX(timestamp), COUNT(*) … GROUP BY
   symbol`) fingerprints every ticker, so the server knows which ones moved.
3. **Changed-only recomputation.** Tickers whose `(last_bar_ts, bar_count)`
   match the previous snapshot reuse their stored indicator row. On a quiet
   minute that is most of the universe, and the indicator phase drops from
   ~1.5 s to ~0.15 s.
4. **A warm process pool** computes the remaining tickers. Threads do not help
   here — pandas holds the GIL and a thread pool measured *slower* than serial
   — so the pool is a `ProcessPoolExecutor` created once and reused. Each
   worker reads its own slice of the cache, which keeps the DataFrames out of
   the pickled payload. The pool size is fixed at the default worker count and
   deliberately ignores the Workers selector, because resizing it would
   re-spawn the pool (≈2 s) on every tick that used a different setting.
5. **A capped read.** Indicators only look at the tail of the history, so each
   ticker reads its newest 800 one-minute bars instead of all ~1,700. That is
   ~2 NSE sessions: enough for the session VWAP baseline, and enough for
   ADX(14) on 5-minute bars to match its full-history value to within 0.01
   across every ticker measured. Charts still read the full history.

The download is the remaining cost and is not parallelisable further: it is a
single Yahoo request whose duration depends on Yahoo, not on this app.

`GET /api/intraday/status` reports three flags per universe: `list_ready` (the
JSON exists and parses), `cache_ready` (the `.sqlite3` file exists) and
`cache_has_bars` (the cache actually holds minute bars). The first-run flow
treats `cache_ready` as step 2 complete, so a list refresh alone advances it,
while `cache_has_bars` tells whether the incremental load has run.

The first-run prompt walks through three steps: refresh the F&O list, load the
intraday data, then optionally enable the live feed. Each step shows a
left-to-right light sweep until its file exists, then turns green with a check
mark. Step 2 stays disabled until `data/FNO INDIA.json` exists, because the
intraday download needs the ticker list. `GET /api/intraday/status`
reports `fno_list_ready` and `intraday_cache_ready` from disk, so a user who
already generated the files resumes at the correct step. Completed steps stay
clickable so they can be re-run, and the prompt's Close button reloads the page
and only glows once step 2 is complete. The Data Load menu keeps the plain
button styling used by the S&P 500 and NIFTY 500 sections and offers no Live
button at all — the header's Live checkbox is the only way to start the feed.

The USA and India tabs use the same first-run prompt when their
`data/db/S&P_500_Table_Data.sqlite3` / `data/db/NIFTY_500_Table_Data.sqlite3` is missing. It shows the same centered dialog, the same
welcome text, a Close button, and that market's own section — refresh the index
list, then run the incremental load. There is no Live step, since daily
markets have no live feed. The refresh button turns green with a check once
`data/indices/SNP 500.json` / `data/indices/NIFTY 500.json` exists, and the incremental button stays disabled until
then and shows a light sweep until the market's scan table exists. Once both
steps are done the prompt shows a congratulations message and its Close button
glows. Closing it reloads the page, so the freshly built table is fetched
instead of the empty first-run state. Dismissal is tracked per market, so
closing the USA prompt does not hide the India one.
`GET /api/intraday/status` also reports `markets.us` and
`markets.india` with `list_ready` and `table_ready` from disk.

Every prompt dialog puts the logo (with the splash halo, ripple rings and
pulsing glow) at the top centre, with the Close button right-aligned and
vertically centred on the logo.

The header has two tabs — **Investment** and **Intraday** — and both are always
available; there are no enable/disable checkboxes. The active tab is stored in
browser local storage.

The Investment tab shows one daily index at a time. Its header carries an
**Index** dropdown with **S&P 500** and **NIFTY 500**; picking one switches the
table to that index's scan database, and the choice is persisted under
`trading.investmentIndex.v1` so a reload reopens the same index. Internally the
two indexes keep their own tab keys (`us` and `india`), so each keeps its own
column order, filters, and sort.

The **Config** menu opens with a top row holding the **theme toggle**, the
**Logs** button (intraday refresh timings), and the **Workers** selector —
these are settings rather than navigation, so they live with the load controls
instead of the header. Directly below that row sits **Load Universe** with its
last-refreshed date inside the button at the right end, then one button per
loadable dataset — **USA-S&P 500**, **Intraday — NIFTY 200**, and
**Intraday — FNO INDIA**. The NIFTY 500 daily load is not in the menu; the
Investment tab's dropdown is the only place that selects it. The daily load is
independent of the intraday ones: they can run at the same time, and each
button updates only its named dataset and shows its own progress percentage.

Both intraday universes are always listed, whatever index the header selector
shows, so either one can be loaded without switching tabs first. Each section
carries its own readiness and its own last-updated stamp, read from that
universe's `intraday_table.refreshed_at`, so loading one never makes the other
look refreshed. The Data Load menu has no Live button; the header's Live
checkbox is the single control for the feed and always applies to the index
selected in the header.

A daily incremental button shows `Next in …` and stays disabled only while
that market's cached bars already include the last completed session. The
status is derived from the market's own `last bar` date, so a stale market
stays loadable even when the other market just ran. Each section header is
left-aligned with that market's own last-updated stamp on the right; each
Intraday header shows its own universe's cache `refreshed_at`.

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

Column filters (the funnel button in each column header) are sticky too. They
are kept per market tab in browser local storage under
`trading.columnFilters.v1`, so they survive a page reload, a tab switch, and —
critically — the live data refresh. While Live is on, the Intraday table is
rebuilt from fresh rows every minute; the filters are applied to the incoming
rows rather than reset, so the table keeps showing only the matching tickers.
Filters are only cleared by the header's **Clear filters** button, which clears
the active tab alone, or by the popup's own **Reset**.

Column sorting is sticky in the same way. Clicking a header stores that tab's
sort in browser local storage under `trading.columnSort.v1`, so it survives a
page reload, a tab switch, and the live data refresh. Each tab keeps its own
sort, and the saved sort is re-applied after every data swap, so a live tick
never reorders the table. **Clear filters** also clears the active tab's sort.

All three tables (the Investment tab's S&P 500 and NIFTY 500 views, and the
Intraday table) start with a **#** column
that numbers the rows 1, 2, 3, … The number is produced by Tabulator's `rownum`
formatter, so it always reflects the rows currently on screen: sorting and
filtering renumber from 1 automatically, and nothing is stored in the data.
The column is a fixed 34 px gutter — wide enough for the three digits of the
largest universe (503 rows) and no wider — with the digits centred and zero
horizontal padding, so the gutter sits flush against the table's left border
and the rounded corner leaves no visible inset. It is frozen to the left edge
so it stays visible while the table scrolls sideways, and it is deliberately
excluded from the Columns dropdown and from the per-column filter buttons — it
cannot be hidden, reordered, resized, or filtered.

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
  `data/db/S&P_500_Chart_Data.sqlite3` (USA) and `data/db/NIFTY_500_Chart_Data.sqlite3`
  (India; Yahoo symbols carry a `.NS` suffix). Later runs append only the new
  bars — see [Incremental vs. full reload](#incremental-vs-full-reload).
- Failures are recorded under `data/logs/`: per-ticker price failures in
  `fetch_errors_<market>.json`, intraday refresh failures in
  `intraday_errors.json`, and failed pipeline runs in
  `<task>_errors.json` / `update_errors_<job>.json`.
- `data/logs/last_updated.json` records one run stamp per market (`markets.us`,
  `markets.india`) and one per universe refresh (`universe_refresh.load_indices`);
  there is no global stamp. The file is git-ignored: it is per-machine state.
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
src/get_data.py      data pipeline: market config, ticker lists, price download + indicators
src/storage.py       SQLite layer: daily bars, scan tables, all read/write helpers
src/api.py           FastAPI backend — serves JSON API + Trading.html
src/run_ui.py        launcher: kills anything on port 8500, then starts src/api.py
src/indicators/      Python indicators (auto-discovered, listed under "Custom" in the indicator menu)
src/update_cdn.py    refreshes cdn/ from unpkg (latest published versions)
data/db/             SQLite: S&P_500_Chart_Data, NIFTY_500_Chart_Data (daily bars),
                     S&P_500_Table_Data, NIFTY_500_Table_Data (scan tables)
                     (scan tables), plus one intraday cache per universe
data/indices/        one JSON per tradable universe, rebuilt by "Load Universe"
                     (SNP 500, NIFTY 500, NIFTY 200, INDIA Indices,
                     INDIA ETF's, Commodities, Cryptos, Currency)
data/logs/           last_updated.json (run stamps) + failure reports
                     (fetch_errors_*.json, intraday_errors.json,
                     load_indices_errors.json, ...)
```

### Storage: everything is SQLite

There is no parquet anywhere. `src/storage.py` is the single layer that talks to
the databases, so both the pipeline and the API use the same code.

| Database | Table | Contents |
|---|---|---|
| `data/db/S&P_500_Chart_Data.sqlite3` | `daily_bars` | S&P 500 daily OHLCV, keyed `(symbol, date)` |
| `data/db/NIFTY_500_Chart_Data.sqlite3` | `daily_bars` | NIFTY 500 daily OHLCV |
| `data/db/S&P_500_Table_Data.sqlite3` | `scan_table` | the flattened table the UI displays (USA) |
| `data/db/NIFTY_500_Table_Data.sqlite3` | `scan_table` | the same for India |
| `data/db/<universe>.sqlite3` | `minute_bars`, `intraday_table` | one intraday cache per universe |

Dates are stored as ISO `YYYY-MM-DD` text, so they sort correctly and need no
conversion to read back. An incremental run is a plain upsert
(`ON CONFLICT(symbol, date) DO UPDATE`); `--force` deletes the symbol's rows
first so a delisted range cannot linger.

The Investment and Intraday dropdowns are both built from `data/indices/` —
there is no hard-coded index list. `GET /api/indices` returns the catalogue and
`GET /api/markets/{key}/scan` serves any of them as a table.
