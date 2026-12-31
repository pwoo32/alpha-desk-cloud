# Every Robinhood market data type, and what the collector saves

One collector (`collector/collect.py`, run by `.github/workflows/collect.yml`) saves everything below for each trading day.
Small files go to `data/<day>/` on main. The full-rate quote streams are too big for git, so they go to the GitHub release
`data-<day>` (download with `python collector/release.py download <day>`). `data/<day>/streams/manifest.json` lists every release
file with its row count and checksum. `data/<day>/completeness.md` says whether anything expected is missing.

Every row keeps the time its request was sent (`sent_utc`) and the time the answer arrived (`recv_utc`, or `snap_utc` in the
minute files), so a replay can use only what was known at each moment. Robinhood's own quote time is in `updated_at` and the
venue times (`venue_bid_time`, ...).

Status: **saved** = collected every trading day. **not available** = Robinhood does not serve it (checked).
**not collected** = Robinhood serves it, but it is account data or not market data.

## Options

| Data | Status | Where, how often |
|---|---|---|
| SPY 0DTE quotes, every contract (calls and puts), all 40 fields: bid, ask, bid/ask size, mark, adjusted mark, last trade price and size, volume, open interest, IV, delta, gamma, theta, vega, rho, high, low, previous close, break-even, chance of profit long/short, high/low fill-rate buy/sell prices, `updated_at`, state | saved | release `spy_0dte.csv.gz`, a full sweep every 5 s, 09:29 to 16:16 ET |
| SPY 0DTE, same fields, one snapshot a minute | saved | `chain_1m/` (main), every minute |
| SPY 0DTE within $15 of SPY (the paper trader's feed) | saved | `ticks.csv` (main) and the `live` branch every minute; the `live-chain` branch has `chain.csv`, the latest full 5 s sweep, every minute |
| SPY next expiration (1DTE), every contract | saved | release `spy_1dte.csv.gz`, every 30 s |
| Every later SPY expiration (all ~35), every contract | saved | release `spy_all.csv.gz`, one full sweep about every 4 min |
| SPXW 0DTE (index options), every contract | saved | release `spxw_0dte.csv.gz`, every 60 s |
| QQQ and IWM, next two expirations, every contract | saved | release `qqq_iwm.csv.gz`, every 60 s |
| Option contract list (strike, type, expiry, OCC symbol, tick sizes, tradability, issue date) | saved | release `<stream>_instruments.csv.gz`, once per job |
| SPY 0DTE 1-min and 5-min bars, every contract | saved | `option_bars.csv.gz` (main), after the close |
| SPY 0DTE 1-min bars within $5 of SPY, as served each minute (catches Robinhood's later bar revisions) | saved | release `spy_0dte_bars.csv.gz`, every 60 s, a row only when a bar is new or changed |
| Expired contracts' history | partly available | Robinhood still serves 5-min bars for about a week and hourly bars for about a month after expiry, and daily bars for a year. It serves no quotes (bid/ask) after expiry, so quotes exist only if they were saved live |
| Options order book (Level 2 depth) | not available | Robinhood serves depth for stocks and ETFs only |
| Options time and sales (each trade) | not available | only the last trade and cumulative volume; the 5 s sweep shows each change in volume with the bid/ask around it |

## Stocks, ETFs, indexes

| Data | Status | Where, how often |
|---|---|---|
| SPY quote: bid, ask, sizes, last trade, venue times | saved | release `spy_0dte_equity.csv.gz`, every 5 s |
| QQQ, IWM, DIA, VXX, UVXY, TLT, GLD, XLF, XLK, XLE, NVDA, AAPL, MSFT, AMZN, META, GOOGL, TSLA, AVGO quotes | saved | release `index_equity.csv.gz`, every 15 s |
| SPY, QQQ, IWM Level 2 price book | saved | release `spy_book.csv.gz`, every 15 s (any symbol Robinhood refuses is dropped and logged) |
| VIX, SPX, NDX, RUT, XSP index values | saved | release `index.csv.gz`, every 15 s |
| VIX1D, VIX9D, VIX3M | not available | Robinhood answers 404 for these indexes |
| SPY 1-min bars | saved | `spy_1m.csv` (main) every minute; every version of a bar with its fetch time in `spy_1m_seen.csv`; also release `bars.csv.gz` |
| SPY 15-second bars | saved | release `bars.csv.gz`, every 60 s (Robinhood serves the last hour) |
| QQQ, IWM 1-min bars | saved | release `bars.csv.gz` every 60 s, and `QQQ_1m.csv`, `IWM_1m.csv` after the close |
| VIX, SPX 1-min bars | saved | `VIX_1m.csv`, `SPX_1m.csv` (main), after the close |
| Fundamentals (market cap, volume, average volume, 52-week range, P/E, ...) | saved | `fundamentals.csv` (main), after the close |
| Market hours, half days | saved | used to set each day's close; in `started_*.txt` |

## Not collected

| Data | Why |
|---|---|
| Account, positions, orders, bank, tax lots, P&L | account data, never written to this public repo |
| Analyst ratings, earnings calendar and results, financials, SEC filings, politician trades, watchlists, scanner, Legend charts | reachable through the Robinhood connector, not the collector's read-only API client, and not market data for SPY options |
| Crypto | disabled for this desk |

## Rate limits

Every request is logged in release `requests.csv.gz` (time, latency, HTTP status, stream). On 2026-12-31 about 3 requests a second
(five parallel jobs) drew no throttling at all. Each stream keeps a minimum gap between its requests. A 429 pauses that stream and
every lower-priority stream, so the 0DTE sweep keeps first claim. GitHub Actions minutes are free for a public repository.
