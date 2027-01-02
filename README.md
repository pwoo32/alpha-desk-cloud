# SPY options market-data collector

Collects Robinhood market data every trading day on GitHub Actions: every SPY 0DTE option contract every 5 seconds with all of
Robinhood's fields, the SPY Level 2 book, index values, every other SPY expiration, SPXW 0DTE, QQQ and IWM options, and bars.
**[DATA.md](DATA.md) lists every data type Robinhood serves, what is saved, how often and where.**
Read-only: the client refuses every request except GET and the OAuth token refresh, and there is no order code here.

| ET | What |
|---|---|
| 09:29 to 16:16 | full-rate streams (collector/streams.py), in threads of the same process: quotes to the release `data-<day>`, sweep logs to `data/<day>/streams/` |
| 09:30 to close | every minute: SPY 1-min bars (`spy_1m.csv`, every version in `spy_1m_seen.csv`), every 0DTE contract within ±$15 (`ticks.csv`), every 0DTE contract (`chain_1m/`), the `live` branch (`spy_1m.csv`, `ticks.csv`) and `live-chain` (`chain.csv`: the latest full 0DTE sweep) |
| 09:45 ... 15:45 | full-chain snapshot every 15 min (`intraday_quotes.csv`) |
| close + 12 min | 1-min and 5-min bars of every 0DTE contract (`option_bars.csv.gz`), end-of-day quotes (`quotes.csv`), QQQ/IWM/VIX/SPX 1-min, next expiry quotes, SPY quote and book, fundamentals |
| close + 16 min | streams stop; each stream's parts are joined into one release file (`data/<day>/streams/manifest.json`); completeness check |

**Completeness:** `python collector/check.py <day>` compares what was saved with what should have been, by minute, contract and
sweep, and writes `data/<day>/completeness.md`. The collector runs it at every 30-minute push and after the close; the watch job
fails (GitHub emails the owner) when it finds a gap, and so does the pm job after the close.

The workflow (`.github/workflows/collect.yml`) runs as two jobs because a hosted job may run at most 6 hours (hand-off at 12:45 ET).
The Robinhood OAuth token is never stored in this repo: it is kept encrypted in a separate private repo (`collector/state.py`), reached with the deploy key in the secret `STATE_DEPLOY_KEY`; the encryption key is the secret `RH_TOKEN_KEY`. All streams share the one login (one refresh at a time).
Manual runs: Actions > collect > Run workflow (`day`, `capture`, `selftest`). Repository variable `STREAMS=off` turns the streams off.

Not investment advice. Data is as returned by Robinhood's undocumented API, with no guarantee of completeness.
