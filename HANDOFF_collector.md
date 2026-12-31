# Collector hand-off (written 2026-12-31 ~14:00 ET by the "Collect every SPY 0DTE option quote" thread)

Repo: pwoo32/alpha-desk-cloud (PUBLIC: no strategies, account data or credentials in it). Branch: claude/project-thread-gaive7.
Everything below runs on GitHub Actions by itself; nothing needs a Claude session.

## Running today (Dec 31), read-only, beside the untouched main collector
- trial-fast workflow (.github/workflows/fast.yml, collector/fast.py): SPY 0DTE all 650 contracts + SPY quote + SPY L2 book, ramped
  3 s -> 0.5 s sweeps (0.5 s since 13:11 ET, zero 429s); every SPY expiration (13,356 contracts) every ~17 s; index option chains
  SPX/SPXW/XSP/NDX/RUT/VIX all expirations (73.5k contracts) every ~94 s; 19 stocks/ETFs all expirations (74k contracts) every ~116 s;
  QQQ/IWM all expirations. Files: release data-2026-12-31, assets <worker>__<HHMMSS>.tar (csv.gz inside, incl. request log + log).
  Job "ext": 16:00-20:00 ET after-hours equity quotes (28 symbols) every 1 s, SPY book every 2 s.
  Job "fold": at 16:25 ET folds the earlier trial branches wide-data/* into release files spy_0dte.csv.gz etc. + pushes
  data/2026-12-31/streams/manifest.json and spy_0dte_sweeps.csv back to the branch.
- wide-capture, wide-capture-spy0b, wide-capture-index (collector/wide.py): the first trial (09:53 ET on), 10 s / 5 s 0DTE etc.
  Data on branches wide-data/<worker>; the fold job above moves it to the release.
- Rate measured: about 35 requests/s in total across separate runners, NO 429 all day. Main collector: 0 tick errors.
  At 0.5 s polling, Robinhood's updated_at changed on 29% of polls per contract (a fresh quote every ~1.7 s on average per contract).
- Size: ~3.7 GB of release assets by 13:50 ET. Releases have no total cap documented; each asset < 2 GiB; <= 1000 assets per release.

## The single collector for Monday Jan 4 (on the branch, not merged)
collector/streams.py (streams as threads inside collect.py), collector/release.py (daily release storage + consolidate),
collector/check.py (completeness by minute/contract/sweep; pm job fails on a gap; watch.py fails on a gap), DATA.md (every data type),
rh.py clone() + shared refresh lock, live-chain branch for the full latest 0DTE sweep (live branch unchanged for the paper runner).
Agreed with the "Get ready for live Robinhood trading" thread: ticks.csv, spy_1m.csv, spy_1m_seen.csv, chain_1m/, quotes.csv,
option_bars.csv.gz, intraday_quotes.csv, capture_done.txt stay in git at the same paths; integration dispatch stays before the
strict check.

## Remaining steps (in order)
1. After PR 9 (claude/first-seen-bars) merges tonight: rebase/merge main into the branch.
2. DONE (commit "Carry Dec 31's rates..."): streams.py at Dec 31's rates (0DTE 0.5 s parallel, all chains back to back), streaming
   gzip writes, one tar per 5 min in the release + uploads.csv. Tested against a mock (0DTE 120 sweeps/min, ~170 MB RAM).
   Risk to watch Monday: one runner = one IP; Dec 31's 35 req/s were spread over ~12 runners. 429s back off low priorities first.
3. DONE: collector/extended.py + collect.yml part=ext: after hours 16:16-20:00, overnight 20:00-04:00, premarket 07:00-09:15,
   self-dispatching chain started by the pm job and a Sunday 20:00 cron. Not yet in check.py (TODO: add ext hours to the check).
4. Delete the trial files before opening the PR: collector/wide.py, collector/fold_trial_day.py (fast.py became extended.py: keep),
   .github/workflows/{wide,wide-index,wide-spy0b,fast}.yml. Delete branches wide-data/* after the fold job's manifest is verified.
5. Open ONE PR to main for Philip (PR body must start with the attribution lines in the project instructions), merge before Jan 4 09:00 ET.
6. Monday: run Actions > collect > Run workflow (selftest) before the open; after the close read data/2026-01-04/completeness.md.
