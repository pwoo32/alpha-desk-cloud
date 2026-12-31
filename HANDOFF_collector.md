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
2. Carry today's rates into streams.py SPEC (see the commit after this note if it exists): spy_0dte 0.5-1 s with parallel batches of
   200, all SPY expirations at gap 0.2 s, index-option and stock chains streams. Write rows straight to gzip instead of buffering
   5 min (memory at these rates). One runner = one IP: today's 35 req/s were spread over ~12 runners; the 429 logic backs off
   low priorities first if one IP gets limited.
3. Extended hours: Robinhood trades SPY etc. 24/5 (equity quotes with bounds=24_5). Options only 09:30-16:15. Add a job chain that
   re-dispatches itself (workflow_dispatch from the job, GitHub cron runs hours late): 16:16-20:00, 20:00-02:00, 02:00-08:00,
   08:00-09:29 for equity quotes + SPY book (fast.py ext is the working prototype). Add those hours to check.py.
4. Delete the trial files before opening the PR: collector/wide.py, collector/fast.py (or keep ext as a part), collector/fold_trial_day.py,
   .github/workflows/{wide,wide-index,wide-spy0b,fast}.yml. Delete branches wide-data/* after the fold job's manifest is verified.
5. Open ONE PR to main for Philip (PR body must start with the attribution lines in the project instructions), merge before Jan 4 09:00 ET.
6. Monday: run Actions > collect > Run workflow (selftest) before the open; after the close read data/2026-01-04/completeness.md.
