#!/usr/bin/env python3
"""SPY 0DTE market-data collector (Robinhood, read-only). Writes everything for trading day D to data/D/ and pushes it to main.

During the session (one tick ~5 s after every minute):
  spy_1m.csv          SPY 1-minute bars (merged every tick)
  ticks.csv           bid/ask/size/mark/volume/OI/last trade/IV/delta of every 0DTE contract within +/-$15 of SPY, every minute
  chain_1m/<HHMM>.csv.gz  EVERY 0DTE contract every minute, all quote fields (greeks, volume, OI, last trade, high/low); one
                      gzipped part per push (~30 min) so nothing is rewritten and a killed job loses at most one part
  intraday_quotes.csv full-chain snapshot (bid/ask/sizes/mark/IV/greeks/OI/volume) every 15 min, 09:45-15:45 ET
  streams/            full-rate quote streams (collector/streams.py): every SPY 0DTE contract every 5 s with all of Robinhood's
                      fields, the SPY/QQQ/IWM Level 2 book, index values, the next SPY expiry, SPXW 0DTE, QQQ/IWM and every later SPY
                      expiration. The quote files go to the GitHub release data-<day> (collector/release.py); the per-sweep logs
                      (<stream>_sweeps.csv), status.json and, after the close, manifest.json are committed here
After the close (+12 min):
  option_bars.csv.gz  1-minute and 5-minute bars (with volume) of every listed 0DTE contract
  quotes.csv          end-of-day quote snapshot of every 0DTE contract (all fields)
  QQQ_1m.csv, IWM_1m.csv, VIX_1m.csv, SPX_1m.csv (index bars best effort)
  next_expiry_<date>_quotes.csv  next expiry, strikes within +/-$15 of spot
  SPY_quote.json, SPY_book.json
  collector.log       what happened

GitHub-hosted jobs may run at most 6 hours, so the day is two jobs (see .github/workflows/collect.yml):
  python collector/collect.py --part am   # waits for 09:29 ET, ticks until 12:45 ET
  python collector/collect.py --part pm   # ticks from 12:45 ET to the close, then the after-close capture
  python collector/collect.py --part capture [--day D]   # only the after-close capture, now
"""
import argparse, collections, csv, gzip, io, json, os, subprocess, sys, threading, time, traceback
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent; ROOT = HERE.parent
sys.path.insert(0, str(HERE))
ET = ZoneInfo("America/New_York")
BAND = 15.0
SNAPS = tuple(f"{h:02d}:{m:02d}" for h in range(9, 16) for m in (0, 15, 30, 45) if "09:45" <= f"{h:02d}:{m:02d}" <= "15:45")
HANDOFF = "12:45"
# A part may only START inside its window. GitHub's cron has fired up to ~20 h late, e.g. Thursday's 09:00 run at 02:00 Friday:
# an AM part started then sat waiting for the open and was killed by the job time limit at 07:00, its PM part was killed at noon,
# and their started_* markers made the real 09:00 run skip the whole day (Dec 11, 2026: no data). Too early -> exit, no marker.
AM_EARLIEST = "07:30"   # the AM job (360 min) started now still reaches the 12:45 handoff
PM_EARLIEST = "11:30"   # the PM job (300 min) started now still reaches the after-close capture (16:12)
TICK_COLS = ["snap_utc", "id", "strike", "type", "bid", "ask", "bid_size", "ask_size", "mark", "volume", "open_interest",
             "last_trade_price", "last_trade_size", "iv", "delta"]
SNAP_COLS = ["snap_utc", "strike", "type", "bid", "ask", "bid_size", "ask_size", "mark", "iv", "delta", "gamma", "theta", "vega", "open_interest", "volume",
             "last_trade_price", "last_trade_size", "high", "low", "prev_close"]
BAR_COLS = ["ts", "open", "high", "low", "close", "volume"]


def f(x):
    try: return float(x)
    except (TypeError, ValueError): return 0.0
def utc(ts): return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def hm(ts): return datetime.fromtimestamp(ts, ET).strftime("%H:%M")


class Day:
    def __init__(self, day):
        self.day = day; self.dir = ROOT / "data" / day; self.dir.mkdir(parents=True, exist_ok=True)

    def at(self, hhmm, sec=0):
        return datetime.fromisoformat(f"{self.day}T{hhmm}:00").replace(tzinfo=ET).timestamp() + sec

    def log(self, msg):
        line = f"{datetime.now(ET).strftime('%H:%M:%S')} {msg}"; print(line, flush=True)
        with open(self.dir / "collector.log", "a", encoding="utf-8") as fh: fh.write(line + "\n")


# ---------- files ----------
def append_csv(path, cols, rows):
    path = Path(path); new = not path.exists() or path.stat().st_size == 0
    path.parent.mkdir(parents=True, exist_ok=True)
    if not new:   # a file started by an older version keeps its own columns
        with open(path, newline="") as fh: cols = next(csv.reader(fh), None) or cols
    with open(path, "a", newline="") as fh:
        w = csv.DictWriter(fh, cols, extrasaction="ignore")
        if new: w.writeheader()
        w.writerows(rows)


def write_csv(path, cols, rows):
    path = Path(path)
    with (gzip.open(path, "wt", newline="") if path.suffix == ".gz" else open(path, "w", newline="")) as fh:
        w = csv.DictWriter(fh, cols, extrasaction="ignore"); w.writeheader(); w.writerows(rows)
    return len(rows)


def on_day(bars, day):
    return [b for b in bars if datetime.fromisoformat(b["ts"].replace("Z", "+00:00")).astimezone(ET).strftime("%Y-%m-%d") == day]


SEEN_COLS = ["fetched_utc"] + BAR_COLS


def merge_bars(path, bars):
    """Merge regular-session bars into a ts,open,high,low,close,volume CSV (keeps earlier rows; a newer version of a bar replaces it).
    Every version of every bar is also appended, with the time it was fetched, to <name>_seen.csv next to it, so a replay can rebuild
    exactly what was known at any moment (Robinhood sometimes rewrites an old minute bar hours later)."""
    rows = {r["ts"]: r for r in csv.DictReader(open(path))} if Path(path).exists() else {}
    seen, now = [], utc(time.time())
    for b in bars:
        if b["interpolated"] or b["session"] != "reg" or b["volume"] <= 0 or min(b["open"], b["high"], b["low"], b["close"]) <= 0: continue
        new = {k: b[k] for k in BAR_COLS}; old = rows.get(b["ts"])
        if old is None or any(abs(float(old[k]) - float(new[k])) > 1e-9 for k in BAR_COLS[1:]): seen.append(dict(new, fetched_utc=now))
        rows[b["ts"]] = new
    write_csv(path, BAR_COLS, [rows[k] for k in sorted(rows)])
    if seen:
        try: append_csv(Path(path).with_name(Path(path).stem + "_seen.csv"), SEEN_COLS, seen)
        except Exception as e: print(f"could not write first-seen bars: {e}", file=sys.stderr, flush=True)
    return len(rows)


def iid_of(q): return q.get("instrument_id") or q.get("instrument", "").rstrip("/").split("/")[-1]


# ---------- git ----------
def git(*a, check=True):
    r = subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True)
    if check and r.returncode: raise RuntimeError(f"git {' '.join(a)}: {r.stderr.strip() or r.stdout.strip()}")
    return r.stdout.strip()


def seal_chain(D):
    """Gzip the running full-chain file into an immutable part chain_1m/<HHMM>.csv.gz (the raw file is never committed)."""
    raw = D.dir / "chain_1m.csv"
    if not raw.exists() or raw.stat().st_size == 0: return
    part = D.dir / "chain_1m" / f"{datetime.now(ET).strftime('%H%M%S')}.csv.gz"; part.parent.mkdir(exist_ok=True)
    with open(raw, "rb") as src, gzip.open(part, "wb") as dst: dst.write(src.read())
    raw.unlink()


GIT_LOCK = threading.Lock()   # the main push and the live-branch publish never touch git at the same time
LIVE_MIN = 15                  # minutes of ticks kept on the live branch
RECENT = collections.deque()   # (snap_ts, rows) of the last LIVE_MIN minutes
LIVE_BUSY = threading.Event()
LIVE_HUB = [None]              # the running streams.Hub, so the live branch can carry the latest full 0DTE sweep


def git_in(args, data):
    r = subprocess.run(["git", *args], cwd=ROOT, input=data, capture_output=True, text=True)
    if r.returncode: raise RuntimeError(f"git {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout.strip()


def _force_commit(files, branch, msg):
    """Force-push a one-commit branch holding `files` [(name, text)]. Git plumbing only: work tree, index and main untouched."""
    ent = [f"100644 blob {git_in(['hash-object', '-w', '--stdin'], text)}\t{name}" for name, text in files]
    tree = git_in(["mktree"], "\n".join(ent) + "\n")
    env = dict(os.environ, GIT_AUTHOR_NAME="collector", GIT_AUTHOR_EMAIL="collector@users.noreply.github.com",
               GIT_COMMITTER_NAME="collector", GIT_COMMITTER_EMAIL="collector@users.noreply.github.com")
    c = subprocess.run(["git", "commit-tree", tree, "-m", msg], cwd=ROOT, env=env, capture_output=True, text=True)
    if c.returncode: raise RuntimeError(c.stderr.strip())
    r = subprocess.run(["git", "push", "-q", "-f", "origin", f"{c.stdout.strip()}:refs/heads/{branch}"], cwd=ROOT, capture_output=True, text=True, timeout=50)
    if r.returncode: raise RuntimeError(r.stderr.strip())


def publish_live(D):
    """Force-push a one-commit branch 'live' with today's SPY 1-min bars and the last LIVE_MIN minutes of ticks, every minute, so
    downstream jobs can read the session in near real time (main is only pushed every 30 min). Then, separately so the paper
    runner's 'live' fetch stays small, the branch 'live-chain' with chain.csv: the latest full sweep of every 0DTE contract with
    all of Robinhood's fields (streams.py). Best effort: a failure is logged and the next minute tries again."""
    if LIVE_BUSY.is_set() or not GIT_LOCK.acquire(blocking=False): return
    LIVE_BUSY.set()
    try:
        buf = io.StringIO(); w = csv.DictWriter(buf, TICK_COLS, extrasaction="ignore"); w.writeheader()
        for _, rows in list(RECENT): w.writerows(rows)
        spy = (D.dir / "spy_1m.csv").read_text() if (D.dir / "spy_1m.csv").exists() else ",".join(BAR_COLS) + "\n"
        meta = json.dumps(dict(day=D.day, published_utc=utc(time.time()), minutes=len(RECENT))) + "\n"
        _force_commit([("day.json", meta), ("spy_1m.csv", spy), ("ticks.csv", buf.getvalue())], "live", f"live {D.day} {hm(time.time())}")
        hub = LIVE_HUB[0]; last = getattr(hub.streams[0], "latest", None) if hub and hub.streams else None
        if last:
            cb = io.StringIO(); cw = csv.DictWriter(cb, list(last[0]), extrasaction="ignore"); cw.writeheader(); cw.writerows(last)
            _force_commit([("day.json", meta), ("chain.csv", cb.getvalue())], "live-chain", f"live chain {D.day} {hm(time.time())}")
    except Exception as e:
        D.log(f"live publish failed {hm(time.time())}: {e}")
    finally:
        GIT_LOCK.release(); LIVE_BUSY.clear()


def push(D, msg):
    with GIT_LOCK: _push(D, msg)


def _push(D, msg):
    try: seal_chain(D)
    except Exception as e: D.log(f"chain part failed: {e}")
    git("add", "--", str(D.dir.relative_to(ROOT)))
    if not git("diff", "--cached", "--name-only"): return
    ident = ["-c", "user.name=collector", "-c", "user.email=collector@users.noreply.github.com"]
    git(*ident, "commit", "-q", "-m", msg)
    for k in range(4):
        try:   # the rebase needs an identity too once someone else has pushed to main (a merged PR during the session)
            git(*ident, "pull", "-q", "--rebase", "origin", "main"); git("push", "-q", "origin", "HEAD:main"); return
        except Exception as e:
            D.log(f"push attempt {k + 1} failed: {e}"); git("rebase", "--abort", check=False); time.sleep(10 * (k + 1))
    D.log(f"PUSH FAILED for '{msg}' (kept locally; the next push carries it)")


def on_origin(path):
    git("fetch", "-q", "origin", "main")
    return bool(git("ls-tree", "origin/main", path, check=False))


# ---------- session ----------
def hours(rh, day):
    """(open?, close 'HH:MM' ET). Half days close at 13:00."""
    try:
        h = rh.get(f"/markets/XNYS/hours/{day}/")
        if not h.get("is_open"): return False, None
        c = h.get("closes_at")
        return True, datetime.fromisoformat(c.replace("Z", "+00:00")).astimezone(ET).strftime("%H:%M") if c else "16:00"
    except Exception:
        return True, "16:00"


def sleep_until(ts):
    while (d := ts - time.time()) > 0: time.sleep(min(d, 30))


UPLOADED = set()


def upload_parts(D, parts):
    """Send sealed stream parts to the day's release. A failure is logged; the parts stay on disk and the next call retries them."""
    import release
    todo = [Path(p) for p in sorted({str(x) for x in parts} | {str(q) for q in (D.dir / "streams").glob("*/[0-9]*.csv.gz")}) if str(p) not in UPLOADED]
    if not todo: return
    try:
        asset = release.upload(D.day, todo); UPLOADED.update(str(p) for p in todo)
        hub = LIVE_HUB[0]; rows = hub.part_rows if hub else {}
        append_csv(D.dir / "streams" / "uploads.csv", ["asset", "stream", "part", "rows", "bytes"],
                   [dict(asset=asset, stream=p.parent.name, part=p.name, rows=rows.get(str(p), ""), bytes=p.stat().st_size) for p in todo])
        for p in todo: p.unlink(missing_ok=True)   # in the release now; frees the runner's disk
    except Exception as e:
        D.log(f"stream upload failed ({len(todo)} parts kept for the next try): {e}")


UPLOAD_LOCK = threading.Lock()


def _upload_bg(D, parts):
    if not UPLOAD_LOCK.acquire(blocking=False): return   # the next flush picks these up
    try: upload_parts(D, parts)
    finally: UPLOAD_LOCK.release()


def start_streams(rh, D):
    if os.environ.get("STREAMS", "on") == "off":   # kill switch: repository variable STREAMS=off leaves only the minute collection
        D.log("streams off (STREAMS=off)"); return None
    try:
        import streams
        hub = streams.Hub(rh, D.day, D.dir, D.log); hub.start(); return hub
    except Exception as e:
        D.log(f"streams not started: {e}"); return None


def stop_streams(D, hub):
    if not hub: return
    try:
        hub.finish()
    except Exception as e:
        D.log(f"streams stop: {e}")
    with UPLOAD_LOCK:
        for k in range(3):
            upload_parts(D, [])
            if not [p for p in (D.dir / "streams").glob("*/[0-9]*.csv.gz") if str(p) not in UPLOADED]: break
            time.sleep(20)


def loop(rh, D, start, stop, keep_streams=False):
    """Tick every minute (5 s after the boundary) from max(start, now) to stop; push every 30 min and at the end. The full-rate
    streams run beside the minute ticks in threads and are sealed + uploaded every 5 min."""
    insts = rh.option_instruments(D.day)
    if not insts: D.log("no 0DTE contracts listed today"); return
    sleep_until(D.at(start, -60))   # streams start a minute before the first tick
    hub = start_streams(rh, D); LIVE_HUB[0] = hub; last_part = time.time()
    key = {i["id"]: (i["type"], i["strike"]) for i in insts}
    D.log(f"{len(insts)} 0DTE contracts; ticking {start}-{stop} ET")
    snaps = {s for s in SNAPS if D.at(s) < time.time()}; t = max(D.at(start, 5), time.time()); last_push = time.time(); errors = 0
    while t <= D.at(stop, 5):
        sleep_until(t)
        try:
            _, bars = rh.spy_1m(); merge_bars(D.dir / "spy_1m.csv", on_day(bars, D.day))
            spy = f(rh.quote("SPY").get("last_trade_price")) or (bars[-1]["close"] if bars else 0)
            ids = [i for i, (_, k) in key.items() if abs(k - spy) <= BAND]; W = time.time(); rows = []
            for q in rh.option_quotes(ids):
                i = iid_of(q)
                if i not in key: continue
                tp, k = key[i]
                rows.append(dict(snap_utc=utc(W), id=i, strike=f"{k:g}", type=tp, bid=f(q.get("bid_price")), ask=f(q.get("ask_price")),
                                 bid_size=q.get("bid_size", ""), ask_size=q.get("ask_size", ""), mark=q.get("mark_price", ""),
                                 volume=q.get("volume", ""), open_interest=q.get("open_interest", ""), last_trade_price=q.get("last_trade_price", ""),
                                 last_trade_size=q.get("last_trade_size", ""), iv=q.get("implied_volatility") or "", delta=q.get("delta") or ""))
            append_csv(D.dir / "ticks.csv", TICK_COLS, rows)
            try:
                RECENT.append((W, rows))
                while RECENT and RECENT[0][0] < W - LIVE_MIN * 60: RECENT.popleft()
                threading.Thread(target=publish_live, args=(D,), daemon=True).start()
            except Exception as e: D.log(f"live publish not started: {e}")
            try: append_csv(D.dir / "chain_1m.csv", SNAP_COLS, chain_rows(rh, key))   # every contract, every minute
            except Exception as e: D.log(f"chain {hm(time.time())} failed: {e}")
            for s in SNAPS:
                if s not in snaps and hm(time.time()) >= s:
                    snaps.add(s); D.log(f"snapshot {s}: {snapshot(rh, D, key)} contracts")
        except Exception as e:
            errors += 1; D.log(f"tick error {hm(time.time())}: {e}")
            if errors > 60: D.log("too many errors, stopping the loop early"); break
        if hub and time.time() - last_part > 300:
            try: threading.Thread(target=_upload_bg, args=(D, hub.flush()), daemon=True).start()
            except Exception as e: D.log(f"stream flush failed: {e}")
            last_part = time.time()
        if time.time() - last_push > 1800:
            try:
                import check
                r = check.run(D.day, upto=hm(time.time() - 120))
                if r["gaps"]: D.log(f"completeness {r['verdict']}: " + " | ".join(r["gaps"])[:600])
            except Exception as e: D.log(f"completeness check failed to run: {e}")
            push(D, f"SPY 0DTE data {D.day} {hm(time.time())}"); last_push = time.time()
        t = (int(time.time() // 60) + 1) * 60 + 5
    D.log(f"loop done at {hm(time.time())} ({errors} tick errors)")
    if keep_streams: push(D, f"SPY 0DTE data {D.day} {hm(time.time())}"); return hub   # SPY/QQQ/IWM options trade until 16:15
    stop_streams(D, hub); LIVE_HUB[0] = None
    push(D, f"SPY 0DTE data {D.day} {hm(time.time())}")


def snapshot(rh, D, key):
    rows = chain_rows(rh, key); append_csv(D.dir / "intraday_quotes.csv", SNAP_COLS, rows); return len(rows)


def chain_rows(rh, key):
    W = time.time(); rows = []
    for q in rh.option_quotes(list(key)):
        i = iid_of(q)
        if i not in key: continue
        tp, k = key[i]
        rows.append(dict(snap_utc=utc(W), strike=f"{k:g}", type=tp, bid=q.get("bid_price"), ask=q.get("ask_price"), bid_size=q.get("bid_size"),
                         ask_size=q.get("ask_size"), mark=q.get("mark_price"), iv=q.get("implied_volatility"), delta=q.get("delta"), gamma=q.get("gamma"),
                         theta=q.get("theta"), vega=q.get("vega"), open_interest=q.get("open_interest"), volume=q.get("volume"),
                         last_trade_price=q.get("last_trade_price"), last_trade_size=q.get("last_trade_size"), high=q.get("high_price"),
                         low=q.get("low_price"), prev_close=q.get("previous_close_price")))
    return rows


# ---------- after the close ----------
def capture(rh, D):
    from rh import SPY_CHAIN
    day, out = D.day, D.dir; res = {}

    def step(name, fn):
        try: res[name] = fn(); D.log(f"capture {name}: {res[name]}")
        except Exception as e: res[name] = f"FAILED: {e}"; D.log(f"capture {name} FAILED: {e}")

    insts = rh.option_instruments(day); D.log(f"capture: {len(insts)} 0DTE contracts listed for {day}")

    def option_bars():
        rows, used = {}, {}
        for i in insts:
            for iv in ("minute", "5minute"):
                try: bars = rh.option_bars(i["id"], iv)
                except Exception: used[iv + " errors"] = used.get(iv + " errors", 0) + 1; continue
                used[iv] = used.get(iv, 0) + 1
                for b in on_day(bars, day):
                    rows[(i["strike"], i["type"], iv, b["ts"])] = dict(day=day, strike=f"{i['strike']:g}", type=i["type"], interval=iv, ts=b["ts"],
                                                                       open=b["open"], high=b["high"], low=b["low"], close=b["close"], interpolated=int(b["interpolated"]),
                                                                       volume=b["volume"])
        n = write_csv(out / "option_bars.csv.gz", ["day", "strike", "type", "interval", "ts", "open", "high", "low", "close", "interpolated", "volume"],
                      [rows[k] for k in sorted(rows)])
        return f"{n} rows ({used})"
    step("option_bars", option_bars)

    def quotes():
        snap = utc(time.time()); key = {i["id"]: i for i in insts}; rows = []
        for q in rh.option_quotes(list(key)):
            i = key.get(iid_of(q))
            if not i: continue
            rows.append(dict(day=day, snap_utc=snap, strike=f"{i['strike']:g}", type=i["type"], bid=q.get("bid_price"), ask=q.get("ask_price"),
                             mark=q.get("mark_price"), iv=q.get("implied_volatility") or "", delta=q.get("delta") or "",
                             open_interest=q.get("open_interest"), volume=q.get("volume"), bid_size=q.get("bid_size"), ask_size=q.get("ask_size"),
                             last_trade_price=q.get("last_trade_price"), last_trade_size=q.get("last_trade_size"), high=q.get("high_price"),
                             low=q.get("low_price"), prev_close=q.get("previous_close_price"), gamma=q.get("gamma"), theta=q.get("theta"), vega=q.get("vega")))
        rows.sort(key=lambda r: (float(r["strike"]), r["type"]))
        return write_csv(out / "quotes.csv", ["day", "snap_utc", "strike", "type", "bid", "ask", "mark", "iv", "delta", "open_interest", "volume", "bid_size",
                                              "ask_size", "last_trade_price", "last_trade_size", "high", "low", "prev_close", "gamma", "theta", "vega"], rows)
    step("quotes", quotes)

    def spy():
        src, bars = rh.spy_1m(); n = merge_bars(out / "spy_1m.csv", on_day(bars, day)); return f"{n} bars ({src})"
    step("spy_1m", spy)

    for sym in ("QQQ", "IWM"):
        step(f"{sym}_1m", lambda sym=sym: write_csv(out / f"{sym}_1m.csv", BAR_COLS, [b for b in on_day(rh.spy_1m(sym)[1], day) if b["session"] == "reg"]))
    for sym in ("VIX", "SPX"):
        def ix(sym=sym):
            iv, bars = rh.index_bars(sym, day)
            if iv != "minute": return f"only {iv} bars offered; skipped"
            return write_csv(out / f"{sym}_1m.csv", ["ts", "open", "high", "low", "close", "interpolated"],
                             [dict(b, interpolated=str(b["interpolated"]).lower()) for b in on_day(bars, day)])
        step(f"{sym}_1m", ix)

    def next_expiry():
        spot = f(rh.quote("SPY")["last_trade_price"]); chain = rh.get(f"/options/chains/{SPY_CHAIN}/")
        exps = sorted(e for e in chain.get("expiration_dates", []) if e > day)
        if not exps: return "no later expiry listed"
        nx = exps[0]; key = {i["id"]: i for i in rh.option_instruments(nx) if abs(i["strike"] - spot) <= 15}; rows = []
        for q in rh.option_quotes(list(key)):
            i = key.get(iid_of(q))
            if not i: continue
            rows.append(dict(strike=f"{i['strike']:g}", type=i["type"], bid=q.get("bid_price"), bid_size=q.get("bid_size"), ask=q.get("ask_price"),
                             ask_size=q.get("ask_size"), mark=q.get("mark_price"), iv=q.get("implied_volatility"), delta=q.get("delta"), gamma=q.get("gamma"),
                             theta=q.get("theta"), vega=q.get("vega"), rho=q.get("rho"), open_interest=q.get("open_interest"), volume=q.get("volume"),
                             prev_close=q.get("previous_close_price"), updated_at=q.get("updated_at")))
        rows.sort(key=lambda r: (float(r["strike"]), r["type"]))
        return write_csv(out / f"next_expiry_{nx}_quotes.csv", list(rows[0]) if rows else ["strike"], rows)
    step("next_expiry", next_expiry)

    def spy_quote():
        q = rh.quote("SPY")
        o = dict(symbol="SPY", day=day, previous_close=f(q.get("previous_close")), previous_close_date=q.get("previous_close_date"),
                 last_trade_price=f(q.get("last_trade_price")), last_extended_hours_trade_price=f(q.get("last_extended_hours_trade_price")),
                 bid=f(q.get("bid_price")), ask=f(q.get("ask_price")), snap_utc=utc(time.time()))
        rows = list(csv.DictReader(open(out / "spy_1m.csv"))) if (out / "spy_1m.csv").exists() else []
        if rows:
            o.update(open=f(rows[0]["open"]), high=max(f(r["high"]) for r in rows), low=min(f(r["low"]) for r in rows), close=f(rows[-1]["close"]),
                     volume=sum(f(r["volume"]) for r in rows), volume_note=f"sum of regular-session 1m bars ({len(rows)})")
        (out / "SPY_quote.json").write_text(json.dumps(o)); return "ok"
    step("spy_quote", spy_quote)
    step("spy_book", lambda: ((out / "SPY_book.json").write_text(json.dumps(rh.price_book("SPY"))), "ok")[1])

    def fundamentals():   # daily: market cap, volume, average volume, 52-week range, P/E, ... of the stream's equity list
        from streams import EQUITIES
        j = rh.get("/fundamentals/", {"symbols": ",".join(EQUITIES)}); rows = [dict(symbol=s, **(r or {})) for s, r in zip(EQUITIES, j.get("results", []))]
        cols = []
        for r in rows: cols += [c for c in r if c not in cols]
        return write_csv(out / "fundamentals.csv", cols, rows)
    step("fundamentals", fundamentals)
    (out / "capture_done.txt").write_text(json.dumps(res, indent=1) + "\n")
    return res


def finish_day(D):
    """After the streams stop: completeness check, push. (The parts stay as tars in the release: a day is several GB, too big to
    re-join on a runner; `python collector/release.py consolidate <day>` can join a small day.)"""
    try:
        import check
        rep = check.run(D.day); D.log(f"completeness: {rep['verdict']}")
    except Exception as e:
        D.log(f"completeness check failed to run: {e}")
    push(D, f"SPY 0DTE data {D.day} streams + completeness")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--part", choices=["am", "pm", "capture"], required=True); ap.add_argument("--day"); a = ap.parse_args()
    now = datetime.now(ET); day = a.day or now.strftime("%Y-%m-%d")
    if now.weekday() >= 5 and not a.day: print("weekend"); return
    git("pull", "-q", "--rebase", "origin", "main", check=False)   # start from the latest main (earlier jobs pushed today's files)
    D = Day(day); marker = f"data/{day}/started_{a.part}.txt"
    if a.part != "capture":
        earliest = AM_EARLIEST if a.part == "am" else PM_EARLIEST
        if now.strftime("%H:%M") < earliest:
            print(f"{a.part} started at {now.strftime('%H:%M')} ET, before {earliest} (a late or early trigger): it would be killed by the "
                  f"job time limit before it finished, so it exits without a start marker and leaves the day to the on-time run"); return
        if on_origin(f"data/{day}/capture_done.txt"):
            print(f"{day} is already captured: nothing to do"); return
    if a.part == "am" and now.strftime("%H:%M") >= HANDOFF and on_origin(marker) and on_origin(f"data/{day}/started_pm.txt"):
        # The PM part already started once. Hand straight to PM again (it resumes the afternoon and does the capture if it was cut short).
        print(f"{marker} and started_pm.txt are on main: handing to PM")
        if os.environ.get("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a") as fh: fh.write("market_open=true\n")
        return
    if a.part == "am" and on_origin(marker):
        print(f"{marker} exists and it is before the {HANDOFF} handoff; resuming AM collection")
    from rh import RH, AuthError
    try:
        rh = RH(); rh.refresh()
    except AuthError as e:
        D.log(f"ROBINHOOD LOGIN NEEDED: {e}"); (D.dir / "auth_failed.txt").write_text(str(e) + "\n"); push(D, f"SPY 0DTE data {day}: login needed"); sys.exit(2)
    if a.part == "capture":
        capture(rh, D); push(D, f"SPY 0DTE data {day} capture"); finish_day(D); return
    is_open, close = hours(rh, day)
    if not is_open: print("market closed today"); return
    (D.dir / f"started_{a.part}.txt").write_text(f"{datetime.now(ET).strftime('%H:%M:%S')} ET, close {close}\n"); push(D, f"SPY 0DTE data {day} {a.part} start")
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as fh: fh.write("market_open=true\n")
    if a.part == "am":
        loop(rh, D, "09:30", min(HANDOFF, close)); return
    hub = loop(rh, D, HANDOFF, close, keep_streams=True) if close > HANDOFF else None
    cm = int(close[:2]) * 60 + int(close[3:]) + 12
    sleep_until(D.at(f"{cm // 60:02d}:{cm % 60:02d}"))
    capture(rh, D); push(D, f"SPY 0DTE data {day} capture")
    sleep_until(D.at(f"{(cm + 4) // 60:02d}:{(cm + 4) % 60:02d}"))   # streams run to close + 16 min (ETF options trade to 16:15)
    stop_streams(D, hub); LIVE_HUB[0] = None
    finish_day(D)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as e:
        print(f"COLLECTOR CRASHED: {e}\n{traceback.format_exc()}", flush=True); raise
