#!/usr/bin/env python3
"""Outside the regular session (read-only): Robinhood's extended and 24-hour equity sessions, so prices are saved every second of
every hour Robinhood serves changing prices. Options only trade 09:30-16:15 ET, so these hours carry equity quotes, the SPY book
and index values:

  after hours   16:16-20:00 ET    EXT quotes (24_5 bounds) every 1 s, SPY book every 2 s, index values every 10 s
  overnight     20:00-04:00 ET    the same (Robinhood 24 Hour Market, Sunday to Thursday nights before a trading day)
  premarket     07:00-09:15 ET    the same (then the day run, queued behind it in the robinhood group, starts and takes over)

`python collector/extended.py next` runs the window it is in (or sleeps until the next one if that starts within 5 h), at most
5 h 45 min, then dispatches collect.yml part=ext again (GitHub's cron runs hours late, so each job starts the next). It never
refreshes the Robinhood token (the day job owns that): on a 401 it re-reads the token the day job saved.
Files: release data-<session day> as ext__<HHMMSS>.tar (equity, book, index, requests, log).
(It lives in its own job, not in collect.py's process, because the day job owns the token and the 6 h job limit.)

The ramp tools used to measure Robinhood's limits on 2026-12-31 are kept below: `fast0` (0DTE sweeps 3 s -> 0.5 s) and `chains`.
"""
import argparse, csv, gzip, io, json, os, subprocess, sys, tarfile, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import requests

HERE = Path(__file__).resolve().parent; sys.path.insert(0, str(HERE))
from rh import API, SPY_CHAIN, ReadOnlySession, TOKEN_FILE

T0 = time.time()   # process start: the waiting counts toward the job's 6 h limit
ET = ZoneInfo("America/New_York"); OUT = Path(os.environ.get("FAST_OUT", "/tmp/fast"))
LEVELS = [3, 2, 1.5, 1, 0.75, 0.5]


def now_utc(t=None): return datetime.fromtimestamp(time.time() if t is None else t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
def flat(v): return json.dumps(v) if isinstance(v, (dict, list)) else v


class W:
    def __init__(self, name, day):
        self.name, self.day = name, day; self.dir = OUT / name; self.dir.mkdir(parents=True, exist_ok=True)
        self.tok = json.loads(Path(TOKEN_FILE).read_text()); self.local = threading.local()
        self.lock = threading.Lock(); self.buf = {}; self.reqs = []; self.n429 = 0; self.pause_until = 0; self.auth_lock = threading.Lock()

    def log(self, m):
        line = f"{datetime.now(ET).strftime('%H:%M:%S')} [{self.name}] {m}"; print(line, flush=True)
        with open(self.dir / "log.txt", "a") as fh: fh.write(line + "\n")

    def sess(self):
        s = getattr(self.local, "s", None)
        if s is None:
            s = self.local.s = ReadOnlySession()
            s.headers.update({"Accept": "application/json", "User-Agent": "0dte-collector/1.0", "X-Robinhood-API-Version": "1.431.4"})
        s.headers["Authorization"] = f"{self.tok['token_type']} {self.tok['access_token']}"
        return s

    def reread_token(self, used):
        with self.auth_lock:
            if self.tok["access_token"] != used: return
            for k in range(30):
                try:
                    import state
                    state.pull(TOKEN_FILE); t = json.loads(Path(TOKEN_FILE).read_text())
                    if t["access_token"] != used: self.tok = t; self.log("401: picked up the main collector's newer token"); return
                except Exception as e: self.log(f"401: token re-read failed: {e}")
                time.sleep(60)
            raise RuntimeError("token stayed invalid 30 min; stopping (never refreshing on purpose)")

    def get(self, path, params=None, kind=""):
        url = path if path.startswith("http") else API + path
        for attempt in range(5):
            while time.time() < self.pause_until: time.sleep(0.5)
            s = self.sess(); used = self.tok["access_token"]; t0 = time.time()
            try:
                r = s.get(url, params=params, timeout=15)
            except requests.RequestException as e:
                self._req(t0, "ERR", kind, str(e)[:60]); time.sleep(1 + attempt); continue
            t1 = time.time(); self._req(t0, r.status_code, kind, r.headers.get("Retry-After", ""), t1)
            if r.status_code == 401: self.reread_token(used); continue
            if r.status_code == 429: self.on429(kind, r); continue
            if r.status_code >= 500: time.sleep(1 + attempt); continue
            if r.status_code >= 400: raise RuntimeError(f"HTTP {r.status_code} {url[:80]}: {r.text[:120]}")
            return t0, t1, r.json()
        raise RuntimeError(f"gave up: {url[:80]}")

    def _req(self, t0, status, kind, note, t1=None):
        with self.lock: self.reqs.append(dict(sent_utc=now_utc(t0), ms=int(((t1 or time.time()) - t0) * 1000), status=status, kind=kind, note=note, rate=getattr(self, "rate", "")))

    def add(self, stem, row):
        with self.lock: self.buf.setdefault(stem, []).append(row)

    def flush(self):
        with self.lock: buf, self.buf = self.buf, {}; reqs, self.reqs = self.reqs, []
        stamp = datetime.now(ET).strftime("%H%M%S"); tp = self.dir / f"{self.name}__{stamp}.tar"
        with tarfile.open(tp, "w") as tar:
            for stem, rows in list(buf.items()) + [("requests", reqs)]:
                if not rows: continue
                cols = []
                for r in rows: cols += [c for c in r if c not in cols]
                b = io.BytesIO()
                with gzip.GzipFile(fileobj=b, mode="wb") as gz:
                    t = io.TextIOWrapper(gz, newline=""); w = csv.DictWriter(t, cols, extrasaction="ignore"); w.writeheader(); w.writerows(rows); t.flush(); t.detach()
                ti = tarfile.TarInfo(f"{self.name}_{stem}/{stamp}.csv.gz"); ti.size = b.tell(); b.seek(0); tar.addfile(ti, b)
            lb = (self.dir / "log.txt").read_bytes() if (self.dir / "log.txt").exists() else b""
            ti = tarfile.TarInfo(f"{self.name}_log/{stamp}.txt"); ti.size = len(lb); tar.addfile(ti, io.BytesIO(lb))
        threading.Thread(target=self.upload, args=(tp,), daemon=True).start()

    def upload(self, tp):
        for k in range(4):
            r = subprocess.run(["gh", "release", "upload", f"data-{self.day}", str(tp), "--clobber", "-R", os.environ.get("GITHUB_REPOSITORY", "pwoo32/alpha-desk-cloud")],
                               capture_output=True, text=True)
            if not r.returncode: tp.unlink(); return
            if "not found" in r.stderr.lower():
                subprocess.run(["gh", "release", "create", f"data-{self.day}", "--title", f"Market data {self.day}", "--latest=false", "--notes",
                                f"Robinhood quote streams for {self.day}", "-R", os.environ.get("GITHUB_REPOSITORY", "pwoo32/alpha-desk-cloud")], capture_output=True, text=True)
            self.log(f"upload {tp.name} failed: {r.stderr.strip()[:150]}"); time.sleep(15)

    def quotes(self, insts, stem, batch, parallel=1):
        key = {i["id"]: i for i in insts}; ids = list(key); chunks = [ids[k:k + batch] for k in range(0, len(ids), batch)]
        def one(chunk):
            t0, t1, j = self.get("/marketdata/options/", {"ids": ",".join(chunk)}, f"quotes{len(chunk)}"); n = 0
            for q in j.get("results", []) or []:
                if not q: continue
                i = key.get(q.get("instrument_id"), {})
                self.add(stem, dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), exp=i.get("exp", ""), strike=i.get("strike", ""), type=i.get("type", ""),
                                    **{k: flat(v) for k, v in q.items() if k != "instrument"})); n += 1
            return n
        if parallel > 1:
            with ThreadPoolExecutor(parallel) as ex: return sum(ex.map(one, chunks))
        return sum(one(c) for c in chunks)

    def instruments(self, chain, exp):
        out, j = [], self.get("/options/instruments/", {"chain_id": chain, "expiration_dates": exp, "state": "active"}, "instruments")[2]
        while j:
            out += j.get("results", []); j = self.get(j["next"], None, "instruments")[2] if j.get("next") else None
        rows = [dict(id=i["id"], strike=i["strike_price"], type=i["type"], exp=i["expiration_date"], chain_symbol=i.get("chain_symbol", ""), occ_symbol=i.get("occ_symbol", "")) for i in out]
        for r in rows: self.add("instruments", r)
        return rows

    def on429(self, kind, r):
        self.n429 += 1; ra = int(float(r.headers.get("Retry-After") or 0))
        self.log(f"429 THROTTLED ({kind}) at rate {getattr(self, 'rate', '?')}; Retry-After {ra}; headers {dict((k, v) for k, v in r.headers.items() if 'limit' in k.lower() or 'retry' in k.lower())}")
        self.limit_hit(ra)


def fast0(until, batch0=200):
    day = datetime.now(ET).strftime("%Y-%m-%d"); w = W("fast0", day); end = datetime.fromisoformat(f"{day}T{until}:00").replace(tzinfo=ET).timestamp()
    spy_iid = w.get("/instruments/", {"symbol": "SPY"}, "meta")[2]["results"][0]["id"]
    insts = w.instruments(SPY_CHAIN, day); w.log(f"{len(insts)} SPY 0DTE contracts")
    batch = batch0   # find the largest batch Robinhood accepts
    while batch > 40:
        try: w.get("/marketdata/options/", {"ids": ",".join(i["id"] for i in insts[:batch])}, f"batchtest{batch}"); break
        except RuntimeError as e: w.log(f"batch {batch} refused: {str(e)[:100]}"); batch = batch // 2 if batch > 100 else 40
    lvl = [0]; frozen = [False]; quiet = [time.time()]
    def limit_hit(ra):
        lvl[0] = max(0, lvl[0] - 2); frozen[0] = True; w.pause_until = time.time() + max(60, ra); w.log(f"settling at period {LEVELS[lvl[0]]} s")
    w.limit_hit = limit_hit; w.rate = LEVELS[0]
    chunks = -(-len(insts) // batch); w.log(f"batch {batch}: {chunks} requests per sweep, sent in parallel; period {LEVELS[0]} s")
    last_flush = time.time(); sweeps = 0; ex = ThreadPoolExecutor(3)
    while time.time() < end:
        per = LEVELS[lvl[0]]; w.rate = per; t = time.time()
        try:
            fq = ex.submit(w.get, "/marketdata/quotes/", {"symbols": "SPY"}, "equity_quote"); fb = ex.submit(w.get, f"/marketdata/pricebook/snapshots/{spy_iid}/", None, "book")
            n = w.quotes(insts, "quotes", batch, parallel=chunks)
            t0, t1, j = fq.result()
            for q in j.get("results") or []: w.add("equity", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{k: flat(v) for k, v in q.items() if k != "instrument"}))
            t0, t1, j = fb.result(); w.add("book", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), symbol="SPY", json=json.dumps(j)))
            w.add("sweeps", dict(start_utc=now_utc(t), end_utc=now_utc(), asked=len(insts), answered=n, period=per)); sweeps += 1
        except Exception as e:
            w.log(f"sweep error: {str(e)[:200]}"); time.sleep(1)
        if not frozen[0] and lvl[0] < len(LEVELS) - 1 and time.time() - quiet[0] > 180 and w.n429 == 0:
            lvl[0] += 1; quiet[0] = time.time(); w.log(f"no throttling for 3 min: period now {LEVELS[lvl[0]]} s")
        if time.time() - last_flush > 300: w.flush(); last_flush = time.time(); w.log(f"{sweeps} sweeps so far, period {per}, 429s {w.n429}")
        nxt = t + LEVELS[lvl[0]]
        while time.time() < nxt: time.sleep(0.02)
    w.flush(); w.log("done"); time.sleep(60)


def chains(name, symbols, until):
    day = datetime.now(ET).strftime("%Y-%m-%d"); w = W(name, day); end = datetime.fromisoformat(f"{day}T{until}:00").replace(tzinfo=ET).timestamp()
    gap = [0.5]; frozen = [False]; quiet = [time.time()]
    def limit_hit(ra):
        gap[0] = min(5, gap[0] * 3); frozen[0] = True; w.pause_until = time.time() + max(300, ra); w.log(f"settling at gap {gap[0]:.3f} s")
    w.limit_hit = limit_hit; w.rate = gap[0]
    orig = w.get; last = [0.0]
    def paced(*a, **k):
        d = last[0] + gap[0] - time.time()
        if d > 0: time.sleep(d)
        last[0] = time.time(); w.rate = round(gap[0], 3); return orig(*a, **k)
    w.get = paced
    plan = []
    for sym in symbols:
        try:
            chs = []
            ix = (w.get("/indexes/", {"symbol": sym}, "meta")[2].get("results") or []) if sym in ("SPX", "XSP", "NDX", "RUT", "VIX") else []
            if ix: chs = list(ix[0].get("tradable_chain_ids") or [])
            else:
                iid = w.get("/instruments/", {"symbol": sym}, "meta")[2]["results"][0]["id"]
                chs = [c["id"] for c in w.get("/options/chains/", {"equity_instrument_ids": iid}, "meta")[2].get("results", [])]
            for ch in chs:
                c = w.get(f"/options/chains/{ch}/", None, "meta")[2]
                for e in sorted(x for x in c.get("expiration_dates", []) if x >= day):
                    if time.time() >= end: break
                    plan.append((f"{c.get('symbol')} {e}", w.instruments(ch, e)))
            w.log(f"{sym}: {len(chs)} chains, {sum(len(p[1]) for p in plan if p[0].split()[0].startswith(sym[:3]))} contracts so far")
        except Exception as e:
            w.log(f"{sym} setup failed: {str(e)[:150]}")
    w.log(f"plan: {len(plan)} expirations, {sum(len(p[1]) for p in plan)} contracts")
    last_flush = time.time(); sweeps = 0
    if not plan: w.log("nothing to sweep"); w.flush(); return
    while time.time() < end:
        t = time.time(); n = 0
        for label, ii in plan:
            if time.time() >= end: break
            try: n += w.quotes(ii, "quotes", 200 if not hasattr(w, "b40") else 40)
            except RuntimeError as e:
                if "HTTP 4" in str(e) and not hasattr(w, "b40"): w.b40 = True; w.log(f"batch 200 refused, using 40: {str(e)[:80]}")
                else: w.log(f"{label}: {str(e)[:120]}")
            if not frozen[0] and time.time() - quiet[0] > 120 and gap[0] > 0.2:
                gap[0] = max(0.2, gap[0] * 0.8); quiet[0] = time.time(); w.log(f"no throttling for 2 min: gap now {gap[0]:.3f} s")
            if time.time() - last_flush > 300: w.flush(); last_flush = time.time(); w.log(f"sweep {sweeps}: gap {gap[0]:.3f}, 429s {w.n429}")
        w.add("sweeps", dict(start_utc=now_utc(t), end_utc=now_utc(), answered=n, gap=gap[0])); sweeps += 1
        w.log(f"full sweep {sweeps} took {time.time() - t:.0f} s ({n} quotes)")
    w.flush(); w.log("done"); time.sleep(60)


EXT = ["SPY", "QQQ", "IWM", "DIA", "VXX", "UVXY", "TLT", "GLD", "SLV", "XLF", "XLK", "XLE", "SMH", "TQQQ", "SQQQ", "SOXL", "NVDA", "AAPL",
       "MSFT", "AMZN", "META", "GOOGL", "TSLA", "AVGO", "AMD", "PLTR", "MSTR", "COIN"]


NAMES = ("premarket", "after_hours", "overnight")


def ext(until, anchor=None, name=None):
    """Every equity quote of EXT every 1 s, the SPY book every 2 s, index values every 10 s, until `until` ET. With a window
    (anchor = the calendar day the window starts, name), every poll is also logged to data/<anchor>/ext/<name>_polls.csv on main
    (pushed every 10 min) so check.py can prove each second was captured."""
    day = datetime.now(ET).strftime("%Y-%m-%d"); w = W("ext", day); end = datetime.fromisoformat(f"{day}T{until}:00").replace(tzinfo=ET).timestamp()
    if end < time.time(): end += 86400   # an overnight window ends after midnight
    polls = []
    w.limit_hit = lambda ra: setattr(w, "pause_until", time.time() + max(120, ra)); w.rate = 1
    spy_iid = w.get("/instruments/", {"symbol": "SPY"}, "meta")[2]["results"][0]["id"]
    ix = {}
    for sym in ("VIX", "SPX", "NDX", "RUT", "XSP"):
        r = w.get("/indexes/", {"symbol": sym}, "meta")[2].get("results") or []
        if r: ix[sym] = r[0]["id"]
    last_flush = time.time(); k = 0
    while time.time() < end:
        t = time.time()
        try:
            t0, t1, j = w.get("/marketdata/quotes/", {"symbols": ",".join(EXT), "bounds": "24_5"}, "equity_quote")
            polls.append(dict(start_utc=now_utc(t0), end_utc=now_utc(t1), asked=len(EXT), answered=sum(1 for q in j.get("results") or [] if q)))
            for q in j.get("results") or []:
                if q: w.add("equity", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{a: flat(b) for a, b in q.items() if a != "instrument"}))
            if k % 2 == 0:
                t0, t1, j = w.get(f"/marketdata/pricebook/snapshots/{spy_iid}/", None, "book"); w.add("book", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), symbol="SPY", json=json.dumps(j)))
            if k % 10 == 0 and ix:
                t0, t1, j = w.get("/marketdata/indexes/values/v1/", {"ids": ",".join(ix.values())}, "index_values")
                for q in (j.get("data") or []):
                    if isinstance(q, dict) and isinstance(q.get("data"), dict): w.add("index", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **q["data"]))
        except Exception as e:
            w.log(f"error: {str(e)[:150]}"); time.sleep(2)
        k += 1
        if time.time() - last_flush > 600:
            w.flush(); last_flush = time.time(); w.log(f"{k} polls, 429s {w.n429}")
            if anchor: polls = push_polls(w, anchor, name, polls)
        time.sleep(max(0, t + 1 - time.time()))
    w.flush(); w.log("done")
    if anchor: push_polls(w, anchor, name, polls)
    time.sleep(60)


def push_polls(w, anchor, name, polls):
    """Append the poll log to data/<anchor>/ext/<name>_polls.csv and push it to main (rebase on the day job's pushes). Returns
    the rows still to push (all of them if the push failed)."""
    if not polls: return polls
    root = HERE.parent; p = root / "data" / anchor / "ext" / f"{name}_polls.csv"; p.parent.mkdir(parents=True, exist_ok=True)
    new = not p.exists()
    with open(p, "a", newline="") as fh:
        dw = csv.DictWriter(fh, ["start_utc", "end_utc", "asked", "answered"]); new and dw.writeheader(); dw.writerows(polls)
    g = lambda *a: subprocess.run(["git", "-c", "user.name=collector", "-c", "user.email=collector@users.noreply.github.com", *a], cwd=root, capture_output=True, text=True)
    g("add", str(p.relative_to(root))); g("commit", "-q", "-m", f"extended hours {anchor} {name}")
    for k in range(4):
        if not g("pull", "-q", "--rebase", "origin", "main").returncode and not g("push", "-q", "origin", "HEAD:main").returncode: return []
        g("rebase", "--abort"); time.sleep(10 * (k + 1))
    w.log("poll log push failed (kept in the commit; the next push carries it)"); return []


def windows(day):
    """[(start, end)] epoch seconds of the extended windows that belong to trading day `day` (premarket, after hours, overnight)."""
    from datetime import timedelta
    d = datetime.fromisoformat(day).date(); at = lambda dd, hm: datetime.fromisoformat(f"{dd}T{hm}:00").replace(tzinfo=ET).timestamp()
    return [(at(d, "07:00"), at(d, "09:15")), (at(d, "16:16"), at(d, "20:00")), (at(d, "20:00"), at(d + timedelta(days=1), "04:00"))]


def is_trading(day):
    import urllib.request
    hol = set()
    try:
        import watch; hol = watch.HOLIDAYS
    except Exception: pass
    return datetime.fromisoformat(day).weekday() < 5 and day not in hol


def plan():
    """(start, end, anchor day, name) of the window to run now or within 5 h, else None. Overnight only before a trading day."""
    from datetime import timedelta
    now = time.time(); today = datetime.now(ET).date(); cands = []
    for k in (-1, 0, 1):
        d = (today + timedelta(days=k)).isoformat(); nxt = (today + timedelta(days=k + 1)).isoformat()
        for i, (a, b) in enumerate(windows(d)):
            if i < 2 and not is_trading(d): continue
            if i == 2 and not is_trading(nxt): continue
            if b > now and a < now + 5 * 3600: cands.append((a, b, d, NAMES[i]))
    return min(cands) if cands else None


def next_window():
    p = plan()
    if not p: print("no extended session within 5 h; the next day job restarts the chain"); return
    a, b, anchor, name = p
    while time.time() < a: time.sleep(min(60, a - time.time()))
    stop = min(b, T0 + 5.6 * 3600); until = datetime.fromtimestamp(stop, ET).strftime("%H:%M")
    import state
    state.pull(TOKEN_FILE)
    try: ext(until, anchor, name)
    finally:
        if plan():
            r = subprocess.run(["gh", "workflow", "run", "collect.yml", "--ref", "main", "-f", "part=ext"], capture_output=True, text=True)
            print("next extended job dispatched" if not r.returncode else f"could not dispatch the next extended job: {r.stderr[:200]}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("worker"); ap.add_argument("--until", default="16:01"); ap.add_argument("--name"); ap.add_argument("--symbols", default="")
    a = ap.parse_args()
    try:
        if a.worker == "next": next_window()
        elif a.worker == "fast0": fast0(a.until)
        elif a.worker == "ext": ext(a.until)
        else: chains(a.name, [s for s in a.symbols.split(",") if s], a.until)
    except Exception as e:
        print(f"CRASH {e}\n{traceback.format_exc()}", flush=True); raise
