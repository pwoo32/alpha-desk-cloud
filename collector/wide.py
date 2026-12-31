#!/usr/bin/env python3
"""Wide option capture (Robinhood, READ-ONLY). Runs beside the main collector without touching it.

Every quote Robinhood returns is saved with ALL of its fields, plus the time the request was sent and the time the answer
arrived. Several workers run as separate jobs, each with its own job of the chain:

  spy0     every SPY 0DTE contract (calls and puts), as often as the throttle allows (target every 10 s), plus the SPY quote
           each sweep and the SPY Level 2 book every 30 s
  spyall   every other listed SPY expiration, swept round and round
  others   QQQ and IWM: nearest two expirations, every contract, plus their quotes

Safety
  * GET only (the ReadOnlySession of rh.py). No order code.
  * It NEVER refreshes the Robinhood token (a refresh rotates the refresh token and could log the main collector out). It uses
    the access token the main collector saved; on a 401 it re-reads the saved token and waits, it never refreshes itself.
  * Throttle: a fixed minimum gap between requests per worker. On a 429 it pauses and doubles the gap; after 10 quiet minutes it
    tightens again toward its floor. The 0DTE worker has the lowest floor; the others back off much harder, so the 0DTE quotes
    and the main collector get first claim on the limit. Every request is logged to requests.csv (the rate-limit measurement).
  * Data goes to its own branch wide-data/<worker> (never main), so it cannot disturb the main collector's pushes.

  python collector/wide.py --worker spy0 --until 16:01
"""
import argparse, csv, gzip, io, json, os, subprocess, sys, time, traceback
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent; sys.path.insert(0, str(HERE))
import rh as rhmod
from rh import RH, API, SPY_CHAIN

ET = ZoneInfo("America/New_York")
OUT = Path(os.environ.get("WIDE_OUT", "/tmp/wide"))
FLOOR = {"spy0": 0.25, "spyall": 1.0, "others": 1.0, "index": 1.0}       # seconds between requests, at best
START = {"spy0": 0.5, "spyall": 2.0, "others": 2.0, "index": 2.0}        # starting gap (ramps toward the floor)
PENALTY = {"spy0": 60, "spyall": 300, "others": 300, "index": 300}       # pause after a 429


def now_utc(t=None): return datetime.fromtimestamp(t or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z"
def et_hm(): return datetime.now(ET).strftime("%H:%M")


class Wide:
    def __init__(self, worker, day, tag=""):
        self.w, self.day = worker, day
        self.dir = OUT / "data" / day / (worker + tag); self.dir.mkdir(parents=True, exist_ok=True)
        self.rh = RH(); self.rh.refresh = self._no_refresh
        self.gap = START[worker]; self.last_req = 0.0; self.last_429 = time.time(); self.n429 = 0
        self.buf = {}   # file stem -> list of rows
        self.req_rows = []
        self.batch = 100

    def log(self, msg):
        line = f"{datetime.now(ET).strftime('%H:%M:%S')} {msg}"; print(line, flush=True)
        with open(self.dir / "wide.log", "a") as fh: fh.write(line + "\n")

    # ---- auth: never refresh; re-read what the main collector saved ----
    def _no_refresh(self):
        old = self.rh.tok.get("access_token")
        for k in range(30):
            try:
                import state
                state.pull(self.rh.token_file)
                self.rh.tok = json.loads(Path(self.rh.token_file).read_text()); self.rh._auth()
                if self.rh.tok.get("access_token") != old:
                    self.log("401: picked up the main collector's newer token"); return
            except Exception as e:
                self.log(f"401: could not re-read the saved token: {e}")
            time.sleep(60)
        raise rhmod.AuthError("token stayed invalid for 30 min; stopping (never refreshing on purpose)")

    # ---- throttled GET with timing ----
    def get(self, path, params=None, kind=""):
        url = path if path.startswith("http") else API + path
        for attempt in range(6):
            wait = self.last_req + self.gap - time.time()
            if wait > 0: time.sleep(wait)
            self.last_req = t0 = time.time()
            try:
                r = self.rh.s.get(url, params=params, timeout=20)
            except Exception as e:
                self.req_rows.append(dict(sent_utc=now_utc(t0), ms=int((time.time() - t0) * 1000), status="ERR", kind=kind, gap=round(self.gap, 3), note=str(e)[:80]))
                time.sleep(2 ** attempt); continue
            t1 = time.time()
            self.req_rows.append(dict(sent_utc=now_utc(t0), ms=int((t1 - t0) * 1000), status=r.status_code, kind=kind, gap=round(self.gap, 3),
                                      note=r.headers.get("Retry-After", "")))
            if r.status_code == 401:
                self.rh.refresh(); continue
            if r.status_code == 429:
                self.n429 += 1; self.last_429 = time.time(); self.gap = min(self.gap * 2, 30)
                pause = max(PENALTY[self.w], int(r.headers.get("Retry-After", "0") or 0))
                self.log(f"429 THROTTLED ({kind}); pausing {pause}s, gap now {self.gap:.2f}s"); time.sleep(pause); continue
            if r.status_code >= 500:
                time.sleep(min(30, 2 ** attempt)); continue
            if r.status_code >= 400:
                raise RuntimeError(f"HTTP {r.status_code} {url}: {r.text[:150]}")
            if time.time() - self.last_429 > 600 and self.gap > FLOOR[self.w]:   # 10 quiet minutes: tighten 20%
                self.gap = max(FLOOR[self.w], self.gap * 0.8); self.last_429 = time.time() - 300
            return t0, t1, r.json()
        raise RuntimeError(f"gave up: {url}")

    def paginate(self, path, params):
        out = []; _, _, j = self.get(path, params, "instruments")
        while j:
            out += j.get("results", [])
            j = self.get(j["next"], None, "instruments")[2] if j.get("next") else None
        return out

    def instruments(self, chain, exp):
        rows = self.paginate("/options/instruments/", {"chain_id": chain, "expiration_dates": exp, "state": "active"})
        return [dict(id=i["id"], strike=i["strike_price"], type=i["type"], exp=i["expiration_date"], chain_symbol=i.get("chain_symbol", ""),
                     tradability=i.get("tradability", ""), issue_date=i.get("issue_date", ""), min_ticks=json.dumps(i.get("min_ticks"))) for i in rows]

    def quotes(self, insts, stem):
        key = {i["id"]: i for i in insts}; ids = list(key); n = 0; k = 0
        while k < len(ids):
            chunk = ids[k:k + self.batch]
            try:
                t0, t1, j = self.get("/marketdata/options/", {"ids": ",".join(chunk)}, f"quotes{len(chunk)}")
            except RuntimeError as e:
                if self.batch > 40:
                    self.batch = 40; self.log(f"batch of {len(chunk)} refused ({e}); using 40"); continue
                raise
            for q in j.get("results", []) or []:
                if not q: continue
                i = key.get(q.get("instrument_id") or q.get("instrument", "").rstrip("/").split("/")[-1], {})
                row = dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), exp=i.get("exp", ""), strike=i.get("strike", ""), type=i.get("type", ""))
                row.update({kk: (json.dumps(v) if isinstance(v, (dict, list)) else v) for kk, v in q.items()})
                self.buf.setdefault(stem, []).append(row); n += 1
            k += len(chunk)
        return n

    def equity_quotes(self, syms):
        t0, t1, j = self.get("/marketdata/quotes/", {"symbols": ",".join(syms)}, "equity_quote")
        for q in j.get("results", []) or []:
            if q: self.buf.setdefault("equity_quotes", []).append(dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{k: v for k, v in q.items()}))

    def book(self, iid, sym):
        t0, t1, j = self.get(f"/marketdata/pricebook/snapshots/{iid}/", None, "book")
        self.buf.setdefault("book", []).append(dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), symbol=sym, json=json.dumps(j)))

    # ---- files ----
    def flush(self):
        stamp = datetime.now(ET).strftime("%H%M%S")
        for stem, rows in list(self.buf.items()):
            if not rows: continue
            cols = []
            for r in rows:
                for c in r:
                    if c not in cols: cols.append(c)
            d = self.dir / stem; d.mkdir(exist_ok=True)
            with gzip.open(d / f"{stamp}.csv.gz", "wt", newline="") as fh:
                w = csv.DictWriter(fh, cols, extrasaction="ignore"); w.writeheader(); w.writerows(rows)
            self.buf[stem] = []
        if self.req_rows:
            p = self.dir / "requests.csv"; new = not p.exists()
            with open(p, "a", newline="") as fh:
                w = csv.DictWriter(fh, ["sent_utc", "ms", "status", "kind", "gap", "note"]); new and w.writeheader(); w.writerows(self.req_rows)
            self.req_rows = []


def git(cwd, *a, check=True):
    r = subprocess.run(["git", *a], cwd=cwd, capture_output=True, text=True)
    if check and r.returncode: raise RuntimeError(f"git {' '.join(a)}: {r.stderr.strip()}")
    return r.stdout.strip()


def setup_out(worker):
    """OUT is its own git repo on branch wide-data/<worker> of this repository (never main)."""
    OUT.mkdir(parents=True, exist_ok=True); br = f"wide-data/{worker}"
    url = f"https://x-access-token:{os.environ['GITHUB_TOKEN']}@github.com/{os.environ['GITHUB_REPOSITORY']}.git" if os.environ.get("GITHUB_TOKEN") else None
    if not url: return None
    if not (OUT / ".git").exists():
        git(OUT, "init", "-q"); git(OUT, "remote", "add", "origin", url)
        git(OUT, "config", "user.name", "collector"); git(OUT, "config", "user.email", "collector@users.noreply.github.com")
        if git(OUT, "ls-remote", "origin", br, check=False):
            git(OUT, "fetch", "-q", "--depth", "1", "origin", br); git(OUT, "checkout", "-q", "-B", "w", "FETCH_HEAD")
        else:
            git(OUT, "checkout", "-q", "--orphan", "w")
    return br


def push_out(br, W, msg):
    if not br: return
    try:
        git(OUT, "add", "-A", "data")
        if not git(OUT, "diff", "--cached", "--name-only"): return
        git(OUT, "commit", "-q", "-m", msg)
        for k in range(4):
            r = subprocess.run(["git", "push", "-q", "origin", f"HEAD:refs/heads/{br}"], cwd=OUT, capture_output=True, text=True, timeout=120)
            if not r.returncode: return
            W.log(f"push attempt {k + 1} failed: {r.stderr.strip()[:200]}"); time.sleep(10 * (k + 1))
    except Exception as e:
        W.log(f"push failed: {e}")


def probe_expired(W):
    """Does Robinhood still serve anything for expired contracts? Writes expired_probe.json."""
    res = {}
    try:
        _, _, j = W.get("/options/instruments/", {"chain_id": SPY_CHAIN, "expiration_dates": "2026-12-30", "state": "expired"}, "probe")
        ex = j.get("results", []); res["expired_instruments_2026-12-30"] = len(ex)
        if not ex:
            _, _, j = W.get("/options/instruments/", {"chain_id": SPY_CHAIN, "expiration_dates": "2026-12-30"}, "probe")
            ex = j.get("results", []); res["any_state_instruments_2026-12-30"] = len(ex)
        if ex:
            i = sorted(ex, key=lambda x: abs(float(x["strike_price"]) - 690))[0]; res["sample"] = dict(id=i["id"], strike=i["strike_price"], type=i["type"], state=i.get("state"))
            for iv, span in (("5minute", "week"), ("minute", "day"), ("hour", "month"), ("day", "year")):
                try:
                    _, _, h = W.get(f"/marketdata/options/historicals/{i['id']}/", {"interval": iv, "span": span}, "probe")
                    pts = h.get("data_points", []); res[f"bars_{iv}_{span}"] = f"{len(pts)} bars {pts[0]['begins_at'] if pts else ''} .. {pts[-1]['begins_at'] if pts else ''}"
                except Exception as e: res[f"bars_{iv}_{span}"] = f"error {str(e)[:80]}"
            try:
                _, _, q = W.get("/marketdata/options/", {"ids": i["id"]}, "probe"); res["quote"] = (q.get("results") or [None])[0]
            except Exception as e: res["quote"] = f"error {str(e)[:80]}"
    except Exception as e:
        res["error"] = str(e)[:200]
    (W.dir / "expired_probe.json").write_text(json.dumps(res, indent=1, default=str)); W.log(f"expired probe: {json.dumps(res, default=str)[:400]}")


INDEXES = ("VIX", "SPX", "VIX1D", "VIX9D", "VIX3M", "NDX", "RUT", "XSP")


def index_setup(W, day):
    """Finds index ids and which value endpoint answers; then tries to find the SPX/SPXW option chain (0DTE)."""
    res = {"ids": {}, "tries": []}
    for sym in INDEXES:
        try:
            _, _, j = W.get("/indexes/", {"symbol": sym}, "meta"); r = j.get("results") or []
            if r: res["ids"][sym] = r[0]["id"]; res.setdefault("index_meta", {})[sym] = {k: r[0].get(k) for k in ("id", "symbol", "tradable_chain_ids", "simple_name") if k in r[0]}
        except Exception as e: res["tries"].append(f"/indexes/ {sym}: {str(e)[:60]}")
    ids = ",".join(res["ids"].values())
    for path, params in (("/marketdata/indexes/values/v1/", {"ids": ids}), ("/marketdata/indexes/values/v1/", {"symbols": ",".join(res["ids"])}),
                         ("/marketdata/indexes/quotes/", {"ids": ids})):
        try:
            _, _, j = W.get(path, params, "probe"); res["tries"].append(f"{path} {list(params)}: ok {json.dumps(j)[:200]}")
            if j: res["values_path"], res["values_params"] = path, params; break
        except Exception as e: res["tries"].append(f"{path} {list(params)}: {str(e)[:80]}")
    plan = []
    spx = res.get("index_meta", {}).get("SPX", {}); chains = list(spx.get("tradable_chain_ids") or [])
    if not chains and res["ids"].get("SPX"):
        for params in ({"underlying_instrument_ids": res["ids"]["SPX"]}, {"equity_instrument_ids": res["ids"]["SPX"]}):
            try:
                _, _, j = W.get("/options/chains/", params, "probe"); chains += [c["id"] for c in j.get("results", [])]
                res["tries"].append(f"chains {list(params)}: {[(c.get('symbol'), len(c.get('expiration_dates', []))) for c in j.get('results', [])]}")
                if chains: break
            except Exception as e: res["tries"].append(f"chains {list(params)}: {str(e)[:80]}")
    for ch in chains:
        try:
            _, _, c = W.get(f"/options/chains/{ch}/", None, "meta"); exps = sorted(e for e in c.get("expiration_dates", []) if e >= day)
            res.setdefault("spx_chains", []).append(dict(id=ch, symbol=c.get("symbol"), next=exps[:2]))
            if exps and exps[0] == day:
                ii = W.instruments(ch, day); plan.append((f"{c.get('symbol')}_{day}", ii)); W.buf.setdefault("instruments", []).extend(ii)
        except Exception as e: res["tries"].append(f"chain {ch}: {str(e)[:80]}")
    res["_plan"] = plan; res["spx_0dte_contracts"] = sum(len(p[1]) for p in plan)
    return res


def index_values(W, info):
    t0, t1, j = W.get(info["values_path"], info["values_params"], "index_values")
    items = (j.get("results") or j.get("data")) if isinstance(j, dict) else j   # values/v1 answers {"status", "data": [{"status", "data": {...}}]}
    for q in items or []:
        if isinstance(q, dict) and isinstance(q.get("data"), dict): q = dict(q["data"], item_status=q.get("status"))
        if q: W.buf.setdefault("index_values", []).append(dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in q.items()}))


def chain_of(W, sym):
    _, _, j = W.get("/instruments/", {"symbol": sym}, "meta"); iid = j["results"][0]["id"]
    _, _, c = W.get("/options/chains/", {"equity_instrument_ids": iid}, "meta")
    ch = [x for x in c.get("results", []) if x.get("can_open_position", True)] or c.get("results", [])
    ch.sort(key=lambda x: -len(x.get("expiration_dates", [])))
    return iid, ch[0]["id"], sorted(ch[0]["expiration_dates"])


def run(worker, until, tag="", offset=0.0):
    day = datetime.now(ET).strftime("%Y-%m-%d"); br = setup_out(worker + tag)
    W = Wide(worker, day, tag); W.log(f"{worker} starting; until {until} ET; branch {br}")
    end = datetime.fromisoformat(f"{day}T{until}:00").replace(tzinfo=ET).timestamp()
    last_flush = time.time(); sweeps = 0; errs = 0; info = {}
    try:
        if worker == "spy0":
            spy_iid, _, exps = chain_of(W, "SPY")
            todays = [e for e in exps if e >= day]; exp0 = todays[0]
            insts = W.instruments(SPY_CHAIN, exp0); W.buf["instruments"] = insts; info.update(exp=exp0, contracts=len(insts))
            W.log(f"SPY {exp0}: {len(insts)} contracts")
            if not tag: probe_expired(W)
            last_book = 0
        elif worker == "spyall":
            _, _, exps = chain_of(W, "SPY"); exps = [e for e in exps if e > day]; W.log(f"SPY later expirations: {len(exps)}")
            plan = []
            for e in exps:
                ii = W.instruments(SPY_CHAIN, e); plan.append((e, ii)); W.buf.setdefault("instruments", []).extend(ii)
            info.update(expirations=len(plan), contracts=sum(len(p[1]) for p in plan)); W.log(f"{info}")
        elif worker == "index":
            ix, last_chain = index_setup(W, day), 0
            plan = ix.pop("_plan", []); info.update(ix); W.log(f"index setup: {json.dumps(ix, default=str)[:900]}")
        else:
            plan = []
            for sym in ("QQQ", "IWM"):
                iid, ch, exps = chain_of(W, sym)
                for e in [e for e in exps if e >= day][:2]:
                    ii = W.instruments(ch, e); plan.append((f"{sym}_{e}", ii)); W.buf.setdefault("instruments", []).extend(ii)
            info.update(sets=[p[0] for p in plan], contracts=sum(len(p[1]) for p in plan)); W.log(f"{info}")
        (W.dir / "info.json").write_text(json.dumps(dict(info, started=now_utc()), indent=1))
        while time.time() < end:
            t = time.time()
            try:
                if worker == "spy0":
                    W.equity_quotes(["SPY"]); W.quotes(insts, "quotes")
                    if time.time() - last_book >= 30: W.book(spy_iid, "SPY"); last_book = time.time()
                    period = float(os.environ.get("WIDE_SPY0_PERIOD", "10"))   # target: a full 0DTE sweep every `period` s,
                    nxt = (int((time.time() - offset) // period) + 1) * period + offset   # on the clock, phase `offset`
                    time.sleep(max(0, nxt - time.time()))
                elif worker == "spyall":
                    for e, ii in plan:
                        if time.time() >= end: break
                        W.quotes(ii, "quotes")
                        if time.time() - last_flush > 300: W.flush(); push_out(br, W, f"wide {worker} {day} {et_hm()}"); last_flush = time.time()
                elif worker == "index":
                    if info.get("values_path"): index_values(W, info)
                    W.equity_quotes(["SPY", "QQQ", "IWM", "DIA", "VXX", "UVXY", "TLT", "GLD", "XLF", "XLK", "XLE", "NVDA", "AAPL", "MSFT", "AMZN", "META", "GOOGL", "TSLA", "AVGO"])
                    if plan and time.time() - last_chain >= 60:
                        for e, ii in plan: W.quotes(ii, "spx_quotes")
                        last_chain = time.time()
                    rest = 15 - (time.time() - t)
                    if rest > 0: time.sleep(rest)
                else:
                    W.equity_quotes(["QQQ", "IWM"])
                    for e, ii in plan: W.quotes(ii, "quotes")
                    rest = 30 - (time.time() - t)
                    if rest > 0: time.sleep(rest)
                sweeps += 1
            except rhmod.AuthError as e:
                W.log(f"STOP: {e}"); break
            except Exception as e:
                errs += 1; W.log(f"sweep error: {e}"); time.sleep(5)
                if errs > 200: W.log("too many errors; stopping"); break
            if sweeps % 30 == 1: W.log(f"sweep {sweeps} took {time.time() - t:.1f}s, gap {W.gap:.2f}s, batch {W.batch}, 429s {W.n429}")
            if time.time() - last_flush > 300:
                W.flush(); push_out(br, W, f"wide {worker} {day} {et_hm()}"); last_flush = time.time()
    except Exception as e:
        W.log(f"CRASH: {e}\n{traceback.format_exc()}")
    W.log(f"{worker} done: {sweeps} sweeps, {errs} errors, {W.n429} throttles")
    W.flush(); push_out(br, W, f"wide {worker} {day} {et_hm()} end")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--worker", choices=list(FLOOR), required=True); ap.add_argument("--until", default="16:01")
    ap.add_argument("--tag", default="", help="suffix for a second copy of a worker, e.g. b"); ap.add_argument("--offset", type=float, default=0)
    a = ap.parse_args(); run(a.worker, a.until, a.tag, a.offset)
