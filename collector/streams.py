#!/usr/bin/env python3
"""Full-rate quote streams, run as threads inside collect.py (one process, one Robinhood login, one dataset).

Every quote Robinhood returns is saved with ALL of its fields, plus `sent_utc` (request sent) and `recv_utc` (answer arrived), so a
replay can use exactly what a live trader would have known at each moment. Streams, in priority order:

  spy_0dte    every SPY 0DTE contract (calls and puts), a full sweep every 0.5 s (batches in parallel), plus the SPY quote each sweep
  spy_book    SPY / QQQ / IWM Level 2 price book every 1 s
  index       VIX, SPX, NDX, RUT, XSP values + ETF / mega-cap quotes every 5 s
  spy_1dte    the next SPY expiration, every contract, every 2 s
  spxw_0dte   every SPXW 0DTE contract every 5 s (when SPXW lists one today)
  qqq_iwm     QQQ and IWM, every expiration, every contract, back to back
  index_chains  every expiration of every index option chain Robinhood lists for SPX (SPX, SPXW), XSP, NDX, RUT, VIX, back to back
  stock_chains  every expiration of STOCKS (19 most active stocks and ETFs), back to back
  bars        every 60 s: SPY / QQQ / IWM 1-min bars and SPY 15-second bars; a row only when a bar is new or Robinhood changed it
  spy_0dte_bars  every 60 s: 1-min bars of every SPY 0DTE contract within $5 of SPY (new or changed bars only)
  spy_all     every later SPY expiration, swept round and round (about every 4 min)

Files (data/<day>/streams/):
  <stream>/<HHMMSS>.csv.gz   quote rows, one part per 5 min. Too big for git (gigabytes a day): each batch of parts is uploaded as one
                             tar to the GitHub release data-<day>; uploads.csv (committed) lists every part with its asset and rows
  <stream>_sweeps.csv        one row per sweep: when it started and ended, how many contracts were asked and answered (committed;
                             check.py reads it to prove every slot was captured)
  requests/<HHMMSS>.csv.gz   every request: time, latency, HTTP status, stream, gap (the rate-limit record; uploaded)

Throttle: each stream keeps a minimum gap between its requests. A 429 pauses that stream and doubles its gap, and pauses every
LOWER-priority stream too, so the 0DTE sweep keeps first claim on the limit; after 10 quiet minutes the gap tightens again.
Read-only: everything is a GET through rh.ReadOnlySession.
"""
import csv, gzip, json, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from rh import API, SPY_CHAIN, AuthError

ET = ZoneInfo("America/New_York")
EQUITIES = ["SPY", "QQQ", "IWM", "DIA", "VXX", "UVXY", "TLT", "GLD", "XLF", "XLK", "XLE", "NVDA", "AAPL", "MSFT", "AMZN", "META", "GOOGL",
            "TSLA", "AVGO"]
INDEXES = ("VIX", "SPX", "NDX", "RUT", "XSP")   # VIX1D / VIX9D / VIX3M answer 404 on Robinhood (checked 2026-12-31)
# name: (priority 0 = highest, period s (0 = back to back), starting gap s, floor gap s, pause after a 429 s). Rates from 2026-12-31:
# 0DTE every 0.5 s and ~35 requests/s in total drew no 429 all day.
SPEC = {"spy_0dte": (0, 0.5, 0.0, 0.0, 30), "spy_book": (1, 1, 0.05, 0.05, 60), "index": (1, 5, 0.2, 0.1, 60),
        "spy_1dte": (2, 2, 0.0, 0.0, 120), "spxw_0dte": (2, 5, 0.0, 0.0, 120), "bars": (3, 60, 0.3, 0.2, 300),
        "spy_0dte_bars": (3, 60, 0.3, 0.2, 300), "spy_all": (4, 0, 0.3, 0.2, 300), "qqq_iwm": (4, 0, 0.3, 0.2, 300),
        "index_chains": (5, 0, 0.3, 0.2, 300), "stock_chains": (6, 0, 0.3, 0.2, 300)}
PARALLEL = {"spy_0dte", "spy_1dte", "spxw_0dte"}   # their batches go out at once (one sweep in ~0.2 s)
STOCKS = ["NVDA", "TSLA", "AAPL", "AMD", "AMZN", "META", "MSFT", "GOOGL", "AVGO", "PLTR", "MSTR", "COIN", "TLT", "GLD", "SLV", "XLF", "SMH",
          "TQQQ", "DIA"]
REQ_COLS = ["sent_utc", "ms", "status", "stream", "kind", "gap", "note"]


class Stopped(Exception):
    """The hub is stopping (not StopIteration: that breaks inside the thread pool's map)."""


def now_utc(t=None):
    return datetime.fromtimestamp(time.time() if t is None else t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def flat(v): return json.dumps(v) if isinstance(v, (dict, list)) else v


class Hub:
    """Shared state of all streams: the stop flag, 429 pauses by priority, the request log, and the files."""
    def __init__(self, rh, day, ddir, log):
        self.rh, self.day, self.dir, self.log = rh, day, Path(ddir) / "streams", log
        self.dir.mkdir(parents=True, exist_ok=True)
        self.stop = threading.Event(); self.lock = threading.Lock()
        self.paused_until = {}          # priority -> time: a 429 anywhere pauses that priority and all lower ones
        self.reqs = []; self.streams = []; self.stats = {}; self.part_rows = {}

    def throttled(self, prio, pause):
        """A 429 at priority `prio` pauses that priority for `pause` s and every lower priority 30 s longer per step."""
        with self.lock:
            until = time.time() + pause
            for p in range(prio, 10): self.paused_until[p] = max(self.paused_until.get(p, 0), until + 30 * (p - prio))

    def wait_pause(self, prio):
        while not self.stop.is_set() and (d := self.paused_until.get(prio, 0) - time.time()) > 0: time.sleep(min(d, 1))

    def start(self, names=None):
        mk = {"spy_0dte": Spy0DTE, "spy_book": Book, "index": Index, "spy_1dte": Spy1DTE, "spxw_0dte": SPXW0DTE, "qqq_iwm": QqqIwm,
              "bars": Bars, "spy_0dte_bars": OptionBars, "spy_all": SpyAll, "index_chains": IndexChains, "stock_chains": StockChains}
        for n in names or SPEC:
            s = mk[n](self, n); self.streams.append(s)
            threading.Thread(target=s.run, name=n, daemon=True).start()
        self.log(f"streams started: {', '.join(s.name for s in self.streams)}")

    def finish(self, timeout=60):
        self.stop.set(); t = time.time() + timeout
        for s in self.streams:
            s.done.wait(max(0, t - time.time()))
        self.flush()

    def flush(self):
        """Seal every stream's buffered rows into a new gzipped part (never rewritten). Returns the new part paths."""
        stamp = datetime.now(ET).strftime("%H%M%S"); parts = []
        for s in self.streams:
            parts += s.flush(stamp)
        with self.lock: reqs, self.reqs = self.reqs, []
        if reqs:
            p = self.dir / "requests" / f"{stamp}.csv.gz"; p.parent.mkdir(exist_ok=True)
            with gzip.open(p, "wt", newline="") as fh:
                w = csv.DictWriter(fh, REQ_COLS); w.writeheader(); w.writerows(reqs)
            parts.append(p)
            for r in reqs:
                k = f"{r['stream']} {r['status']}"; self.stats[k] = self.stats.get(k, 0) + 1
            self.part_rows[str(p)] = len(reqs)
        (self.dir / "status.json").write_text(json.dumps(dict(updated_utc=now_utc(), requests=self.stats,
                                                              streams={s.name: s.status() for s in self.streams}), indent=1) + "\n")
        return parts


class Stream:
    def __init__(self, hub, name):
        self.hub, self.name = hub, name; self.rh = hub.rh.clone()
        self.prio, self.period, self.gap, self.floor, self.penalty = SPEC[name]
        self.last_req = 0.0; self.quiet_since = time.time(); self.n429 = 0; self.batch = 200
        self.writers = {}; self.sweeps = []; self.tl = threading.local(); self.pool = ThreadPoolExecutor(8) if name in PARALLEL else None; self.n_sweeps = 0; self.errors = 0; self.state = "starting"; self.done = threading.Event()
        self.blk = threading.Lock(); self.info = {}

    def log(self, msg): self.hub.log(f"[{self.name}] {msg}")

    def status(self):
        return dict(state=self.state, sweeps=self.n_sweeps, errors=self.errors, throttles=self.n429, gap=round(self.gap, 3), batch=self.batch, **self.info)

    # ---- throttled GET with timing ----
    def client(self):
        """Per-thread Robinhood client (same token and refresh lock): the parallel batches of a sweep each use their own."""
        if self.pool is None: return self.rh
        c = getattr(self.tl, "c", None)
        if c is None: c = self.tl.c = self.rh.clone()
        return c

    def get(self, path, params=None, kind=""):
        url = path if path.startswith("http") else API + path; rc = self.client()
        for attempt in range(6):
            self.hub.wait_pause(self.prio)
            if self.hub.stop.is_set() and kind != "final": raise Stopped
            wait = self.last_req + self.gap - time.time()
            if wait > 0: time.sleep(wait)
            self.last_req = t0 = time.time()
            try:
                rc._auth(); r = rc.s.get(url, params=params, timeout=20)
            except Exception as e:
                self._req(t0, "ERR", kind, str(e)[:80]); time.sleep(min(10, 2 ** attempt)); continue
            t1 = time.time(); self._req(t0, r.status_code, kind, r.headers.get("Retry-After", ""), t1)
            if r.status_code == 401 and attempt < 2:
                rc.refresh(rc.s.headers["Authorization"].split(" ", 1)[-1]); continue
            if r.status_code == 429:
                self.n429 += 1; self.quiet_since = time.time(); self.gap = min(self.gap * 2, 30)
                pause = max(self.penalty, int(float(r.headers.get("Retry-After") or 0)))
                self.log(f"429 THROTTLED ({kind}): pausing priority {self.prio}+ for {pause}s; gap now {self.gap:.2f}s")
                self.hub.throttled(self.prio, pause); continue
            if r.status_code >= 500:
                time.sleep(min(30, 2 ** attempt)); continue
            if r.status_code >= 400:
                raise RuntimeError(f"HTTP {r.status_code} {url}: {r.text[:150]}")
            if time.time() - self.quiet_since > 600 and self.gap > self.floor:   # 10 quiet minutes: tighten 20%
                self.gap = max(self.floor, self.gap * 0.8); self.quiet_since = time.time() - 300
            return t0, t1, r.json()
        raise RuntimeError(f"gave up after retries: {url}")

    def _req(self, t0, status, kind, note, t1=None):
        with self.hub.lock:
            self.hub.reqs.append(dict(sent_utc=now_utc(t0), ms=int(((t1 or time.time()) - t0) * 1000), status=status, stream=self.name,
                                      kind=kind, gap=round(self.gap, 3), note=note))

    def add(self, stem, row):
        """Rows go straight into an open gzip part (no big buffers at these rates); flush() seals the parts."""
        with self.blk:
            w = self.writers.get(stem)
            if w is None:
                d = self.hub.dir / (self.name if stem == "quotes" else f"{self.name}_{stem}"); d.mkdir(exist_ok=True)
                p = d / f"open_{int(time.time() * 1000)}.csv.gz"; fh = gzip.open(p, "wt", newline="", compresslevel=5)
                dw = csv.DictWriter(fh, list(row), extrasaction="ignore"); dw.writeheader(); w = self.writers[stem] = [p, fh, dw, 0]
            w[2].writerow(row); w[3] += 1

    def flush(self, stamp):
        with self.blk: ws, self.writers = self.writers, {}; sw, self.sweeps = self.sweeps, []
        parts = []
        for stem, (p, fh, _, n) in ws.items():
            fh.close(); q = p.with_name(f"{stamp}.csv.gz"); p.rename(q); parts.append(q); self.hub.part_rows[str(q)] = n
        if sw:
            p = self.hub.dir / f"{self.name}_sweeps.csv"; new = not p.exists()
            with open(p, "a", newline="") as fh:
                w = csv.DictWriter(fh, ["start_utc", "end_utc", "asked", "answered", "requests"]); new and w.writeheader(); w.writerows(sw)
        return parts

    # ---- Robinhood reads ----
    def paginate(self, path, params):
        out = []; _, _, j = self.get(path, params, "instruments")
        while j:
            out += j.get("results", [])
            j = self.get(j["next"], None, "instruments")[2] if j.get("next") else None
        return out

    def instruments(self, chain, exp):
        rows = self.paginate("/options/instruments/", {"chain_id": chain, "expiration_dates": exp, "state": "active"})
        out = [dict(id=i["id"], strike=i["strike_price"], type=i["type"], exp=i["expiration_date"], chain_symbol=i.get("chain_symbol", ""),
                    occ_symbol=i.get("occ_symbol", ""), tradability=i.get("tradability", ""), issue_date=i.get("issue_date", ""),
                    sellout_datetime=i.get("sellout_datetime", ""), min_ticks=json.dumps(i.get("min_ticks")), seen_utc=now_utc()) for i in rows]
        for r in out: self.add("instruments", r)
        return out

    def quotes(self, insts, stem="quotes"):
        """One request per `batch` contracts (sent at once for the PARALLEL streams); every row keeps all of Robinhood's fields.
        Returns (asked, answered, requests)."""
        key = {i["id"]: i for i in insts}; ids = list(key); rows = []

        def one(chunk):
            try:
                t0, t1, j = self.get("/marketdata/options/", {"ids": ",".join(chunk)}, f"quotes{len(chunk)}")
            except RuntimeError as e:
                if len(chunk) > 40 and "HTTP 4" in str(e):
                    self.batch = 40; self.log(f"batch of {len(chunk)} refused ({str(e)[:80]}); using 40")
                    return sum((one(chunk[k:k + 40]) for k in range(0, len(chunk), 40)), [])
                raise
            out = []
            for q in j.get("results", []) or []:
                if not q: continue
                i = key.get(q.get("instrument_id") or q.get("instrument", "").rstrip("/").split("/")[-1], {})
                row = dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), exp=i.get("exp", ""), strike=i.get("strike", ""), type=i.get("type", ""))
                row.update({kk: flat(v) for kk, v in q.items() if kk != "instrument"})   # instrument = API URL of instrument_id
                self.add(stem, row); out.append(row)
            return out

        chunks = [ids[k:k + self.batch] for k in range(0, len(ids), self.batch)]
        for r in (self.pool.map(one, chunks) if self.pool and len(chunks) > 1 else map(one, chunks)): rows += r
        self.last_rows = rows
        return len(ids), len(rows), len(chunks)

    def equity_quotes(self, syms):
        t0, t1, j = self.get("/marketdata/quotes/", {"symbols": ",".join(syms)}, "equity_quote")
        for q in j.get("results", []) or []:
            if q: self.add("equity", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{k: flat(v) for k, v in q.items() if k != "instrument"}))

    def chain_of(self, sym):
        _, _, j = self.get("/instruments/", {"symbol": sym}, "meta"); iid = j["results"][0]["id"]
        _, _, c = self.get("/options/chains/", {"equity_instrument_ids": iid}, "meta")
        ch = sorted(c.get("results", []), key=lambda x: -len(x.get("expiration_dates", [])))
        return iid, ch[0]["id"], sorted(e for e in ch[0]["expiration_dates"] if e >= self.hub.day)

    # ---- loop ----
    def setup(self): pass
    def sweep(self): return None

    def run(self):
        try:
            for k in range(1000):   # a failed setup (network, a 5xx) is retried every 30 s, never given up for the day
                try:
                    self.setup(); break
                except (Stopped, AuthError):
                    raise
                except Exception as e:
                    self.state = f"setup retry {k + 1}: {str(e)[:100]}"; self.log(self.state)
                    if self.hub.stop.wait(30): raise Stopped
            self.state = "running"; self.log(f"ready: {json.dumps(self.info)[:300]}")
            while not self.hub.stop.is_set():
                t = time.time(); ws = now_utc(t)
                try:
                    r = self.sweep()
                    if r: self.sweeps.append(dict(start_utc=ws, end_utc=now_utc(), asked=r[0], answered=r[1], requests=r[2]))
                    self.n_sweeps += 1
                except Stopped:
                    break
                except AuthError:
                    raise
                except Exception as e:
                    self.errors += 1; self.log(f"sweep error: {str(e)[:200]}"); time.sleep(5)
                if self.period:   # on the clock: sweeps start at whole multiples of the period
                    nxt = (int(time.time() / self.period) + 1) * self.period
                    while not self.hub.stop.is_set() and time.time() < nxt: time.sleep(min(0.05, nxt - time.time()))
            self.state = "stopped"
        except Stopped:
            self.state = "stopped"
        except Exception as e:
            self.state = f"crashed: {str(e)[:120]}"; self.log(f"CRASH: {e}\n{traceback.format_exc()}")
        finally:
            self.done.set()


class Spy0DTE(Stream):
    def setup(self):
        self.insts = self.instruments(SPY_CHAIN, self.hub.day); self.info.update(contracts=len(self.insts))
        if not self.insts: raise RuntimeError(f"no SPY contracts expire {self.hub.day}")

    def sweep(self):
        self.equity_quotes(["SPY"]); a, n, q = self.quotes(self.insts); self.latest = self.last_rows; return a, n, q + 1


class Spy1DTE(Stream):
    def setup(self):
        _, _, exps = self.chain_of("SPY"); nxt = [e for e in exps if e > self.hub.day]
        self.insts = self.instruments(SPY_CHAIN, nxt[0]) if nxt else []; self.info.update(exp=nxt[0] if nxt else None, contracts=len(self.insts))

    def sweep(self): return self.quotes(self.insts) if self.insts else None


class SpyAll(Stream):
    def setup(self):
        _, _, exps = self.chain_of("SPY"); self.plan = []; later = [e for e in exps if e > self.hub.day]
        for e in later[1:]:   # today's and the next one have their own faster streams
            if self.hub.stop.is_set(): break
            self.plan.append((e, self.instruments(SPY_CHAIN, e)))
        self.info.update(expirations=len(self.plan), contracts=sum(len(p[1]) for p in self.plan))

    def sweep(self):
        a = n = q = 0
        for _, ii in self.plan:
            x = self.quotes(ii); a += x[0]; n += x[1]; q += x[2]
        return a, n, q


class QqqIwm(Stream):
    def setup(self):
        self.plan = []
        for sym in ("QQQ", "IWM"):
            _, ch, exps = self.chain_of(sym)
            for e in exps:
                if self.hub.stop.is_set(): break
                self.plan.append((f"{sym} {e}", self.instruments(ch, e)))
        self.info.update(sets=[p[0] for p in self.plan], contracts=sum(len(p[1]) for p in self.plan))

    def sweep(self):
        a = n = q = 0
        for _, ii in self.plan:
            x = self.quotes(ii); a += x[0]; n += x[1]; q += x[2]
        return a, n, q


class Book(Stream):
    SYMS = ("SPY", "QQQ", "IWM")

    def setup(self):
        self.ids = {}
        for s in self.SYMS:
            _, _, j = self.get("/instruments/", {"symbol": s}, "meta"); self.ids[s] = j["results"][0]["id"]

    def sweep(self):
        n = 0
        for s, iid in self.ids.items():
            try:
                t0, t1, j = self.get(f"/marketdata/pricebook/snapshots/{iid}/", None, "book")
                self.add("quotes", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), symbol=s, json=json.dumps(j))); n += 1
            except RuntimeError as e:
                if s != "SPY": self.ids = {k: v for k, v in self.ids.items() if k != s}; self.log(f"no book for {s}: {e}; dropped")
                else: raise
        return len(self.ids), n, n


class Index(Stream):
    def setup(self):
        self.ids = {}
        for sym in INDEXES:
            try:
                _, _, j = self.get("/indexes/", {"symbol": sym}, "meta"); r = j.get("results") or []
                if r: self.ids[sym] = r[0]["id"]
            except RuntimeError as e: self.log(f"index {sym}: {str(e)[:80]}")
        self.info.update(indexes=list(self.ids))

    def sweep(self):
        t0, t1, j = self.get("/marketdata/indexes/values/v1/", {"ids": ",".join(self.ids.values())}, "index_values"); n = 0
        items = (j.get("results") or j.get("data")) if isinstance(j, dict) else j   # {"status", "data": [{"status", "data": {...}}]}
        for q in items or []:
            if isinstance(q, dict) and isinstance(q.get("data"), dict): q = dict(q["data"], item_status=q.get("status"))
            if q: self.add("quotes", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **{k: flat(v) for k, v in q.items()})); n += 1
        self.equity_quotes(EQUITIES)
        return len(self.ids), n, 2


class SPXW0DTE(Stream):
    def setup(self):
        _, _, j = self.get("/indexes/", {"symbol": "SPX"}, "meta"); r = (j.get("results") or [{}])[0]; self.insts = []
        for ch in r.get("tradable_chain_ids") or []:
            _, _, c = self.get(f"/options/chains/{ch}/", None, "meta")
            if c.get("symbol") == "SPXW" and self.hub.day in c.get("expiration_dates", []):
                self.insts = self.instruments(ch, self.hub.day)
        self.info.update(contracts=len(self.insts))

    def sweep(self): return self.quotes(self.insts) if self.insts else None


class Bars(Stream):
    """Bars as Robinhood served them at each fetch: a row when a bar first appears or any of its values changes (first-seen)."""
    SETS = (("SPY", "minute", "day"), ("QQQ", "minute", "day"), ("IWM", "minute", "day"), ("SPY", "15second", "hour"))

    def setup(self): self.seen = {}

    def keep(self, key, t0, t1, b, **extra):
        v = tuple(b.get(k) for k in ("open_price", "high_price", "low_price", "close_price", "volume", "interpolated"))
        if self.seen.get(key) == v: return 0
        self.seen[key] = v
        self.add("quotes", dict(sent_utc=now_utc(t0), recv_utc=now_utc(t1), **extra, **{k: flat(x) for k, x in b.items()})); return 1

    def sweep(self):
        n = 0
        for sym, iv, span in self.SETS:
            t0, t1, j = self.get(f"/marketdata/historicals/{sym}/", {"interval": iv, "span": span, "bounds": "regular"}, f"bars_{iv}")
            for b in j.get("historicals", []): n += self.keep((sym, iv, b.get("begins_at")), t0, t1, b, symbol=sym, interval=iv)
        return len(self.SETS), len(self.SETS), len(self.SETS)


class OptionBars(Bars):
    def setup(self):
        self.seen = {}; self.insts = self.instruments(SPY_CHAIN, self.hub.day)

    def sweep(self):
        _, _, j = self.get("/marketdata/quotes/", {"symbols": "SPY"}, "equity_quote"); spot = float((j.get("results") or [{}])[0].get("last_trade_price") or 0)
        near = [i for i in self.insts if abs(float(i["strike"]) - spot) <= 5]; n = 0
        for i in near:
            t0, t1, h = self.get(f"/marketdata/options/historicals/{i['id']}/", {"interval": "minute", "span": "day"}, "option_bars")
            for b in h.get("data_points", []): self.keep((i["id"], b.get("begins_at")), t0, t1, b, instrument_id=i["id"], strike=i["strike"], type=i["type"])
            n += 1
        return len(near), n, n + 1


class ChainSet(Stream):
    """Every expiration of every chain of SYMS, swept back to back."""
    SYMS = ()

    def chains_for(self, sym):
        _, _, j = self.get("/instruments/", {"symbol": sym}, "meta"); iid = j["results"][0]["id"]
        _, _, c = self.get("/options/chains/", {"equity_instrument_ids": iid}, "meta"); return [x["id"] for x in c.get("results", [])]

    def setup(self):
        self.plan = []
        for sym in self.SYMS:
            try:
                for ch in self.chains_for(sym):
                    _, _, c = self.get(f"/options/chains/{ch}/", None, "meta")
                    for e in sorted(x for x in c.get("expiration_dates", []) if x >= self.hub.day):
                        if self.hub.stop.is_set(): return
                        self.plan.append((f"{c.get('symbol')} {e}", self.instruments(ch, e)))
            except (Stopped, AuthError):
                raise
            except Exception as e:
                self.log(f"{sym}: {str(e)[:120]}")
        self.info.update(expirations=len(self.plan), contracts=sum(len(p[1]) for p in self.plan))

    def sweep(self):
        a = n = q = 0
        for _, ii in self.plan:
            x = self.quotes(ii); a += x[0]; n += x[1]; q += x[2]
        return a, n, q


class IndexChains(ChainSet):
    SYMS = ("SPX", "XSP", "NDX", "RUT", "VIX")

    def chains_for(self, sym):
        _, _, j = self.get("/indexes/", {"symbol": sym}, "meta"); r = j.get("results") or []
        return list(r[0].get("tradable_chain_ids") or []) if r else []


class StockChains(ChainSet):
    SYMS = tuple(STOCKS)
