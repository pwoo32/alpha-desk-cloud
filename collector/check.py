#!/usr/bin/env python3
"""Completeness check: compares what was saved for a trading day with what should have been, by minute and by contract.

  python collector/check.py <day> [--upto HH:MM] [--strict]   # writes data/<day>/completeness.md + .json; --strict exits 1 on any gap

What it checks (only files on main, so it runs anywhere, any time, also mid-session with --upto):
  spy_1m.csv          a bar for every session minute
  ticks.csv           a snapshot every minute, with every contract within +/-$15 of SPY
  chain_1m/           a snapshot every minute with EVERY listed 0DTE contract
  streams/*_sweeps    every stream sweep slot (spy_0dte every 5 s, ...) captured, each sweep answered for every contract asked;
                      a hole longer than 3 periods is a gap
  manifest.json       after the close: each stream file's row count equals the contracts answered in its sweeps
  capture_done.txt    after the close: every capture step succeeded
  ext/*_polls.csv     extended hours (collector/extended.py): a poll every second through this day's premarket, the overnight
                      that ended this morning and the previous trading day's after hours; a hole longer than 5 s is a gap
collect.py runs it at every 30-min push (the result is on main within 30 min of a gap) and after the close; watch.py reads it
during the session and fails the watch job (GitHub emails the owner) when there is a gap.
"""
import argparse, csv, glob, gzip, json, sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
ET = ZoneInfo("America/New_York")
PERIOD = {"spy_0dte": 0.5, "spy_book": 1, "index": 5, "spy_1dte": 2, "spxw_0dte": 5, "bars": 60, "spy_0dte_bars": 60}
QUOTE_STREAMS = ("spy_0dte", "spy_1dte", "spxw_0dte", "spy_all", "qqq_iwm", "index_chains", "stock_chains")
HOLE_MIN_S = 5   # a hole is longer than 3 periods AND longer than this
EXT_SINCE = "2027-01-03"   # first extended-hours window the collector runs (Sunday night before Jan 4)


def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00"))


def session(ddir, day):
    close = "16:00"
    for m in ("started_am.txt", "started_pm.txt"):
        p = ddir / m
        if p.exists() and "close " in p.read_text(): close = p.read_text().split("close ")[1].strip()[:5]
    o = datetime.fromisoformat(f"{day}T09:30:00").replace(tzinfo=ET); c = datetime.fromisoformat(f"{day}T{close}:00").replace(tzinfo=ET)
    return o, c


def minutes(o, c): return [o + timedelta(minutes=k) for k in range(int((c - o).total_seconds() // 60))]


def fmt_runs(mins):
    """[datetime,...] -> '09:31-09:33, 10:05' (ET)."""
    out, run = [], []
    for m in sorted(mins):
        if run and (m - run[-1]).total_seconds() > 60: out.append(run); run = []
        run.append(m)
    if run: out.append(run)
    f = lambda d: d.astimezone(ET).strftime("%H:%M")
    return ", ".join(f(r[0]) if len(r) == 1 else f"{f(r[0])}-{f(r[-1])}" for r in out)


def run(day, upto=None, write=True):
    ddir = ROOT / "data" / day; o, c = session(ddir, day); now = datetime.now(timezone.utc)
    end = min(c, datetime.fromisoformat(f"{day}T{upto}:00").replace(tzinfo=ET)) if upto else c
    if not upto and now < c: end = min(c, now - timedelta(minutes=2))
    want = [m for m in minutes(o, c) if m < end]
    gaps, notes, rep = [], [], {"day": day, "checked_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "through_et": end.astimezone(ET).strftime("%H:%M")}

    # SPY 1-min bars
    p = ddir / "spy_1m.csv"
    have = {ts(r["ts"]) for r in csv.DictReader(open(p))} if p.exists() else set()
    miss = [m for m in want if m not in have]; rep["spy_1m"] = dict(expected=len(want), have=len(want) - len(miss))
    if miss: gaps.append(f"spy_1m.csv: {len(miss)} of {len(want)} minutes missing ({fmt_runs(miss)[:300]})")

    # ticks.csv (+/-$15) and chain_1m (every contract), per minute
    n_listed = 0
    q = ddir / "quotes.csv"
    if q.exists(): n_listed = sum(1 for _ in open(q)) - 1
    for name, rows in (("ticks.csv", _rows(ddir / "ticks.csv")), ("chain_1m", _chain_rows(ddir))):
        snaps = Counter(r["snap_utc"] for r in rows); per = {}
        for sn, k in snaps.items():   # per minute: the largest snapshot (two jobs can both snap the hand-off minute)
            t = ts(sn).replace(second=0, microsecond=0); per[t] = max(per.get(t, 0), k)
        if name == "chain_1m": n_listed = max(n_listed, max(per.values(), default=0))
        miss = [m for m in want if per.get(m, 0) == 0]
        thin = [m for m in want if name == "chain_1m" and 0 < per.get(m, 0) < n_listed]
        rep[name] = dict(expected_minutes=len(want), minutes_with_data=len(want) - len(miss), contracts_per_minute=n_listed if name == "chain_1m" else None,
                         incomplete_minutes=len(thin))
        if miss: gaps.append(f"{name}: {len(miss)} of {len(want)} minutes missing ({fmt_runs(miss)[:300]})")
        if thin: gaps.append(f"{name}: {len(thin)} minutes with fewer than all {n_listed} contracts ({fmt_runs(thin)[:300]})")

    # streams: every sweep slot, every contract
    rep["streams"] = {}
    for sw in sorted((ddir / "streams").glob("*_sweeps.csv")):
        st = sw.name[:-len("_sweeps.csv")]; rows = list(csv.DictReader(open(sw))); per = PERIOD.get(st)
        starts = sorted(ts(r["start_utc"]) for r in rows); short = [r for r in rows if int(r["answered"] or 0) < int(r["asked"] or 0)]
        info = dict(sweeps=len(rows), answered=sum(int(r["answered"] or 0) for r in rows), incomplete_sweeps=len(short))
        if per:
            s0, s1 = o - timedelta(minutes=1), min(end + timedelta(minutes=16) if not upto and now > c else end, now)
            slots = max(1, int((s1 - s0).total_seconds() / per)); info.update(period_s=per, expected_sweeps=slots, coverage=round(min(1, len(rows) / slots), 4))
            holes = []
            pts = [s0] + [t for t in starts if s0 <= t <= s1] + [s1]
            for a, b in zip(pts, pts[1:]):
                if (b - a).total_seconds() > max(3 * per, HOLE_MIN_S): holes.append((a, b))
            info["holes"] = [f"{a.astimezone(ET).strftime('%H:%M:%S')}-{b.astimezone(ET).strftime('%H:%M:%S')} ({(b - a).total_seconds():.0f}s)" for a, b in holes]
            if holes: gaps.append(f"streams/{st}: {len(holes)} holes longer than {max(3 * per, HOLE_MIN_S)}s: {', '.join(info['holes'][:12])}")
        elif rows:
            d = sorted((ts(r["end_utc"]) - ts(r["start_utc"])).total_seconds() for r in rows); info["median_sweep_s"] = d[len(d) // 2]
        if short: gaps.append(f"streams/{st}: {len(short)} sweeps answered fewer contracts than asked")
        rep["streams"][st] = info
    if not rep["streams"]: notes.append("no stream sweep logs on main yet (streams start with the collector)")
    up = ddir / "streams" / "uploads.csv"
    if up.exists():
        rows = defaultdict(int)
        for r in csv.DictReader(open(up)): rows[r["stream"]] += int(r["rows"] or 0)
        rep["uploaded_rows"] = dict(rows)
        for st, info in rep["streams"].items():
            if now > c + timedelta(minutes=30) and st in QUOTE_STREAMS and rows.get(st, 0) < info["answered"]:
                gaps.append(f"release {st}: {rows[st]} rows uploaded but the sweeps answered {info['answered']} (an upload failed?)")
    man = ddir / "streams" / "manifest.json"
    if man.exists():
        m = json.loads(man.read_text()); rep["manifest"] = {k: v["rows"] for k, v in m.get("files", {}).items()}
        for st, info in rep["streams"].items():
            f = m["files"].get(f"{st}.csv.gz")
            if st in QUOTE_STREAMS and f and f["rows"] < info["answered"]:
                gaps.append(f"release {st}.csv.gz has {f['rows']} rows but the sweeps answered {info['answered']}")
    elif not up.exists() and now > c + timedelta(minutes=30) and rep["streams"]:
        gaps.append("no stream uploads recorded (streams/uploads.csv missing)")

    # extended hours: premarket of this day, the overnight that ends this morning, the after hours of the previous trading day
    rep["extended"] = {}
    try:
        import extended
        d0 = datetime.fromisoformat(day).date(); prev = d0 - timedelta(days=1)
        while not extended.is_trading(prev.isoformat()) and (d0 - prev).days < 7: prev -= timedelta(days=1)
        todo = [(day, 0), ((d0 - timedelta(days=1)).isoformat(), 2), (prev.isoformat(), 1)]
        for anchor, i in todo:
            name = extended.NAMES[i]; a, b = extended.windows(anchor)[i]
            if i == 1 and not extended.is_trading(anchor): continue
            if i in (0, 2) and not extended.is_trading(day): continue
            if b > now.timestamp(): continue   # not over yet
            f = ROOT / "data" / anchor / "ext" / f"{name}_polls.csv"; key = f"{name} ({anchor})"
            if not f.exists():
                if anchor >= EXT_SINCE: gaps.append(f"extended hours {key}: no poll log (data/{anchor}/ext/{name}_polls.csv)")
                continue
            starts = sorted(ts(r["start_utc"]).timestamp() for r in csv.DictReader(open(f)))
            pts = [a] + [t for t in starts if a <= t <= b] + [b]; holes = [(x, y) for x, y in zip(pts, pts[1:]) if y - x > HOLE_MIN_S]
            info = dict(polls=len(starts), expected=int(b - a), coverage=round(min(1, len(starts) / max(1, b - a)), 4),
                        holes=[f"{datetime.fromtimestamp(x, ET).strftime('%H:%M:%S')}-{datetime.fromtimestamp(y, ET).strftime('%H:%M:%S')} ({y - x:.0f}s)" for x, y in holes])
            rep["extended"][key] = info
            if holes: gaps.append(f"extended hours {key}: {len(holes)} holes longer than {HOLE_MIN_S}s: {', '.join(info['holes'][:8])}")
    except Exception as e:
        notes.append(f"extended-hours check failed: {e}")

    # after-close capture
    cd = ddir / "capture_done.txt"
    if cd.exists():
        res = json.loads(cd.read_text()); bad = {k: v for k, v in res.items() if str(v).startswith("FAILED")}
        rep["capture"] = "ok" if not bad else bad
        if bad: gaps.append(f"after-close capture steps failed: {', '.join(bad)}")
    elif now > c + timedelta(minutes=30): gaps.append("after-close capture missing (no capture_done.txt)")

    rep.update(gaps=gaps, notes=notes, verdict="COMPLETE" if not gaps else f"GAPS ({len(gaps)})")
    if write:
        (ddir / "completeness.json").write_text(json.dumps(rep, indent=1, default=str) + "\n")
        md = [f"# Completeness {day} (through {rep['through_et']} ET): {rep['verdict']}", ""]
        md += [f"- GAP: {g}" for g in gaps] or ["- every expected minute, contract and sweep is present"]
        md += [f"- note: {n}" for n in notes] + ["", "| stream | sweeps | expected | coverage | holes | incomplete sweeps |", "|---|---|---|---|---|---|"]
        for st, i in rep["streams"].items():
            md.append(f"| {st} | {i['sweeps']} | {i.get('expected_sweeps', '-')} | {i.get('coverage', '-')} | {len(i.get('holes', []))} | {i['incomplete_sweeps']} |")
        md += [f"| extended {k} | {i['polls']} | {i['expected']} | {i['coverage']} | {len(i['holes'])} | - |" for k, i in rep["extended"].items()]
        md += ["", f"spy_1m {rep['spy_1m']}", f"ticks {rep['ticks.csv']}", f"chain_1m {rep['chain_1m']}"]
        (ddir / "completeness.md").write_text("\n".join(md) + "\n")
    return rep


def _rows(p):
    if not p.exists(): return []
    with open(p, newline="") as fh: return list(csv.DictReader(fh))


def _chain_rows(ddir):
    out = []
    for f in sorted(glob.glob(str(ddir / "chain_1m" / "*.csv.gz"))):
        with gzip.open(f, "rt", newline="") as fh: out += [{"snap_utc": r["snap_utc"]} for r in csv.DictReader(fh)]
    raw = ddir / "chain_1m.csv"   # not yet sealed (mid-session, on the runner)
    if raw.exists(): out += [{"snap_utc": r["snap_utc"]} for r in _rows(raw)]
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("day"); ap.add_argument("--upto"); ap.add_argument("--strict", action="store_true")
    a = ap.parse_args(); r = run(a.day, a.upto)
    print((ROOT / "data" / a.day / "completeness.md").read_text())
    if a.strict and r["gaps"]: sys.exit(1)
