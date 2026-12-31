#!/usr/bin/env python3
"""ONE-OFF: folds 2026-12-31's trial capture (branches trial-data... named wide-data/<worker>) into the collector's stream layout,
so that day sits in the same dataset as every later day: release data-2026-12-31 with one file per stream + manifest.json, and
data/2026-12-31/streams/<stream>_sweeps.csv.

  python collector/fold_trial_day.py <dir with one checkout per worker: spy0 spy0b spyall others index> [--upload]
"""
import csv, gzip, hashlib, json, sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DAY = "2026-12-31"
# trial folder -> stream name (same names collect.py uses from Jan 4)
MAP = {("spy0", "quotes"): "spy_0dte", ("spy0b", "quotes"): "spy_0dte", ("spy0", "equity_quotes"): "spy_0dte_equity",
       ("spy0b", "equity_quotes"): "spy_0dte_equity", ("spy0", "book"): "spy_book", ("spy0b", "book"): "spy_book",
       ("spy0", "instruments"): "spy_0dte_instruments", ("spyall", "quotes"): "spy_all", ("spyall", "instruments"): "spy_all_instruments",
       ("others", "quotes"): "qqq_iwm", ("others", "instruments"): "qqq_iwm_instruments", ("index", "index_values"): "index",
       ("index", "equity_quotes"): "index_equity", ("index", "spx_quotes"): "spxw_0dte", ("index", "instruments"): "index_instruments"}
DROP = {"instrument"}   # the API URL of instrument_id (the collector drops it too)


def rows_of(files):
    for f in files:
        with gzip.open(f, "rt", newline="") as fh:
            for r in csv.DictReader(fh): yield {k: v for k, v in r.items() if k not in DROP}


def main(src, upload=False):
    src = Path(src); out = ROOT / "data" / DAY / "streams"; files_dir = out / "files"; files_dir.mkdir(parents=True, exist_ok=True)
    groups, by_worker = {}, {}
    for (w, sub), stream in MAP.items():
        fs = sorted((src / w / "data" / DAY / w / sub).glob("*.csv.gz")); groups.setdefault(stream, []).extend(fs)
        if stream == "spy_0dte": by_worker[w] = fs
    man = {"day": DAY, "note": "folded from the 2026-12-31 trial capture (separate jobs, 09:53 ET on; second 0DTE job from about 10:01 ET, "
                              "so the 0DTE chain is about every 5 s from then; index values from about 10:05 ET)", "files": {}}
    for stream, files in groups.items():
        if not files: continue
        rows = list(rows_of(files)); rows.sort(key=lambda r: r.get("sent_utc", r.get("seen_utc", "")))
        cols = []
        for r in rows:
            cols += [c for c in r if c not in cols]
        p = files_dir / f"{stream}.csv.gz"
        with gzip.open(p, "wt", newline="") as fh:
            w = csv.DictWriter(fh, cols, extrasaction="ignore"); w.writeheader(); w.writerows(rows)
        man["files"][p.name] = dict(rows=len(rows), bytes=p.stat().st_size, columns=cols, sha256=hashlib.sha256(p.read_bytes()).hexdigest())
        print(f"{stream}: {len(files)} parts, {len(rows)} rows, {p.stat().st_size / 1e6:.1f} MB", flush=True)
        if stream == "spy_0dte": sweeps(by_worker, out)
    reqs = []
    for w in ("spy0", "spy0b", "spyall", "others", "index"):
        for f in (src / w / "data" / DAY / w).glob("requests.csv"):
            reqs += [dict(r, stream=w) for r in csv.DictReader(open(f))]
    reqs.sort(key=lambda r: r["sent_utc"]); p = files_dir / "requests.csv.gz"
    with gzip.open(p, "wt", newline="") as fh:
        w = csv.DictWriter(fh, ["sent_utc", "ms", "status", "stream", "kind", "gap", "note"], extrasaction="ignore"); w.writeheader(); w.writerows(reqs)
    man["files"][p.name] = dict(rows=len(reqs), bytes=p.stat().st_size, sha256=hashlib.sha256(p.read_bytes()).hexdigest())
    from collections import Counter
    man["requests_by_status"] = dict(Counter(f"{r['stream']} {r['status']}" for r in reqs))
    man["release"] = f"data-{DAY}"; man["url"] = f"https://github.com/pwoo32/alpha-desk-cloud/releases/tag/data-{DAY}"
    (out / "manifest.json").write_text(json.dumps(man, indent=1) + "\n")
    if upload:
        import release
        release.ensure(DAY)
        for p in sorted(files_dir.glob("*.csv.gz")):
            release.gh("release", "upload", release.tag(DAY), str(p), "--clobber"); print("uploaded", p.name, flush=True)


def sweeps(by_worker, out):
    """A 0DTE sweep = the rows of one pass over every contract by one job: consecutive rows less than 3 s apart."""
    sw = []
    for w, fs in by_worker.items(): sw += _sweeps(sorted(rows_of(fs), key=lambda r: r["sent_utc"]))
    sw.sort(key=lambda s: s["start"]); asked = 650
    with open(out / "spy_0dte_sweeps.csv", "w", newline="") as fh:
        w = csv.writer(fh); w.writerow(["start_utc", "end_utc", "asked", "answered", "requests"])
        for s in sw: w.writerow([s["start"], s["end"], asked, s["n"], ""])
    print(f"spy_0dte sweeps: {len(sw)}, short sweeps {sum(s['n'] < asked for s in sw)}", flush=True)


def _sweeps(rows):
    sw, cur = [], None
    for r in rows:
        t = datetime.fromisoformat(r["sent_utc"].replace("Z", "+00:00")).timestamp()
        if cur and t - cur["last"] < 3: cur["n"] += 1; cur["last"] = t; cur["end"] = r["recv_utc"]; continue
        if cur: sw.append(cur)
        cur = dict(start=r["sent_utc"], end=r["recv_utc"], last=t, n=1)
    if cur: sw.append(cur)
    return sw


if __name__ == "__main__":
    main(sys.argv[1], "--upload" in sys.argv)
