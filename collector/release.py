#!/usr/bin/env python3
"""Keeps the full-rate stream files (collector/streams.py) in one GitHub release per trading day: tag data-<day>.

They are far too big for git (the SPY 0DTE stream alone is about 200 MB a day gzipped), so they are release assets of this
public repository instead: free, kept as long as the release exists, and readable by anyone with `gh release download`.

During the session each part is uploaded as `<stream>__<HHMMSS>.csv.gz` (a killed job loses at most one part). After the close
`consolidate` joins each stream's parts into ONE file `<stream>.csv.gz` (rows in time order, one header), checks the row count,
deletes the parts, and writes data/<day>/streams/manifest.json (committed to main) listing every file with its rows and sha256.

  python collector/release.py upload <day> <file>...    # used by collect.py
  python collector/release.py consolidate <day>         # used by collect.py after the capture
  python collector/release.py download <day> [dir]     # anyone: fetch a day's files
"""
import csv, gzip, hashlib, json, os, subprocess, sys, tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO = os.environ.get("GITHUB_REPOSITORY", "pwoo32/alpha-desk-cloud")


def gh(*a, check=True):
    r = subprocess.run(["gh", *a, "-R", REPO], capture_output=True, text=True)
    if check and r.returncode: raise RuntimeError(f"gh {' '.join(a[:3])}: {r.stderr.strip()[:300]}")
    return r.stdout


def tag(day): return f"data-{day}"


def ensure(day):
    if subprocess.run(["gh", "release", "view", tag(day), "-R", REPO], capture_output=True).returncode:
        gh("release", "create", tag(day), "--title", f"Market data {day}", "--latest=false", "--target", "main",
           "--notes", f"Full-rate Robinhood quote streams for {day} (collector/streams.py). File list and row counts: "
                      f"data/{day}/streams/manifest.json on main once the day is consolidated.", check=False)


def asset_name(path):
    """data/<day>/streams/<stream>/<HHMMSS>.csv.gz -> <stream>__<HHMMSS>.csv.gz"""
    p = Path(path); return f"{p.parent.name}__{p.name}"


def upload(day, paths):
    """Upload parts (each renamed to its asset name). Returns the names uploaded; failures are raised for the caller to log."""
    paths = [Path(p) for p in paths if Path(p).exists()]
    if not paths: return []
    ensure(day); done = []
    with tempfile.TemporaryDirectory() as td:
        for p in paths:
            q = Path(td) / asset_name(p); os.link(p, q) if p.stat().st_dev == Path(td).stat().st_dev else q.write_bytes(p.read_bytes())
        for k in range(0, len(paths), 20):
            names = [str(Path(td) / asset_name(p)) for p in paths[k:k + 20]]
            gh("release", "upload", tag(day), *names, "--clobber"); done += [Path(n).name for n in names]
    return done


def assets(day):
    j = json.loads(gh("release", "view", tag(day), "--json", "assets") or "{}")
    return {a["name"]: a for a in j.get("assets", [])}


def consolidate(day, log=print):
    ddir = ROOT / "data" / day / "streams"; ddir.mkdir(parents=True, exist_ok=True)
    have = assets(day); groups = {}
    for n in have:
        if "__" in n: groups.setdefault(n.split("__")[0], []).append(n)
    man_path = ddir / "manifest.json"; man = json.loads(man_path.read_text()) if man_path.exists() else {"files": {}}
    with tempfile.TemporaryDirectory() as td:
        td = Path(td)
        for stream, names in sorted(groups.items()):
            names.sort(key=lambda n: n.split("__")[1])
            prev = td / f"{stream}.csv.gz"
            if f"{stream}.csv.gz" in have:   # a later run adds to an earlier consolidated file
                gh("release", "download", tag(day), "-p", f"{stream}.csv.gz", "-D", str(td / "old"), "--clobber")
                names = ["old/" + f"{stream}.csv.gz"] + names
            for n in names:
                if not n.startswith("old/"): gh("release", "download", tag(day), "-p", n, "-D", str(td / "parts"), "--clobber")
            cols, total = [], 0
            srcs = [td / n if n.startswith("old/") else td / "parts" / n for n in names]
            for s in srcs:
                with gzip.open(s, "rt", newline="") as fh:
                    for c in next(csv.reader(fh), []):
                        if c not in cols: cols.append(c)
            with gzip.open(prev, "wt", newline="") as out:
                w = csv.DictWriter(out, cols, extrasaction="ignore"); w.writeheader()
                for s in srcs:
                    with gzip.open(s, "rt", newline="") as fh:
                        for r in csv.DictReader(fh): w.writerow(r); total += 1
            with gzip.open(prev, "rt", newline="") as fh: check = sum(1 for _ in fh) - 1
            if check != total: raise RuntimeError(f"{stream}: wrote {total} rows but read back {check}; parts kept")
            gh("release", "upload", tag(day), str(prev), "--clobber")
            for n in names:
                if not n.startswith("old/"): gh("release", "delete-asset", tag(day), n, "-y", check=False)
            man["files"][f"{stream}.csv.gz"] = dict(rows=total, bytes=prev.stat().st_size, columns=cols,
                                                    sha256=hashlib.sha256(prev.read_bytes()).hexdigest())
            log(f"consolidated {stream}: {len(names)} parts, {total} rows, {prev.stat().st_size / 1e6:.1f} MB")
    man.update(day=day, release=tag(day), url=f"https://github.com/{REPO}/releases/tag/{tag(day)}")
    man_path.write_text(json.dumps(man, indent=1) + "\n")
    return man


def download(day, dest=None):
    dest = Path(dest or ROOT / "data" / day / "streams" / "files"); dest.mkdir(parents=True, exist_ok=True)
    gh("release", "download", tag(day), "-D", str(dest), "--clobber"); return dest


if __name__ == "__main__":
    cmd, day, *rest = sys.argv[1:] + [None] * (2 - len(sys.argv[1:]))
    if cmd == "upload": print(upload(day, rest))
    elif cmd == "consolidate": print(json.dumps(consolidate(day), indent=1)[:2000])
    elif cmd == "download": print("saved to", download(day, rest[0] if rest else None))
    else: print(__doc__)
