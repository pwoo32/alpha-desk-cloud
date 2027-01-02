#!/usr/bin/env python3
"""Keeps the full-rate stream files (collector/streams.py) in one GitHub release per trading day: tag data-<day>.

They are far too big for git (the SPY 0DTE stream alone is about 200 MB a day gzipped), so they are release assets of this
public repository instead: free, kept as long as the release exists, and readable by anyone with `gh release download`.

During the session every 5-minute batch of parts is uploaded as one tar `parts__<ms>.tar` (a killed job loses at most one batch). After the close
`consolidate` joins each stream's parts into ONE file `<stream>.csv.gz` (rows in time order, one header), checks the row count,
deletes the parts, and writes data/<day>/streams/manifest.json (committed to main) listing every file with its rows and sha256.

  python collector/release.py upload <day> <file>...    # used by collect.py
  python collector/release.py consolidate <day>         # used by collect.py after the capture
  python collector/release.py download <day> [dir]     # anyone: fetch a day's files
"""
import csv, gzip, hashlib, json, os, subprocess, sys, tarfile, tempfile, time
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


def upload(day, paths):
    """Upload sealed parts as ONE tar asset parts__<epoch ms>.tar (a release holds at most 1000 assets; members keep their
    <stream>/<HHMMSS>.csv.gz paths). Returns the asset name; failures are raised for the caller to log."""
    paths = [Path(p) for p in paths if Path(p).exists()]
    if not paths: return None
    ensure(day)
    with tempfile.TemporaryDirectory() as td:
        tp = Path(td) / f"parts__{int(time.time() * 1000)}.tar"
        with tarfile.open(tp, "w") as tar:
            for p in paths: tar.add(p, arcname=f"{p.parent.name}/{p.name}")
        gh("release", "upload", tag(day), str(tp), "--clobber")
        return tp.name


def assets(day):
    j = json.loads(gh("release", "view", tag(day), "--json", "assets") or "{}")
    return {a["name"]: a for a in j.get("assets", [])}


def consolidate(day, log=print):
    """Join every part (in parts__*.tar assets, or older <stream>__<HHMMSS>.csv.gz / <worker>__<HHMMSS>.tar assets) into one
    <stream>.csv.gz per stream, check the row count, delete the parts and write data/<day>/streams/manifest.json."""
    ddir = ROOT / "data" / day / "streams"; ddir.mkdir(parents=True, exist_ok=True)
    have = assets(day); man_path = ddir / "manifest.json"; man = json.loads(man_path.read_text()) if man_path.exists() else {"files": {}}
    parts_assets = sorted(n for n in have if "__" in n)
    with tempfile.TemporaryDirectory() as td:
        td = Path(td); pd = td / "parts"; pd.mkdir()
        groups = {}
        for n in parts_assets:
            gh("release", "download", tag(day), "-p", n, "-D", str(td / "dl"), "--clobber"); f = td / "dl" / n
            if n.endswith(".tar"):
                with tarfile.open(f) as tar:
                    for m in tar.getmembers():
                        if not m.isfile() or not m.name.endswith(".csv.gz") or ".." in m.name or m.name.startswith("/"): continue
                        stream = m.name.split("/")[0]; dst = pd / stream / f"{n[:-4]}_{Path(m.name).name}"; dst.parent.mkdir(exist_ok=True)
                        with tar.extractfile(m) as src: dst.write_bytes(src.read())
                        groups.setdefault(stream, []).append(dst)
            else:
                stream = n.split("__")[0]; dst = pd / stream / n.split("__")[1]; dst.parent.mkdir(exist_ok=True); f.rename(dst)
                groups.setdefault(stream, []).append(dst)
            f.unlink(missing_ok=True)
        for stream, srcs in sorted(groups.items()):
            srcs.sort(key=lambda p: p.name.split("_")[-1])   # <HHMMSS>.csv.gz: time order
            if f"{stream}.csv.gz" in have:   # a later run adds to an earlier consolidated file
                gh("release", "download", tag(day), "-p", f"{stream}.csv.gz", "-D", str(td / "old"), "--clobber"); srcs = [td / "old" / f"{stream}.csv.gz"] + srcs
            cols, total = [], 0
            for s_ in srcs:
                with gzip.open(s_, "rt", newline="") as fh:
                    cols += [c for c in next(csv.reader(fh), []) if c not in cols]
            out = td / f"{stream}.csv.gz"
            with gzip.open(out, "wt", newline="") as o:
                w = csv.DictWriter(o, cols, extrasaction="ignore"); w.writeheader()
                for s_ in srcs:
                    with gzip.open(s_, "rt", newline="") as fh:
                        for r in csv.DictReader(fh): w.writerow(r); total += 1
            with gzip.open(out, "rt", newline="") as fh: check = sum(1 for _ in csv.reader(fh)) - 1
            if check != total: raise RuntimeError(f"{stream}: wrote {total} rows but read back {check}; parts kept")
            gh("release", "upload", tag(day), str(out), "--clobber")
            man["files"][f"{stream}.csv.gz"] = dict(rows=total, bytes=out.stat().st_size, columns=cols, sha256=hashlib.sha256(out.read_bytes()).hexdigest())
            log(f"consolidated {stream}: {len(srcs)} parts, {total} rows, {out.stat().st_size / 1e6:.1f} MB"); out.unlink()
            for p in srcs: p.unlink(missing_ok=True)
        for n in parts_assets: gh("release", "delete-asset", tag(day), n, "-y", check=False)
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
