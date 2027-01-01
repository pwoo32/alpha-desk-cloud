#!/usr/bin/env python3
"""Can ONE runner hold the collector's stream rates? Runs every stream of streams.py for real against Robinhood (read-only) on this
machine, with next trading day's SPY expiry standing in for 0DTE (markets closed), and prints each minute: requests/s by stream,
429s, sweep counts, CPU and memory. Never refreshes the token. Writes parts to a temp dir and uploads nothing.

  python collector/loadtest.py --day 2027-01-04 --minutes 15
"""
import argparse, json, os, resource, sys, tempfile, time
from pathlib import Path
HERE = Path(__file__).resolve().parent; sys.path.insert(0, str(HERE))
import rh, streams


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--day", required=True); ap.add_argument("--minutes", type=int, default=15); a = ap.parse_args()
    def no_refresh(self): raise rh.AuthError("load test never refreshes the token")
    rh.RH._refresh = no_refresh
    td = Path(tempfile.mkdtemp()); hub = streams.Hub(rh.RH(), a.day, td, lambda m: print(time.strftime("%H:%M:%S"), m, flush=True)); hub.start()
    t0 = time.time(); c0 = time.process_time(); last = (t0, c0, {}); out = []
    while time.time() - t0 < a.minutes * 60:
        time.sleep(60); hub.flush()
        now, cpu = time.time(), time.process_time(); st = dict(hub.stats)
        per = {k: round((v - last[2].get(k, 0)) / (now - last[0]), 2) for k, v in st.items()}
        row = dict(t=round(now - t0), cpu_pct_one_core=round(100 * (cpu - last[1]) / (now - last[0])), rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
                   req_per_s=round(sum(per.values()), 1), by_stream=per, sweeps={s.name: s.n_sweeps for s in hub.streams},
                   throttles={s.name: s.n429 for s in hub.streams if s.n429}, states={s.name: s.state[:30] for s in hub.streams if s.state != "running"},
                   disk_mb=round(sum(p.stat().st_size for p in td.rglob("*") if p.is_file()) / 1e6))
        print("MINUTE", json.dumps(row), flush=True); out.append(row); last = (now, cpu, st)
        for p in td.rglob("[0-9]*.csv.gz"): p.unlink()   # like the uploads: keep the disk flat
    hub.finish(30)
    tot = {s.name: dict(sweeps=s.n_sweeps, errors=s.errors, throttles=s.n429, contracts=s.info.get("contracts")) for s in hub.streams}
    dur = time.time() - t0
    print("SUMMARY", json.dumps(dict(minutes=round(dur / 60, 1), streams={k: dict(v, sweep_s=round(dur / v["sweeps"], 2) if v["sweeps"] else None) for k, v in tot.items()},
                                     peak_req_per_s=max(r["req_per_s"] for r in out), max_cpu_pct=max(r["cpu_pct_one_core"] for r in out),
                                     rss_mb=out[-1]["rss_mb"], requests=hub.stats)), flush=True)


if __name__ == "__main__":
    main()
