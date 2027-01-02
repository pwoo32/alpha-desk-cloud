#!/usr/bin/env python3
"""Session watchdog (runs beside the collector in the same workflow run). Fails the job, which makes GitHub email the owner, as soon as
the collector is not delivering during market hours: no start marker by 09:45 ET, or the 'live' branch not refreshed for 10 minutes.
Read-only: it only reads this public repo."""
import json, os, sys, time, urllib.request
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
ET = ZoneInfo("America/New_York"); REPO = os.environ.get("GITHUB_REPOSITORY", "pwoo32/alpha-desk-cloud")
HOLIDAYS = {"2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26",
            "2026-12-25", "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06",
            "2027-11-25", "2027-12-24"}
HALF = {"2026-11-27": "13:00", "2026-12-24": "13:00", "2027-11-26": "13:00"}
CHECKS = ["09:45", "10:15", "10:45", "11:15", "11:45", "12:15", "12:40", "13:00", "13:30", "14:00", "14:30", "15:00", "15:30", "15:50"]


def get(path, ref="main"):
    req = urllib.request.Request(f"https://api.github.com/repos/{REPO}/contents/{path}?ref={ref}", headers={"Accept": "application/vnd.github.raw"})
    if os.environ.get("GITHUB_TOKEN"): req.add_header("Authorization", f"Bearer {os.environ['GITHUB_TOKEN']}")
    try:
        with urllib.request.urlopen(req, timeout=30) as r: return r.read().decode()
    except urllib.error.HTTPError as e:
        if e.code == 404: return None
        raise


def main():
    now = datetime.now(ET); day = now.strftime("%Y-%m-%d")
    if now.weekday() >= 5 or day in HOLIDAYS: print("market closed today"); return
    if now.strftime("%H:%M") < "08:30": print("a late start from an earlier day; nothing to watch"); return
    close = HALF.get(day, "16:00"); at = lambda hm: datetime.fromisoformat(f"{day}T{hm}:00").replace(tzinfo=ET).timestamp()
    part = sys.argv[1] if len(sys.argv) > 1 else "all"   # am / pm: a hosted job may run 6 h at most, so the day is two jobs
    todo = [c for c in CHECKS if c < close and at(c) + 600 > time.time() and (part == "all" or (part == "am") == (c <= "12:40"))]
    flagged = []
    for c in todo:
        while time.time() < at(c): time.sleep(min(60, at(c) - time.time()))
        started = get(f"data/{day}/started_am.txt") or get(f"data/{day}/started_pm.txt")
        meta = get("day.json", "live"); m = json.loads(meta) if meta else {}
        age = time.time() - datetime.fromisoformat(m["published_utc"].replace("Z", "+00:00")).timestamp() if m.get("published_utc") else 1e9
        ok = started is not None and m.get("day") == day and age < 600
        print(f"{c} ET: start marker {'yes' if started else 'NO'}, live branch day {m.get('day')}, last publish {age / 60:.0f} min ago -> {'ok' if ok else 'PROBLEM'}", flush=True)
        comp = get(f"data/{day}/completeness.json"); cj = json.loads(comp) if comp else {}
        if cj.get("gaps") and cj["gaps"] != (flagged[-1] if flagged else None):
            flagged.append(cj["gaps"]); print(f"{c} ET: DATA GAPS through {cj.get('through_et')} ET: " + " | ".join(cj["gaps"]), flush=True)
        if not ok:
            for t in range(3):   # give a hand-off or a slow push a few minutes before raising the alarm
                time.sleep(120); meta = get("day.json", "live"); m = json.loads(meta) if meta else {}
                age = time.time() - datetime.fromisoformat(m["published_utc"].replace("Z", "+00:00")).timestamp() if m.get("published_utc") else 1e9
                if m.get("day") == day and age < 600: ok = True; break
            if not ok:
                sys.exit(f"COLLECTOR NOT DELIVERING at {c} ET on {day}: last live publish {age / 60:.0f} min ago. "
                         f"Re-run: Actions > collect > Run workflow (day). Paper trading depends on this data.")
    if flagged:   # gaps don't stop the watch early (it still has to catch a dead collector); they fail it at the end
        sys.exit(f"DATA GAPS on {day} (data/{day}/completeness.md): " + " | ".join(flagged[-1]))
    print("session watched; collector delivered all day")


if __name__ == "__main__":
    main()
