#!/usr/bin/env python3
"""Refresh data/airports.csv from OurAirports and restart the service. Run quarterly from cron.

The new file replaces the old one only if it parses and is not much smaller. The container is
restarted only if the file changed; if it does not come back healthy, the old file is restored.
If a file named by TFMS_NOTIFY_FILE (default: notify-url beside this script) holds a webhook URL,
failures are POSTed to it as JSON {"title", "message"}.
--dry-run downloads and checks, but changes nothing and sends nothing.
"""
import csv, json, os, pathlib, shutil, subprocess, sys, time, urllib.request

import airports

URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
DATA = pathlib.Path(__file__).resolve().parent / "data"
CUR, NEW, BAK = (DATA / n for n in ("airports.csv", "airports.csv.new", "airports.csv.bak"))
NOTIFY = pathlib.Path(os.environ.get("TFMS_NOTIFY_FILE") or pathlib.Path(__file__).resolve().parent / "notify-url")
COLUMNS = {"type", "ident", "icao_code", "gps_code", "local_code", "iata_code", "iso_country"}
MIN_RATIO = 0.9  # smallest acceptable new/old size of each lookup table
DRY = "--dry-run" in sys.argv


def log(msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


def sizes(path):
    with open(path, encoding="utf-8", newline="") as fh:
        missing = COLUMNS - set(csv.DictReader(fh).fieldnames or [])
    if missing:
        raise RuntimeError("%s lacks columns %s" % (path.name, ", ".join(sorted(missing))))
    return [len(t) for t in airports.build(path)]


def restart_and_wait():
    subprocess.run(["docker", "restart", "tfms-r14"], check=True, capture_output=True)
    for _ in range(36):  # 3 minutes; /health is 503 until the first message arrives
        time.sleep(5)
        try:
            with urllib.request.urlopen("http://localhost:8099/health", timeout=5):
                return True
        except OSError:
            pass
    return False


def update():
    with urllib.request.urlopen(URL, timeout=120) as r, open(NEW, "wb") as fh:
        shutil.copyfileobj(r, fh)
    old, new = sizes(CUR), sizes(NEW)
    log("table sizes (ICAO-style, FAA): current %s, downloaded %s" % (old, new))
    if any(n < o * MIN_RATIO for o, n in zip(old, new)):
        raise RuntimeError("downloaded airport table is much smaller than the current one")
    if NEW.read_bytes() == CUR.read_bytes():
        log("unchanged, nothing to do")
        NEW.unlink()
    elif DRY:
        log("dry run: would replace airports.csv and restart")
        NEW.unlink()
    else:
        shutil.copy2(CUR, BAK)
        NEW.replace(CUR)
        if not restart_and_wait():
            shutil.copy2(BAK, CUR)
            ok = restart_and_wait()
            raise RuntimeError("unhealthy after update; old file restored, service %s"
                               % ("healthy" if ok else "STILL UNHEALTHY"))
        log("updated and restarted, service healthy")


try:
    update()
except Exception as e:
    log("FAILED: %s" % e)
    if not DRY and NOTIFY.exists():
        body = json.dumps({"title": "TFMS airports update failed", "message": str(e)[:300]}).encode()
        req = urllib.request.Request(NOTIFY.read_text().strip(), body, {"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=20)
        log("alert sent")
    sys.exit(1)
