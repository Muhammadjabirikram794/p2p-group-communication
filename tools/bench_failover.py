"""
bench_failover.py - What a crash costs during a download.

4 storage peers + 1 downloader, uplinks limited to 1 MB/s. For each run:
    baseline : download with no failure
    crash    : crash the busiest source `--kill-at` seconds into the download
Measures total time, number of failovers, and detection/recovery delay
(crash -> first failover decision). Writes results/failover.csv.

Recovery happens two ways - whichever comes first:
    * stall detection (no data for REQUEST_STALL = 3 s)
    * membership declares the peer dead (DEAD_TIMEOUT)
"""

import argparse
import csv
import os
import shutil
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from p2p.peer import Peer                 # noqa: E402


def wait(cond, timeout=30):
    end = time.time() + timeout
    while time.time() < end and not cond():
        time.sleep(0.05)
    return cond()


def run_once(tmp, size_mb, rate, crash, kill_at, dead_timeout):
    opts = dict(heartbeat=0.5, suspect_timeout=dead_timeout / 2,
                dead_timeout=dead_timeout, rate=rate, rebalance=False)
    storage = []
    for i in range(4):
        boot = [storage[0].addr] if storage else []
        storage.append(Peer("P%d" % i, port=0, bind_ip="127.0.0.1", multicast=False,
                            bootstrap=boot, data_dir=tmp, **opts).start())
    wait(lambda: all(len(p.membership.peers()) == 3 for p in storage))
    path = os.path.join(tmp, "f.bin")
    with open(path, "wb") as f:
        f.write(os.urandom(int(size_mb * 1024 * 1024)))
    m = storage[0].share(path)
    # the downloader joins after the upload, so it holds no chunks itself
    d = Peer("DL", port=0, bind_ip="127.0.0.1", multicast=False,
             bootstrap=[storage[0].addr], data_dir=tmp, **opts).start()
    peers = storage + [d]
    wait(lambda: d.catalog.get(m.file_id) is not None)
    killed = {}

    def killer():
        time.sleep(kill_at)
        # busiest source = the one we got the most bytes from so far
        jobs = list(d.downloader._jobs)
        if not jobs:
            return
        by = jobs[0].bytes_from
        victim_id = max(by, key=by.get) if by else storage[1].id
        for p in storage:
            if p.id == victim_id:
                killed["t"] = time.time()
                killed["name"] = p.name
                p.crash()
    if crash:
        threading.Thread(target=killer, daemon=True).start()
    info = d.download(m, use_local=False, out_dir=os.path.join(tmp, "out"))
    fails = d.metrics.events("failover")
    detect = None
    if killed and fails:
        after = [f["time"] for f in fails if f["time"] >= killed["t"]]
        detect = (min(after) - killed["t"]) if after else None
    for p in peers:
        p.crash()
    return info, len(fails), detect, killed.get("name")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", type=float, default=6.0, help="file MB")
    ap.add_argument("--rate", type=float, default=1_000_000)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--kill-at", type=float, default=0.7)
    ap.add_argument("--dead-timeout", type=float, default=5.0)
    args = ap.parse_args()
    os.makedirs("results", exist_ok=True)
    with open("results/failover.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "run", "seconds", "mbps", "failovers",
                    "detect_seconds", "victim"])
        for scenario in ("baseline", "crash"):
            for run in range(args.runs):
                tmp = tempfile.mkdtemp()
                try:
                    info, nf, det, victim = run_once(tmp, args.size, args.rate,
                                                     scenario == "crash",
                                                     args.kill_at, args.dead_timeout)
                finally:
                    shutil.rmtree(tmp, ignore_errors=True)
                w.writerow([scenario, run, round(info["seconds"], 3),
                            round(info["mbps"], 3), nf,
                            "" if det is None else round(det, 3), victim or ""])
                print("%-8s run %d: %.2fs  failovers=%d  detect=%s  victim=%s"
                      % (scenario, run, info["seconds"], nf,
                         "-" if det is None else "%.2fs" % det, victim or "-"))
    print("wrote results/failover.csv")


if __name__ == "__main__":
    main()
