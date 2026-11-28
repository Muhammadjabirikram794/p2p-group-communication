"""
bench_loss.py - Reliable-transport throughput vs. packet loss and vs. window.

Two transports on 127.0.0.1; A sends a 2 MB message to B through the loss
simulator. Writes:
    results/loss.csv    loss, run, seconds, mbps, retransmits, fast_retransmits
    results/window.csv  window, run, seconds, mbps, retransmits

    python tools/bench_loss.py              # full run (~2-4 minutes)
    python tools/bench_loss.py --quick
"""

import argparse
import csv
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from p2p import protocol as P            # noqa: E402
from p2p.transport import Transport      # noqa: E402


def transfer(size, loss, window=64, seed=0):
    a = Transport(0xA, port=0, bind_ip="127.0.0.1", loss=loss, window=window, seed=seed)
    b = Transport(0xB, port=0, bind_ip="127.0.0.1", loss=loss, window=window,
                  seed=seed + 1000)
    a.add_peer(0xB, ("127.0.0.1", b.port))
    b.add_peer(0xA, ("127.0.0.1", a.port))
    done = threading.Event()
    b.on(P.CHUNK_DATA, lambda pid, addr, data: done.set())
    a.start(); b.start()
    payload = os.urandom(size)
    t0 = time.perf_counter()
    a.send(0xB, 2, P.CHUNK_DATA, payload)
    ok = done.wait(300)
    secs = time.perf_counter() - t0
    stats = dict(a.stats)
    a.stop(); b.stop()
    if not ok:
        raise RuntimeError("transfer timed out")
    return secs, stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", type=float, default=2.0, help="MB")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    if args.quick:
        args.runs = 1
    size = int(args.size * 1024 * 1024)
    os.makedirs("results", exist_ok=True)

    losses = [0.0, 0.01, 0.05, 0.10, 0.20, 0.30]
    with open("results/loss.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["loss", "run", "seconds", "mbps", "retransmits",
                    "fast_retransmits", "packets_sent"])
        for loss in losses:
            for run in range(args.runs):
                secs, st = transfer(size, loss, seed=run)
                mbps = size / secs / 1e6
                w.writerow([loss, run, round(secs, 4), round(mbps, 3),
                            st["retransmits"], st["fast_retransmits"], st["sent"]])
                print("loss %4.0f%%  run %d  %.2fs  %.2f MB/s  retx=%d fast=%d"
                      % (loss * 100, run, secs, mbps, st["retransmits"],
                         st["fast_retransmits"]))

    windows = [4, 8, 16, 32, 64, 128]
    with open("results/window.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["window", "run", "seconds", "mbps", "retransmits"])
        for win in windows:
            for run in range(args.runs):
                secs, st = transfer(size, 0.05, window=win, seed=run)
                mbps = size / secs / 1e6
                w.writerow([win, run, round(secs, 4), round(mbps, 3), st["retransmits"]])
                print("window %3d  run %d  %.2fs  %.2f MB/s" % (win, run, secs, mbps))
    print("wrote results/loss.csv and results/window.csv")


if __name__ == "__main__":
    main()
