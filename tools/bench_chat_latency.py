"""
bench_chat_latency.py - Chat latency while a big file transfer is running.

Shows the "low chat latency vs. high file throughput" trade-off (WP2):
    idle            chat only
    separate        chat on its own stream (our design) during a 4 MB transfer
    same_stream     chat queued on the SAME stream as the file data
                    (what a single TCP-like connection would do)
The sender's uplink is limited (default 1 MB/s) so the link is the bottleneck.

Writes results/chat_latency.csv: scenario, msg, latency_ms
"""

import argparse
import csv
import os
import statistics
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from p2p import config, protocol as P    # noqa: E402
from p2p.transport import Transport      # noqa: E402


def scenario(name, bulk_mb, rate, n_msgs, interval):
    a = Transport(0xA, port=0, bind_ip="127.0.0.1", rate=rate)
    b = Transport(0xB, port=0, bind_ip="127.0.0.1")
    a.add_peer(0xB, ("127.0.0.1", b.port))
    b.add_peer(0xA, ("127.0.0.1", a.port))
    lat = []
    got_all = threading.Event()

    def on_chat(pid, addr, payload):
        sent = float(payload.decode())
        lat.append((time.perf_counter() - sent) * 1000)
        if len(lat) >= n_msgs:
            got_all.set()
    b.on(P.CHAT, on_chat)
    b.on(P.CHUNK_DATA, lambda *x: None)
    a.start(); b.start()
    chat_stream = config.STREAM_CHAT
    if name != "idle":
        bulk = os.urandom(int(bulk_mb * 1024 * 1024))
        a.send(0xB, config.STREAM_DATA_BASE, P.CHUNK_DATA, bulk)
        if name == "same_stream":
            chat_stream = config.STREAM_DATA_BASE
        time.sleep(0.2)
    for _ in range(n_msgs):
        a.send(0xB, chat_stream, P.CHAT, ("%.9f" % time.perf_counter()).encode())
        time.sleep(interval)
    got_all.wait(120)
    a.stop(); b.stop()
    return lat


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=1_000_000, help="uplink bytes/s")
    ap.add_argument("--bulk", type=float, default=4.0, help="MB of file data")
    ap.add_argument("--msgs", type=int, default=20)
    args = ap.parse_args()
    os.makedirs("results", exist_ok=True)
    with open("results/chat_latency.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "msg", "latency_ms"])
        for name in ("idle", "separate", "same_stream"):
            lat = scenario(name, args.bulk, args.rate, args.msgs, 0.05)
            for i, v in enumerate(lat):
                w.writerow([name, i, round(v, 3)])
            print("%-12s median %8.2f ms   max %8.2f ms   (%d msgs)"
                  % (name, statistics.median(lat), max(lat), len(lat)))
    print("wrote results/chat_latency.csv")

if __name__ == "__main__":
    main()
