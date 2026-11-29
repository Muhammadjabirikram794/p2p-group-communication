"""
bench_sources.py - Multi-source download, chunk size and replication overhead.

In-process cluster on 127.0.0.1, every peer's uplink limited (default 1 MB/s,
like a real home connection) so parallel sources make a measurable difference.

    results/sources.csv      max_sources, run, seconds, mbps, sources_used
    results/chunksize.csv    chunk_kb, run, seconds, mbps
    results/replication.csv  r, bytes_stored, overhead, survive_1_failure,
                             survive_2_failures

Note: for the sources experiment every storage peer holds every chunk
(R = number of storage peers) so that 1..4 sources are all possible.
"""

import argparse
import csv
import itertools
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from p2p import placement                 # noqa: E402
from p2p.peer import Peer                 # noqa: E402

FAST = dict(heartbeat=0.3, suspect_timeout=1.5, dead_timeout=3.0)


def cluster(n, tmp, **kw):
    peers = []
    for i in range(n):
        boot = [peers[0].addr] if peers else []
        peers.append(Peer("S%d" % i, port=0, bind_ip="127.0.0.1", multicast=False,
                          bootstrap=boot, data_dir=tmp, rebalance=False,
                          **FAST, **kw).start())
    wait(lambda: all(len(p.membership.peers()) == n - 1 for p in peers))
    return peers


def wait(cond, timeout=30):
    end = time.time() + timeout
    while time.time() < end and not cond():
        time.sleep(0.05)
    if not cond():
        raise RuntimeError("condition not reached")


def join_downloader(peers, tmp, **kw):
    d = Peer("DL", port=0, bind_ip="127.0.0.1", multicast=False,
             bootstrap=[peers[0].addr], data_dir=tmp, rebalance=False, **FAST, **kw).start()
    return d


def make_file(tmp, mb):
    path = os.path.join(tmp, "bench_%gMB.bin" % mb)
    with open(path, "wb") as f:
        f.write(os.urandom(int(mb * 1024 * 1024)))
    return path


def bench_sources(args, tmp, writer):
    # Benchmark-only relaxation: let all 4 storage peers hold every chunk so a
    # download can be restricted to exactly 1, 2, 3 or 4 sources.
    real_can_place = placement.can_place
    placement.can_place = lambda n, r=2: n >= r
    peers = cluster(4, tmp, rate=args.rate, replication=4)
    m = peers[0].share(make_file(tmp, args.size))     # share BEFORE the
    d = join_downloader(peers, tmp, rate=args.rate, replication=4)  # downloader joins
    try:
        wait(lambda: d.catalog.get(m.file_id) is not None)
        wait(lambda: all(len(d.catalog.holders(m.file_id, i)) == 4
                         for i in range(m.num_chunks)))
        for k in (1, 2, 3, 4):
            for run in range(args.runs):
                info = d.download(m, use_local=False, max_sources=k,
                                  out_dir=os.path.join(tmp, "out"))
                writer.writerow([k, run, round(info["seconds"], 3),
                                 round(info["mbps"], 3), info["num_sources"]])
                print("max_sources %d run %d: %.2fs %.2f MB/s (used %d)"
                      % (k, run, info["seconds"], info["mbps"], info["num_sources"]))
    finally:
        placement.can_place = real_can_place
        for p in peers + [d]:
            p.crash()


def bench_chunksize(args, tmp, writer):
    for kb in (64, 128, 256, 512, 1024):
        peers = cluster(4, tmp, rate=args.rate, chunk_size=kb * 1024)
        m = peers[0].share(make_file(tmp, args.size))
        d = join_downloader(peers, tmp, rate=args.rate, chunk_size=kb * 1024)
        try:
            wait(lambda: d.catalog.get(m.file_id) is not None)
            for run in range(args.runs):
                info = d.download(m, use_local=False, out_dir=os.path.join(tmp, "out"))
                writer.writerow([kb, run, round(info["seconds"], 3),
                                 round(info["mbps"], 3)])
                print("chunk %4d KB run %d: %.2fs %.2f MB/s"
                      % (kb, run, info["seconds"], info["mbps"]))
        finally:
            for p in peers + [d]:
                p.crash()


def bench_replication(writer, n_peers=6, n_chunks=64):
    """Storage cost vs. fault tolerance, computed from the real placement code."""
    peers = list(range(1, n_peers + 1))
    for r in (1, 2, 3):
        plan = placement.placement_for_file("00112233aabbccdd", n_chunks, peers, r)
        stored = sum(len(h) for h in plan.values())
        res = []
        for k in (1, 2):
            ok = total = 0
            for dead in itertools.combinations(peers, k):
                total += 1
                ok += all(any(h not in dead for h in hs) for hs in plan.values())
            res.append(ok / total)
        writer.writerow([r, stored, stored / n_chunks, res[0], res[1]])
        print("R=%d storage x%.1f  survives 1 failure: %.0f%%  2 failures: %.0f%%"
              % (r, stored / n_chunks, res[0] * 100, res[1] * 100))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", type=float, default=4.0, help="file MB")
    ap.add_argument("--rate", type=float, default=1_000_000, help="uplink bytes/s")
    ap.add_argument("--runs", type=int, default=2)
    ap.add_argument("--only", choices=["sources", "chunksize", "replication"])
    args = ap.parse_args()
    os.makedirs("results", exist_ok=True)
    tmp = tempfile.mkdtemp()
    try:
        if args.only in (None, "replication"):
            with open("results/replication.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["r", "chunk_copies", "overhead", "survive_1_failure",
                            "survive_2_failures"])
                bench_replication(w)
        if args.only in (None, "sources"):
            with open("results/sources.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["max_sources", "run", "seconds", "mbps", "sources_used"])
                bench_sources(args, tmp, w)
        if args.only in (None, "chunksize"):
            with open("results/chunksize.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["chunk_kb", "run", "seconds", "mbps"])
                bench_chunksize(args, tmp, w)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
