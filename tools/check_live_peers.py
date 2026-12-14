"""
check_live_peers.py - Test a group of peers that is ALREADY RUNNING.

It joins your running group as an extra peer called "Tester", checks every
feature against your real peers, prints PASS/FAIL, then leaves (sends LEAVE).

    py tools/check_live_peers.py                          # bootstrap 127.0.0.1:50001
    py tools/check_live_peers.py --failover               # also asks you to /crash a peer
    py tools/check_live_peers.py --loss 0.2               # Tester's own packets lossy too
    py tools/check_live_peers.py --bootstrap 192.168.1.10:50001 --expect 4   # other laptops

Checks:
  1. discovery      Tester finds all running peers (no server)
  2. storage        files known, every chunk on >= 2 peers, no peer holds a whole file,
                    every peer shares >= 2 files of >= 2 MB
  3. chat           N group messages delivered and ACKed by every peer
                    (look at the other terminals: they show the messages in order)
  4. download       a whole file from >= 2 peers in parallel, SHA-256 verified
  5. join takeover  Tester receives the chunks placement now assigns to it
  6. failover       (--failover) you crash a peer, Tester downloads a file that
                    peer held and must switch to the other replica

This file lives in tools/, not tests/, because it needs running peers and
would fail inside `unittest discover`.
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from p2p import config, placement                 # noqa: E402
from p2p.manifest import verify_file              # noqa: E402
from p2p.peer import Peer                         # noqa: E402
from p2p.util import human_bytes, parse_hostport, setup_logging   # noqa: E402

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append((name, ok))
    print("[%s] %-14s %s" % ("PASS" if ok else "FAIL", name, detail), flush=True)
    return ok


def info(text):
    print("       " + text, flush=True)


def wait_for(cond, timeout):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.2)
    return cond()


def check_discovery(p, expect):
    ok = wait_for(lambda: len(p.membership.peers()) >= expect, 20)
    names = sorted(p.membership.name_of(x) for x in p.membership.peers())
    check("discovery", ok, "found %d peers: %s" % (len(names), ", ".join(names)))
    return ok


def under_replicated(p):
    """Chunks with fewer than 2 live holders -> list of (file, idx, n_holders)."""
    alive = set(p.membership.members())
    out = []
    for m in p.catalog.files():
        for i in range(m.num_chunks):
            n = len(p.catalog.holders(m.file_id, i) & alive)
            if n < config.REPLICATION:
                out.append((m.name, i, n))
    return out


def check_storage(p):
    wait_for(lambda: p.catalog.files() and not under_replicated(p), 20)
    files = p.catalog.files()
    if not check("file list", bool(files), "%d shared files received" % len(files)):
        info("no files yet? peers share automatically once 3 of them are running")
        return False
    name = p.membership.name_of
    bad_whole = []
    for m in files:
        holders_per_chunk = [p.catalog.holders(m.file_id, i) for i in range(m.num_chunks)]
        everyone = set().union(*holders_per_chunk)
        for pid in everyone:
            if all(pid in h for h in holders_per_chunk):
                bad_whole.append("%s holds all of %s" % (name(pid), m.name))
        info("%-24s %8s  %d chunks" % (m.name, human_bytes(m.size), m.num_chunks))
    low = under_replicated(p)
    lost = [x for x in low if x[2] == 0]
    check("replication", not low, "every chunk on >= 2 peers" if not low else
          "%d chunks on fewer than 2 peers (%d with NO copy left)" % (len(low), len(lost)))
    if lost:
        info("lost chunks happen when both holders of a chunk went away before"
             " re-replication finished. Restart all peers to get a clean group.")
    elif low:
        info("probably re-replication still running after a peer left; wait 20 s and retry")
    check("no full copy", not bad_whole,
          "no peer holds a complete file" if not bad_whole else "; ".join(bad_whole))
    owners = {}
    for m in files:
        if m.size >= 2 * 1024 * 1024:
            owners[m.owner] = owners.get(m.owner, 0) + 1
    few = [name(x) for x in p.membership.peers() if owners.get(x, 0) < 2]
    check("2 files/peer", not few,
          "every peer shares >= 2 files of >= 2 MB" if not few
          else "peers sharing fewer than 2 big files: %s" % ", ".join(few))
    return True


def check_chat(p, n):
    for i in range(1, n + 1):
        p.say("live test message %d/%d" % (i, n))
    ok = p.transport.flush(timeout=60)
    check("chat", ok, "%d messages ACKed by all %d peers%s"
          % (n, len(p.membership.peers()), "" if ok else " (some still unacknowledged)"))
    info("look at the other terminals: 'live test message 1/%d' .. '%d/%d' in order" % (n, n, n))
    hist = [m for m in p.chat.log.recent() if m.get("sender") != p.id]
    info("chat history received on join: %d earlier messages" % len(hist))


def check_download(p):
    files = sorted(p.catalog.files(), key=lambda m: -m.size)
    if not files:
        return check("download", False, "no files to download")
    m = files[0]
    try:
        d = p.download(m, use_local=False, timeout=180,
                       out_dir=os.path.join(p.data_dir, "downloads"))
    except Exception as exc:
        return check("download", False, "%s: %s" % (m.name, exc))
    ok = verify_file(m, d["path"]) and d["num_sources"] >= 2
    srcs = ", ".join("%s=%s" % (p.membership.name_of(int(k, 16)), human_bytes(v))
                     for k, v in d["sources"].items())
    check("download", ok, "%s in %.2fs (%.2f MB/s), hash OK, %d sources"
          % (m.name, d["seconds"], d["mbps"], d["num_sources"]))
    info("bytes per source: " + srcs)
    st = p.transport.stats
    info("transport: %d retransmits, %d fast retransmits, %d duplicates dropped"
         % (st["retransmits"], st["fast_retransmits"], st["duplicates"]))
    return ok


def check_takeover(p):
    def mine():
        members = p.membership.members()
        need = []
        for m in p.catalog.files():
            plan = placement.placement_for_file(m.file_id, m.num_chunks, members)
            need += [(m.file_id, i) for i in plan if p.id in plan[i]]
        return need
    info("waiting for rebalancing to give Tester its share of chunks"
         " (slow under packet loss, up to 3 min)...")
    end = time.time() + 180
    last = -1
    while time.time() < end:
        need = mine()
        have = sum(p.store.has(f, i) for f, i in need)
        if need and have == len(need):
            break
        if have != last:
            info("  %d/%d chunks" % (have, len(need)))
            last = have
        time.sleep(5)
    need = mine()
    ok = bool(need) and all(p.store.has(f, i) for f, i in need)
    have = sum(p.store.has(f, i) for f, i in need)
    check("join takeover", ok, "Tester now stores %d/%d chunks assigned to it (%s)"
          % (have, len(need), human_bytes(p.store.bytes_stored)))


def check_failover(p):
    # choose the file + victim: the peer holding the most chunks of the largest file
    best = None
    for m in p.catalog.files():
        counts = {}
        for i in range(m.num_chunks):
            for h in p.catalog.holders(m.file_id, i):
                if h != p.id:
                    counts[h] = counts.get(h, 0) + 1
        if counts:
            victim = max(counts, key=counts.get)
            if best is None or counts[victim] > best[2]:
                best = (m, victim, counts[victim])
    if best is None:
        return check("failover", False, "no file to test with")
    m, victim, n = best
    vname = p.membership.name_of(victim)
    print("\n>>> Type  /crash  in the terminal of peer %s  (it holds %d chunks of %s),"
          "\n>>> then come back and press Enter here within 3 seconds." % (vname, n, m.name))
    input(">>> Press Enter right after crashing %s: " % vname)
    t0 = time.time()
    try:
        d = p.download(m, use_local=False, timeout=180,
                       out_dir=os.path.join(p.data_dir, "downloads_failover"))
    except Exception as exc:
        return check("failover", False, "download failed: %s" % exc)
    fails = [f for f in p.metrics.events("failover") if f["time"] >= t0 - 1]
    ok = verify_file(m, d["path"])
    check("failover", ok, "%s complete and hash OK after %s crashed (%.2fs, %d replica switches)"
          % (m.name, vname, d["seconds"], len(fails)))
    for f in fails:
        src = vname if f["old_source"] == "%08x" % victim else \
            p.membership.name_of(int(f["old_source"], 16))
        info("chunk %s: %s from %s -> switched to another replica, resumed at byte %s"
             % (f["chunk"], f["reason"], src, f["resume_offset"]))
    if not fails:
        info("no switch was needed: %s was already detected as dead before the download"
             " started (you pressed Enter > 5 s after /crash). Try again faster." % vname)
    # Re-replication: the chunks the dead peer held must get a 2nd copy again.
    # Tester must not leave before that, or chunks held by {dead peer, Tester}
    # would be lost (two holders gone at once).
    info("waiting for re-replication to restore 2 copies of everything %s held..." % vname)
    end = time.time() + 180
    while time.time() < end and under_replicated(p):
        time.sleep(2)
    low = under_replicated(p)
    check("re-replication", not low, "every chunk is back on >= 2 live peers (%.0fs after crash)"
          % (time.time() - t0) if not low else "%d chunks still on < 2 peers" % len(low))
    info("restart peer %s afterwards; it will take back its share of chunks" % vname)


def main():
    ap = argparse.ArgumentParser(description="Test an already-running group of peers")
    ap.add_argument("--bootstrap", default="127.0.0.1:%d" % config.DEFAULT_PORT,
                    help="any running peer (default 127.0.0.1:50001)")
    ap.add_argument("--port", type=int, default=50010, help="Tester's own UDP port")
    ap.add_argument("--expect", type=int, default=4, help="number of running peers")
    ap.add_argument("--loss", type=float, default=0.0, help="Tester's own packet loss")
    ap.add_argument("--chat", type=int, default=20, help="chat messages to send")
    ap.add_argument("--failover", action="store_true", help="also test a crash (interactive)")
    ap.add_argument("--no-takeover", action="store_true", help="skip the join-takeover check")
    args = ap.parse_args()

    setup_logging("Tester", "WARNING")
    boot = parse_hostport(args.bootstrap, config.DEFAULT_PORT)
    p = Peer("Tester", port=args.port, bootstrap=[boot], multicast=False,
             data_dir="data", loss=args.loss).start()
    print("Tester joined via %s:%d on UDP port %d%s\n"
          % (boot[0], boot[1], p.port, " with %.0f%% loss" % (args.loss * 100) if args.loss else ""))
    try:
        if check_discovery(p, args.expect):
            if check_storage(p):
                check_chat(p, args.chat)
                check_download(p)
                if not args.no_takeover:
                    check_takeover(p)
                if args.failover:
                    check_failover(p)
            else:
                check_chat(p, args.chat)
        else:
            info("is peer A running on %s:%d? are all peers using --no-multicast + --bootstrap?"
                 % boot)
    except KeyboardInterrupt:
        print("\ninterrupted")
    finally:
        p.stop()                                   # graceful LEAVE
    passed = sum(ok for _, ok in RESULTS)
    print("\n%d/%d checks passed. Tester has left the group." % (passed, len(RESULTS)))
    print("The peers now re-copy the chunks Tester held (about 15 s). Wait before"
          " crashing another peer or running this again.")
    sys.exit(0 if RESULTS and passed == len(RESULTS) else 1)


if __name__ == "__main__":
    main()
