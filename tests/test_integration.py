"""
End-to-end: 4 real peers (in one process, real UDP sockets on 127.0.0.1).

 * discovery through a bootstrap peer
 * group chat in order to everyone
 * two 2 MB files shared -> chunks on >= 2 peers each, nobody has a whole file
 * multi-source download, with one source CRASHING in the middle
 * a 5th peer joins and takes over its share of chunks
"""
import os
import shutil
import tempfile
import threading
import time
import unittest

from p2p import placement
from p2p.manifest import verify_file
from p2p.peer import Peer

FAST = dict(heartbeat=0.3, suspect_timeout=1.0, dead_timeout=2.0)


def wait_for(cond, timeout=20.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


class TestIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls.files = []
        for i in range(2):
            path = os.path.join(cls.tmp, "shared_%d.bin" % i)
            with open(path, "wb") as f:
                f.write(os.urandom(2 * 1024 * 1024 + 4321 * i))
            cls.files.append(path)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        self.peers = []

    def tearDown(self):
        for p in self.peers:
            p.crash()

    def spawn(self, name, boot=None, **kw):
        opts = dict(FAST)
        opts.update(kw)
        p = Peer(name, port=0, bind_ip="127.0.0.1", multicast=False,
                 bootstrap=[boot.addr] if boot else [],
                 data_dir=os.path.join(self.tmp, "data"), **opts).start()
        self.peers.append(p)
        return p

    def group(self, n=4, **kw):
        first = self.spawn("A", **kw)
        for name in "BCDEFG"[:n - 1]:
            self.spawn(name, first, **kw)
        self.assertTrue(wait_for(lambda: all(len(p.membership.peers()) == n - 1
                                             for p in self.peers)))
        return self.peers

    def test_chat_ordering(self):
        a, b, c, d = self.group(4)
        got = {p.name: [] for p in (b, c, d)}
        for p in (b, c, d):
            p.events.on("chat", lambda m, p=p: got[p.name].append(m["text"]))
        for i in range(30):
            a.say("msg %d" % i)
        self.assertTrue(wait_for(lambda: all(len(v) == 30 for v in got.values())))
        for v in got.values():
            self.assertEqual(v, ["msg %d" % i for i in range(30)])

    def test_share_download_with_crash(self):
        # rate-limit uplinks to 1 MB/s so the download takes long enough to
        # kill a source in the middle of it
        a, b, c, d = self.group(4, rate=1_000_000)
        manifests = [a.share(self.files[0]), b.share(self.files[1])]
        for m in manifests:
            self.assertTrue(wait_for(lambda m=m: all(p.catalog.get(m.file_id)
                                                     for p in self.peers)))
            for idx in range(m.num_chunks):
                holders = [p for p in self.peers if p.store.has(m.file_id, idx)]
                self.assertGreaterEqual(len(holders), 2)
            for p in self.peers:
                self.assertLess(len(p.store.chunks_of(m.file_id)), m.num_chunks)

        m = manifests[0]
        victim = {}

        def killer(ev):
            # first chunk finished from some peer -> crash a peer that is
            # currently serving us (not the downloader itself)
            if ev.get("label") == "download" and "failover" not in ev \
                    and not victim:
                src = ev["from"]
                for p in self.peers:
                    if p.id == src and p is not d:
                        victim["peer"] = p
                        threading.Thread(target=p.crash).start()
        d.events.on("download_progress", killer)
        info = d.download(m, use_local=False)
        self.assertTrue(verify_file(m, info["path"]))
        self.assertIn("peer", victim)
        self.assertGreaterEqual(info["num_sources"], 2)
        fails = d.metrics.events("failover")
        print("\n  download %.2fs from %d peers, %d failovers, victim=%s"
              % (info["seconds"], info["num_sources"], len(fails),
                 victim["peer"].name))

        # re-replication: after the crash every chunk is back on 2 live peers
        alive = [p for p in self.peers if p.running]
        self.assertTrue(wait_for(lambda: all(
            sum(p.store.has(m.file_id, i) for p in alive) >= 2
            for i in range(m.num_chunks)), 40), "re-replication did not happen")

    def test_join_takes_over_share(self):
        a, b, c, d = self.group(4)
        m = a.share(self.files[0])
        e = self.spawn("E", b, **FAST)
        self.assertTrue(wait_for(lambda: e.catalog.get(m.file_id) is not None))
        members = sorted(p.id for p in self.peers)
        plan = placement.placement_for_file(m.file_id, m.num_chunks, members)
        mine = [i for i in plan if e.id in plan[i]]
        self.assertTrue(wait_for(lambda: all(e.store.has(m.file_id, i)
                                             for i in mine), 40))
        # old holders hand chunks over -> exactly the planned holders remain
        self.assertTrue(wait_for(lambda: all(
            {p.id for p in self.peers if p.store.has(m.file_id, i)} == set(plan[i])
            for i in plan), 40))


if __name__ == "__main__":
    unittest.main()
