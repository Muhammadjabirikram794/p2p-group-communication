"""
peer.py - One complete peer: wires every subsystem together.

        +---------+  +------+  +---------+  +------------+  +-----------+
        |Membership| | Chat |  | Storage |  | Downloader |  | Rebalancer|
        +----+-----+ +--+---+  +----+----+  +-----+------+  +-----+-----+
             |          |           |             |               |
        +----+----------+-----------+-------------+---------------+-----+
        |            Transport (reliable streams over UDP)              |
        +---------------------------------------------------------------+
        Shared state: PeerTable, Catalog, ChunkStore, EventBus, Metrics
"""

import logging
import os

from . import config
from .catalog import Catalog
from .chat import ChatService
from .chunkstore import ChunkStore
from .downloader import Downloader
from .events import EventBus
from .membership import Membership
from .metrics import Metrics
from .peertable import PeerTable
from .rebalance import Rebalancer
from .storage import StorageService
from .transport import Transport
from .util import new_peer_id, pid_str

log = logging.getLogger("peer")


class Peer:
    def __init__(self, name, port=config.DEFAULT_PORT, bind_ip="0.0.0.0",
                 bootstrap=(), multicast=True, data_dir="data", loss=0.0,
                 dup=0.0, rate=0.0, window=config.SEND_WINDOW,
                 replication=config.REPLICATION, chunk_size=config.CHUNK_SIZE,
                 rebalance=True, metrics_path=None, peer_id=None,
                 heartbeat=config.HEARTBEAT_INTERVAL,
                 suspect_timeout=config.SUSPECT_TIMEOUT,
                 dead_timeout=config.DEAD_TIMEOUT):
        self.id = peer_id or new_peer_id()
        self.name = name
        self.data_dir = os.path.join(data_dir, name)
        self.events = EventBus()
        self.metrics = Metrics(name, metrics_path)
        self.transport = Transport(self.id, port=port, bind_ip=bind_ip, loss=loss,
                                   dup=dup, window=window, rate=rate)
        self.table = PeerTable(suspect_timeout, dead_timeout)
        self.membership = Membership(self.id, name, self.transport, self.events,
                                     self.table, bootstrap=bootstrap,
                                     multicast=multicast, heartbeat=heartbeat)
        self.chat = ChatService(self.id, name, self.transport, self.membership,
                                self.events, self.metrics)
        self.catalog = Catalog()
        self.store = ChunkStore(os.path.join(self.data_dir, "chunks"))
        self.storage = StorageService(self.id, self.transport, self.membership,
                                      self.catalog, self.store, self.events,
                                      self.metrics, replication, chunk_size)
        self.downloader = Downloader(self.id, self.transport, self.membership,
                                     self.catalog, self.store, self.events,
                                     self.metrics,
                                     out_dir=os.path.join(self.data_dir, "downloads"))
        self.rebalancer = Rebalancer(self.id, self.membership, self.catalog,
                                     self.store, self.storage, self.downloader,
                                     self.events, self.metrics, replication)
        self._rebalance = rebalance
        self.running = False

    @property
    def port(self):
        return self.transport.port

    @property
    def addr(self):
        return ("127.0.0.1", self.port)

    def start(self):
        self.transport.start()
        self.membership.start()
        if self._rebalance:
            self.rebalancer.start()
        self.running = True
        log.info("peer %s (%s) listening on UDP %d", self.name, pid_str(self.id),
                 self.port)
        return self

    def stop(self):
        """Graceful leave: LEAVE to everybody, then shut down."""
        if not self.running:
            return
        self.running = False
        self.rebalancer.stop()
        self.membership.stop(graceful=True)
        self.transport.stop()
        self.metrics.close()

    def crash(self):
        """Simulate a crash: vanish without LEAVE (others detect via heartbeats)."""
        if not self.running:
            return
        self.running = False
        self.rebalancer.stop()
        self.membership.stop(graceful=False)
        self.transport.stop()
        self.metrics.close()

    # ---------- convenience API used by the CLI, tests and benchmarks ----------
    def share(self, path):
        return self.storage.share(path)

    def download(self, file_ref, **kw):
        m = self.catalog.find(file_ref) if isinstance(file_ref, str) else file_ref
        if m is None:
            raise KeyError("unknown file: %s" % file_ref)
        return self.downloader.download(m, **kw)

    def say(self, text):
        return self.chat.send(text)

    def status(self):
        return {"id": pid_str(self.id), "name": self.name, "port": self.port,
                "peers": [(pid_str(p.peer_id), p.name, p.state)
                          for p in self.table.snapshot()],
                "files": len(self.catalog.files()),
                "chunks_stored": len(self.store.list()),
                "bytes_stored": self.store.bytes_stored,
                "transport": dict(self.transport.stats)}
