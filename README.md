# p2p-group-communication
A Computer Networks course project. Any number of peers (at least 4) form a group
with **no central server**. They chat in real time and share files whose chunks
are spread across the peers. All of this runs over plain UDP with our own
TCP-like reliability layer.

| Requirement | Where |
|---|---|
| Peer discovery and membership (multicast or bootstrap, joins, leaves, crashes) | `p2p/membership.py`, `p2p/peertable.py` |
| Group chat, in order, no duplicates | `p2p/chat.py`, `p2p/chatlog.py` |
| Reliable transfer over UDP (seq/ACK, SACK, RTO, fast retransmit, flow control, streams) | `p2p/connection.py`, `p2p/transport.py`, `p2p/rtt.py` |
| Distributed storage (chunks on ≥ 2 peers, nobody holds a whole file) | `p2p/placement.py`, `p2p/storage.py`, `p2p/chunkstore.py` |
| File list and takeover on join | `p2p/storage.py` (FILE_LIST), `p2p/rebalance.py` |
| Multi-source parallel download and integrity checks | `p2p/downloader.py`, `p2p/manifest.py` |
| Fault tolerance (switch replica mid-download, re-replication) | `p2p/downloader.py`, `p2p/rebalance.py` |
| Extras: private messages, chat history, re-replication, loss simulator | `chat.py`, `rebalance.py`, `lossy.py` |
| Protocol specification | `docs/PROTOCOL.md` |

## Requirements
* Python **3.8 or newer**. The peer uses only the standard library.
* `pip install matplotlib`, only for drawing the graphs.

## Quick start: 4 peers on one computer
```bash
python tools/make_test_files.py            # shared/A..D/*.bin (2 MB and 3 MB each)

# terminal 1..4
python run_peer.py --name A --port 50001 --no-multicast --share shared/A/*
python run_peer.py --name B --port 50002 --no-multicast --bootstrap 127.0.0.1:50001 --share shared/B/*
python run_peer.py --name C --port 50003 --no-multicast --bootstrap 127.0.0.1:50001 --share shared/C/*
python run_peer.py --name D --port 50004 --no-multicast --bootstrap 127.0.0.1:50001 --share shared/D/*
```
Each peer shares its files automatically once 3 peers are present. Then, in any
terminal:
```
hello everyone            <- chat to the group
/files                    <- shared files and which peers hold each chunk
/get A_file2_3MB.bin      <- multi-source download (data/<name>/downloads/)
/peers 
 /msg B hi  
 /history 
  /chunks  
  /stats  
  /quit 
   /crash
```
Shortcut: `python tools/local_cluster.py --n 3` starts A, B and C in the
background. Join as the 4th peer with
`python run_peer.py --name D --port 50004 --bootstrap 127.0.0.1:50001 --no-multicast`.

## 4 laptops on the same network
```bash
python run_peer.py --name Ali            # multicast discovery, port 50001
```
If the Wi-Fi blocks multicast (common on university networks), use a phone
hotspot, or point every peer at any one existing peer:
`--bootstrap <that-laptop-ip>:50001`. Allow Python through the firewall on every
laptop.

Useful options: `--loss 0.1` (simulate 10% packet loss), `--rate 1000000`
(limit uplink to 1 MB/s), `--metrics results/A.csv`, `--log INFO`.

## Tests
```bash
python -m unittest discover -s tests -t . -v      # ~1-2 minutes
```
`tests/test_integration.py` runs 4 real peers. It crashes a source in the middle
of a download and checks that the file still arrives intact, then checks that
lost replicas are re-created.

## Measurements (report graphs)
```bash
python tools/bench_loss.py           # throughput vs loss, vs window
python tools/bench_chat_latency.py   # chat latency during a transfer
python tools/bench_sources.py        # sources, chunk size, replication
python tools/bench_failover.py       # cost of a crash mid-download
python tools/plot_results.py         # -> results/*.png
```

## Repository layout
```
p2p/            the peer (one module per subsystem)
tests/          unit + integration tests
tools/          test-file generator, local cluster, benchmarks, plots
docs/           PROTOCOL.md, DESIGN.md, FLOWS.md, DEMO.md, REPORT_TEMPLATE.md
run_peer.py     entry point
```

