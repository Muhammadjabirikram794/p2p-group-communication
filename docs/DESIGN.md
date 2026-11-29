# Design Description

## 1. Goals and constraints
* No central server and no central storage. Every peer runs identical code.
* UDP only, so reliability, ordering, and flow control are our own.
* Support at least 4 peers, real-time chat, two shared files of at least 2 MB
  per peer, chunks on at least 2 peers, nobody holding a whole file, parallel
  downloads, and recovery from crashes.

## 2. Architecture
A peer is a set of loosely coupled subsystems over one reliable transport
(diagram 1 in `FLOWS.md`). They communicate through an **event bus** (`peer_joined`,
`peer_left`, `file_added`, ...), so membership doesn't need to know about storage.
Shared state (peer table, catalog, chunk store) is protected by locks.

**Threads per peer:** transport receive, transport timer, handler dispatch,
heartbeat, HELLO, failure detector, multicast listener, rebalancer, CLI, plus one
per active download. Handlers run on a single dispatch thread, so a slow handler
never delays ACK processing.

## 3. Key design decisions and alternatives (WP3)

| Topic | Chosen | Alternatives considered | Why |
|---|---|---|---|
| Discovery | LAN multicast HELLO, plus optional bootstrap; gossip in heartbeats | broadcast only; tracker server; DHT | Multicast is serverless. Bootstrap works where multicast is blocked. Gossip repairs missed HELLOs. A tracker would be a central server. |
| Failure detection | heartbeat 1 s, suspect 3 s, dead 5 s; LEAVE for clean exits | ping/ack probes (SWIM) | Simple and cheap for a few peers. The suspect state avoids acting on one lost heartbeat. |
| Reliability | Selective Repeat with SACK, RFC 6298 RTO, Karn, fast retransmit | Stop-and-Wait; Go-Back-N | SR with SACK resends only what was lost. Go-Back-N wastes bandwidth at 5–20% loss. |
| Ordering scope | per (peer, stream) | one stream per peer pair | Separate streams remove head-of-line blocking: chat is not stuck behind file data (measured about 5 ms vs about 3.5 s). |
| Stream reset | 1-byte epoch | SYN/FIN handshake | A peer that comes back after a false "dead" verdict resynchronises without a handshake. |
| Message framing | segment + EOM flag | byte stream with length prefix | Message boundaries come for free, and any message size is supported. |
| Chunking | fixed 256 KB chunks, 32 KB pieces | variable chunks; whole-file | Fixed size is simple to locate and verify. Pieces allow resuming after failover. |
| Placement | Rendezvous (HRW) hashing, R = 2 | random placement and a location table; consistent-hash ring | Deterministic with no coordination, minimal movement on join or leave, even spread. |
| Integrity | SHA-256 per chunk and per file, CRC-32 per datagram | MD5; no checks | CRC catches transmission errors. SHA-256 catches corrupt or wrong chunks. |
| Download scheduling | least-loaded holder, at most 2 outstanding per source | rarest-first (BitTorrent) | With only R = 2 replicas, rarity is the same everywhere. Load balancing gives the parallelism. |
| Re-replication | every peer recomputes HRW; fetch first, delete only after confirmation | owner-driven repair | Works even when the owner is gone, and never drops the last copy. |

## 4. Conflicting requirements (WP2)
* **Speed vs. reliability.** Retransmissions and ACK traffic cost throughput.
  At 5% loss, throughput drops sharply because retransmitted segments that are
  lost again wait for the timeout (`results/loss.png`). A larger window helps up
  to the receiver buffer (`window.png`).
* **Replication vs. storage and bandwidth.** R = 1 uses 1× storage but loses data
  on any crash. R = 2 uses 2× and survives any single crash. R = 3 uses 3× and
  survives two (`replication.png`). We chose R = 2, the minimum the project allows.
* **Chat latency vs. file throughput.** Strict priority for lower stream ids
  keeps chat at a few milliseconds during a saturating transfer, at no
  measurable cost to the transfer (`chat_latency.png`).
* **Chunk size.** Smaller chunks spread a file over more peers (more
  parallelism, finer failover) but mean more requests and metadata
  (`chunksize.png`).

## 5. Handling the familiar issues (WP4)
* **Lost packets:** SACK, fast retransmit, RTO with back-off.
* **Duplicated packets:** sequence numbers, a receive buffer, and ChatLog
  deduplication.
* **Out-of-order packets:** a 256-segment receive buffer, delivered in order.
* **Partial downloads:** per-piece bitmap; resume from the first missing byte on
  another replica.
* **Churn:** epochs, heartbeats, LEAVE, catalog updates, rebalancing.

## 6. Limitations and possible improvements
* No congestion control (allowed by the brief), so a fast sender can overrun a
  slow network.
* Sequence numbers are 32-bit without wrap-around handling (4 billion segments
  per stream, which is far more than needed).
* Membership views can differ for a moment. Placement then differs briefly
  until the next rebalance (every 10 s) converges.
* No encryption. A natural extension is to encrypt CHAT and CHUNK_DATA payloads
  with a group key (for example AES-GCM).
