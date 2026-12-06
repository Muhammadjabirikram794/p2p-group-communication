# Report Outline (fill in and export to Word/PDF)

**Title page:** project title, course (Computer Networks), group members and
registration numbers, instructor, date.

## 1. Introduction (½ page)
The problem with central servers (a single point of failure and a bottleneck),
the objectives, and a summary of what was built.

## 2. Background and literature (1–1½ pages)
Cite the sources you actually read.
* TCP reliability: RFC 9293 (TCP), RFC 6298 (RTO computation), RFC 2018 (SACK),
  Karn & Partridge 1987 (Karn's algorithm).
* Multi-stream transport over UDP: SCTP (RFC 9260) and QUIC (RFC 9000). Both
  avoid head-of-line blocking with independent streams, which is the idea behind
  our stream_id.
* P2P data distribution: BitTorrent (Cohen 2003; BEP 3) for pieces, hashes,
  multi-source download and the manifest/.torrent idea.
* Placement: Rendezvous hashing (Thaler & Ravishankar 1998); consistent
  hashing (Karger et al. 1997); Chord and Kademlia as alternatives.
* Membership and failure detection: heartbeats and gossip (SWIM, Das et al. 2002).

## 3. Protocol specification
Copy `docs/PROTOCOL.md`: the header table, message types, payload formats, and
the sequence of each operation.

## 4. Design
Copy and adapt `docs/DESIGN.md`: architecture, threads, the design-decision table,
conflicting requirements, and limitations.

## 5. Flow diagrams
Export the diagrams in `docs/FLOWS.md` (mermaid.live → PNG): join, reliable
transfer, chat, share, download with failover, failure detection.

## 6. Implementation
Modules and responsibilities (the table in the README), important data
structures (send/receive streams, peer table, catalog, chunk state machine), and
how to run the code.

## 7. Results
Run the benchmarks on **your** machine. Describe the setup (CPU, OS, Python
version, loopback or LAN, rate limit). For each graph, explain what it shows
and why.

| Graph | Command | What to explain |
|---|---|---|
| `results/loss.png` | `bench_loss.py` | throughput falls with loss; why timeouts dominate at high loss |
| `results/window.png` | `bench_loss.py` | larger window → more segments in flight; limits |
| `results/chat_latency.png` | `bench_chat_latency.py` | head-of-line blocking; why separate streams help |
| `results/sources.png` | `bench_sources.py` | near-linear speed-up with more sources |
| `results/chunksize.png` | `bench_sources.py` | parallelism vs. per-chunk overhead |
| `results/replication.png` | `bench_sources.py` | storage cost vs. fault tolerance (why R = 2) |
| `results/failover.png` | `bench_failover.py` | crash cost ≈ detection time (stall timeout of 3 s) |

Also include the output of `python -m unittest discover -s tests -t . -v`
(all tests pass) and a screenshot of the demo download with a failover.

## 8. Conclusion and future work
What works, the limitations, and extensions (congestion control, encryption,
NAT traversal, DHT for large groups).

## 9. Contribution of each member
Use the work split in `PLAN.md` (who built which module on which day).

## References
```
[1] W. Eddy, "Transmission Control Protocol (TCP)," RFC 9293, 2022.
[2] V. Paxson, M. Allman, J. Chu, M. Sargent, "Computing TCP's Retransmission Timer," RFC 6298, 2011.
[3] M. Mathis, J. Mahdavi, S. Floyd, A. Romanow, "TCP Selective Acknowledgment Options," RFC 2018, 1996.
[4] P. Karn, C. Partridge, "Improving Round-Trip Time Estimates in Reliable Transport Protocols," SIGCOMM 1987.
[5] J. Iyengar, M. Thomson, "QUIC: A UDP-Based Multiplexed and Secure Transport," RFC 9000, 2021.
[6] B. Cohen, "Incentives Build Robustness in BitTorrent," Workshop on Economics of P2P Systems, 2003.
[7] D. Thaler, C. Ravishankar, "Using Name-Based Mappings to Increase Hit Rates," IEEE/ACM ToN, 1998.
[8] A. Das, I. Gupta, A. Motivala, "SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol," DSN 2002.
[9] J. Kurose, K. Ross, "Computer Networking: A Top-Down Approach," 8th ed., Pearson.
```
