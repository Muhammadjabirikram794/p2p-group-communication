# Flow Diagrams of the Main Operations

The diagrams are written in Mermaid. GitHub renders them automatically. For the
report, paste each block into <https://mermaid.live> and export it as PNG or SVG.

## 1. Architecture of one peer
```mermaid
flowchart TB
    CLI[CLI / run_peer.py] --> Peer
    subgraph Peer
      M[Membership<br/>HELLO, WELCOME, HEARTBEAT, LEAVE]
      C[Chat<br/>per-sender FIFO, history]
      S[Storage<br/>share, serve, catalog sync]
      D[Downloader<br/>multi-source, failover]
      R[Rebalancer<br/>takeover, re-replication]
    end
    M & C & S & D & R --> T[Reliable Transport<br/>streams, seq/ACK, SACK, RTO, window]
    T --> U[(UDP socket)]
    M -.multicast.-> U
    M -- events --> C & S & D & R
```

## 2. Join
```mermaid
sequenceDiagram
    participant N as New peer
    participant A as Existing peer A
    participant B as Existing peer B
    N->>A: HELLO (multicast or bootstrap)
    N->>B: HELLO (multicast)
    A-->>N: WELCOME {peers: [A, B, ...]}
    Note over N: unknown peers in the list get a unicast HELLO
    N->>A: FILE_LIST_REQ
    A-->>N: FILE_LIST {manifests + chunk locations}
    N->>A: HISTORY_REQ
    A-->>N: HISTORY_RESP {last 100 messages}
    loop every 1 s
      N->>A: HEARTBEAT {peers}
      A->>N: HEARTBEAT {peers}
    end
    Note over N,B: Rebalancer: N fetches the chunks HRW now assigns to it,<br/>old holders delete them after CHUNK_LOCATION confirms
```

## 3. Reliable transfer of one message (with a loss)
```mermaid
sequenceDiagram
    participant S as Sender
    participant R as Receiver
    S->>R: seq 0
    S--xR: seq 1 (lost)
    S->>R: seq 2
    S->>R: seq 3
    S->>R: seq 4 (EOM)
    R-->>S: ACK ack=1 SACK=0b111 (2,3,4 buffered)
    Note over S: 3 SACKed above hole 1 -> fast retransmit
    S->>R: seq 1 (retransmission)
    Note over R: 1..4 now in order -> message delivered
    R-->>S: ACK ack=5
```

## 4. Group chat
```mermaid
flowchart LR
    A[A types text] --> Q[seq = next counter] --> SEND[CHAT on stream 1 to every member]
    SEND --> RX{receiver: seq vs next_expected}
    RX -- equal --> DEL[deliver, then any buffered successors]
    RX -- greater --> BUF[buffer until gap filled]
    RX -- smaller / seen --> DROP[drop duplicate]
```

## 5. Share a file
```mermaid
sequenceDiagram
    participant O as Owner
    participant H1 as Holder 1
    participant H2 as Holder 2
    participant X as Other peers
    Note over O: build manifest (SHA-256 per chunk),<br/>HRW top-2 per chunk
    O->>H1: STORE_CHUNK (chunk i)
    O->>H2: STORE_CHUNK (chunk i)
    H1-->>O: STORE_ACK
    H2-->>O: STORE_ACK
    H1->>X: CHUNK_LOCATION present
    H2->>X: CHUNK_LOCATION present
    O->>X: FILE_ANNOUNCE {manifest, locations}
```

## 6. Multi-source download with a crash (failover)
```mermaid
sequenceDiagram
    participant D as Downloader
    participant P1 as Peer 1
    participant P2 as Peer 2
    participant P3 as Peer 3 (2nd replica)
    par in parallel
      D->>P1: CHUNK_REQUEST c0
      P1-->>D: CHUNK_DATA pieces
    and
      D->>P2: CHUNK_REQUEST c1
      P2-->>D: CHUNK_DATA (first pieces)
    end
    Note over P2: crashes
    Note over D: no data for 3 s, or P2 declared dead
    D->>P3: CHUNK_REQUEST c1 offset=first missing byte
    P3-->>D: remaining pieces
    Note over D: verify chunk hashes + file hash, write file
```

## 7. Failure detection state machine
```mermaid
stateDiagram-v2
    [*] --> ALIVE: HELLO / WELCOME / HEARTBEAT
    ALIVE --> SUSPECT: no heartbeat 3 s
    SUSPECT --> ALIVE: heartbeat
    SUSPECT --> DEAD: no heartbeat 5 s
    ALIVE --> LEFT: LEAVE
    DEAD --> [*]: reset streams, peer_left, re-replicate
    LEFT --> [*]
```
