# Live Demonstration Script (4 peers, crash during a download)

Rehearse this at least twice before the demo. It takes about 8 minutes.

## Before the demo
- [ ] All 4 laptops on the **same network**. A phone hotspot is safest, because
      university Wi-Fi often blocks multicast and peer-to-peer traffic.
- [ ] Each laptop: `git pull`, Python 3.8+, and the firewall allows Python (UDP 50000–50010).
- [ ] Each laptop: `python tools/make_test_files.py --peers <its letter>`
- [ ] Note each laptop's IP (`ipconfig` / `ip a`). Laptop A is the bootstrap.
- [ ] Optional: make transfers slow enough to show the crash clearly by adding
      `--rate 500000` (500 KB/s uplink) to every peer.

## Step 1: Start the group (discovery)
```bash
# Laptop A
python run_peer.py --name A --share shared/A/* --rate 500000
# Laptops B, C, D (add --bootstrap A_IP:50001 if multicast does not work)
python run_peer.py --name B --share shared/B/* --rate 500000
```
Show: "+ B joined" messages, then `/peers` on every laptop lists the 3 others.

## Step 2: Chat
Everyone types a few lines quickly. Show that all screens show the same order
for each sender. Then send a private message with `/msg C hello` (only C sees it).
Start a 5th peer late and show that it receives the chat history.

## Step 3: Distributed storage
`/files` shows 8 files (2 per peer). Each chunk lists **2 holders**, and no peer
holds all chunks of any file. `/chunks` on any laptop shows only part of each file.

## Step 4: Multi-source download with a crash
On laptop D: `/get A_file2_3MB.bin`. Progress lines show chunks arriving from
**different peers in parallel**.
While it is still running, on laptop B (a source): `/crash`, or close the terminal.
Show on D: `! chunk N: stalled/source dead from B -> switching to another replica`,
then `download OK ... hash verified`.
Also show "- peer ... left / crashed" on the others within about 5 s.

## Step 5: Re-replication and join
After the crash, wait about 10 s and run `/files` again: chunks that B held now
show 2 live holders again. Restart B (it gets a new id). It receives the file
list and takes over its share of the chunks (`/chunks` fills up again).

## Step 6: Reliability under loss (optional)
Restart one peer with `--loss 0.2`. Chat and downloads still work, and `/stats`
shows the retransmissions.

## If something goes wrong
| Symptom | Fix |
|---|---|
| Peers don't see each other | use `--bootstrap IP:50001`; check the firewall; same subnet? |
| "need at least 3 peers to share" | wait until 3 peers have joined, then use `/share path` |
| Port already in use | `--port 50005` |
| Download fails right after joining | wait 5 s for the catalog to arrive, then use `/files` |
