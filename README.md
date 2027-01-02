# BidNet – A Fault-Tolerant Distributed Online Auction System

Group 38 project for **Distributed Systems I** (University of Stuttgart, WS 2026/27).

BidNet is a distributed online auction written in Python with plain sockets. Sellers create auctions with a start price and duration, and bidders place bids from their own machines. Every participant sees the same highest bid and the same winner, even when bids arrive concurrently or a server crashes mid-auction.

## Team

| Name | GitHub |
|---|---|
| Ahmet Dogukan Gündemir | [@dogukangundemir](https://github.com/dogukangundemir) |
| Hazal Kantar | [@hazalkntr](https://github.com/hazalkntr) |
| Mahdi Saadatbakht | [@mhdsdt](https://github.com/mhdsdt) |
| Varun Aswathappa | [@varun1006](https://github.com/varun1006) |

## Architecture

Client-server model with a replicated server group: one **leader** (auctioneer and sequencer) and **backups** holding a full copy of the auction state.

- **Clients** (bidders and sellers) run a console or simple GUI and talk only to the current leader over TCP.
- **Servers** all run the same code and scale dynamically to any number of nodes (`n` servers). Any server can become leader.
- **Concurrency & framing:** Each node uses Python `threading` (dedicated threads for client TCP handling, discovery, heartbeats, replication/election, and auction timers) with locks protecting shared state. Messages use JSON with `type` and `sender_id` fields (length-prefixed over TCP).
- **Communication:** TCP for client operations, Bully elections, group updates, and state transfer; UDP broadcast for discovery and periodic `LEADER_CHANGED`; UDP IP multicast (`239.x.x.x`, TTL 1) for leader-to-backup `DATA` replication, with UDP unicast for `ACK`, `NACK`, and heartbeats.
- **System & failure model:** Partially synchronous network (bounded delays during normal operation; timeouts detect failures). Tolerates **crash faults** (leader, backup, client) and **omission faults** (dropped or delayed UDP messages). Byzantine faults are out of scope.

![BidNet system architecture](docs/architecture.png)

**Operation flow:** client → leader (validate, assign `seq`) → backups over UDP IP multicast (hold-back queue, store, unicast `ACK`) → leader (after majority `ACK`) → `UPDATE` / `AUCTION_CLOSED` over TCP to connected clients.

## Components

| Part | Approach | Owner |
|---|---|---|
| Dynamic discovery | UDP broadcast `HELLO(role, id, ip, port)` (self-broadcasts ignored), unicast `WELCOME` with group view, view version, leader, `election_no`, and `last_seq`; new servers run `STATE_SYNC` before joining (`JOIN`) as backups; periodic leader `LEADER_CHANGED` UDP broadcasts let clients reconnect and catch concurrent startups; `LEAVE` on exit | Varun Aswathappa |
| Voting (leader election) | Bully algorithm over TCP using auto-generated UUIDs, triggered only on initial startup, concurrent dual-leader conflict, or leader failure (a healthy working leader is never replaced when a higher-ID server joins); each election increments `election_no` so messages from stale leaders or abandoned elections are ignored; new leader reconciles missing log entries, restarts local monotonic auction timers, and broadcasts `LEADER_CHANGED` over UDP | Mahdi Saadatbakht |
| Fault tolerance | Tolerates crash faults (leader, backup, client) and omission faults; star UDP heartbeats (`Leader ↔ Backups`) carry `(id, election_no, last_seq)` every 1 s (4 s timeout: leader removes crashed backups and updates `view_ver` via `LEAVE`; backups trigger Bully election on leader timeout); majority commit is `floor(N/2) + 1` of active servers (including leader); clients reconnect via `LEADER_CHANGED`/discovery, fetch a snapshot, and retry unacknowledged requests | Mahdi Saadatbakht |
| Reliable ordered multicast | Sequencer-based total order over UDP IP multicast (`239.x.x.x`, `IP_ADD_MEMBERSHIP`, `IP_MULTICAST_TTL=1`; leader as sequencer); replicates `CREATE_AUCTION`, `PLACE_BID`, and `CLOSE_AUCTION` as `DATA(election_no, seq, op)`; backups hold out-of-order messages in a hold-back queue and send unicast UDP `NACK` for gaps (also triggered by leader heartbeat `last_seq`) and unicast `ACK` on delivery; leader retries unacknowledged `DATA` on timeout and treats backup heartbeat `last_seq` as cumulative `ACK`; duplicates dropped by `(client_id, req_id)` | Ahmet Dogukan Gündemir |
| Auction logic and client | Items, bids, local monotonic duration timers, explicit replicated `CLOSE_AUCTION` (avoids clock skew), console/GUI client | Hazal Kantar |

Details are in the [updated project form](docs/updated-project-form.pdf) (see also the [preliminary project form](docs/preliminary-project-form.pdf)).

## Messages

| Message | Transport | Purpose |
|---|---|---|
| `HELLO` / `WELCOME` | UDP broadcast / unicast | Discover group view, current leader, `election_no`, and `last_seq` |
| `STATE_SYNC` | TCP | Transfer full auction state (including remaining auction durations) and log to a joining/lagging server |
| `JOIN` / `LEAVE` | TCP | Update the leader-maintained server group view (`view_ver`) |
| `HEARTBEAT` | UDP (`Leader ↔ Backups`) | Failure detection, tail-loss check, and cumulative `ACK` via `last_seq` |
| `ELECTION` / `ANSWER` / `COORDINATOR` | TCP | Bully leader election between servers |
| `LOG_SYNC` | TCP | Reconcile missing log entries and view version from surviving peers before a new leader takes over |
| `LEADER_CHANGED` | UDP broadcast (on election & periodically) | Notify clients of the active leader and detect concurrent initial leaders |
| `CREATE_AUCTION` / `PLACE_BID` / `SNAPSHOT` | TCP | Client → leader requests |
| `UPDATE` / `AUCTION_CLOSED` | TCP | Leader → clients live updates after majority commit |
| `DATA(election_no, seq, op)` / `ACK` / `NACK` | UDP IP multicast (`DATA`) / UDP unicast (`ACK`, `NACK`) | Reliable totally ordered replication leader ↔ backups |

## Code

Python 3.10 or newer, no other packages needed.

| File | Content |
|---|---|
| `bidnet/config.py` | Ports, multicast group and timeouts |
| `bidnet/messages.py` | Message names and JSON format |
| `bidnet/network.py` | UDP sockets and length-prefixed TCP messages |
| `bidnet/node.py` | `Node`: shared state (`members`, `leader_id`, `election_no`, `last_seq`), send methods and message handlers |
| `bidnet/heartbeat.py` | `HeartbeatMonitor`: star UDP heartbeats (`Leader ↔ Backups`), failure detection timeouts, and periodic `LEADER_CHANGED` broadcasts |
| `bidnet/election.py` | `Election`: TCP Bully leader election with `election_no`, pre-takeover `LOG_SYNC`, dual-leader resolution, and `COORDINATOR` handover |
| `bidnet/multicast.py` | `ReliableMulticast`: leader calls `publish(op)`, every server gets `deliver(seq, op)` in the same order; `entries_after` and `add_entries` copy the log for `STATE_SYNC` and a new leader |
| `bidnet/auction.py` | `AuctionHouse`: the rules for creating, bidding and closing; `remaining_times` and `set_remaining_times` copy the time left for `STATE_SYNC` |
| `bidnet/auction_server.py` | `AuctionServer`: leader answers clients, replicates their requests with `ReliableMulticast`, closes expired auctions and sends live updates |
| `bidnet/client.py` | `AuctionClient`: finds the leader, reconnects after a leader change and retries requests |
| `bidnet/console.py` | Console commands for sellers and bidders |
| `bidnet/server.py` | `Server`: connects all parts to the server program |

Each part creates its own file in `bidnet/`, registers its handlers with `node.on(type, handler)` and sends with `node.send_udp`, `node.broadcast`, `node.multicast`, `node.send_tcp` or `node.request`. To test a part alone, create nodes and set `members`, `leader_id` and `election_no` by hand.

Run BidNet: start each server and each client in its own terminal, on one or several machines in the same network. They find each other.

```bash
python -m bidnet.server
python -m bidnet.console ada
```

A server prints the current leader, the group and every operation in its order. Stop it with Ctrl+C to leave the group, or kill the leader to see a new election. `--drop-rate 0.3` loses 30% of the `DATA` messages on purpose.

Run the tests:

```bash
python -m unittest
```

Run the multicast demo (three servers, 30% message loss):

```bash
python -m examples.multicast_demo
```

Run the election demo (three servers, automatic Bully failover after leader crash):

```bash
python -m examples.election_demo
```

Run the auction demo (three servers, a leader crash and a winner):

```bash
python -m examples.auction_demo
```

To bid yourself, keep the servers running with `--serve` and start one console per person in other terminals, with the address it prints:

```bash
python -m examples.auction_demo --serve
python -m bidnet.console ada --server <ip>:<port>
```

Without `--server`, the console looks for the servers with a broadcast.

### Network problems

- **macOS:** allow the terminal (or VS Code) under System Settings → Privacy & Security → Local Network, otherwise broadcast and multicast do not work.
- **No internet or a VPN:** the node may choose the wrong address. Set the address of the machine in the local network with `BIDNET_IP`.
- **Broadcasts get lost, for example with a VPN:** set the broadcast address of the network with `BIDNET_BROADCAST`.

```bash
BIDNET_IP=192.168.1.5 BIDNET_BROADCAST=192.168.1.255 python -m unittest
```

## Demo

Run on at least two physical machines on a network that allows UDP broadcast and IP multicast (not eduroam). Demonstrate dynamic node join without preempting the active leader, simulated receiver-side UDP packet drop/reordering recovery via hold-back queue and `NACK`, and killing the leader mid-auction while bidding continues to the same winner.

## How we work

`main` is protected: nobody pushes to it directly. Every change goes through a pull request with one approval from another team member. See [CONTRIBUTING.md](CONTRIBUTING.md).
