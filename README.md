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
- **Servers** all run the same code and scale dynamically to any number of nodes (tested with 3–5 servers in the LAN demo). Any server can become leader.
- **Concurrency & framing:** Each node uses Python `threading` (dedicated threads for client TCP handling, discovery, heartbeats, replication/election, and auction timers) with locks protecting shared state. Messages use JSON with `type` and `sender_id` fields (length-prefixed over TCP).
- **Communication:** TCP for client operations, Bully elections, group updates, and state transfer; UDP for broadcast discovery, periodic `LEADER_CHANGED` broadcasts, heartbeats, and leader-to-backup replication.
- **System & failure model:** Partially synchronous network (bounded delays during normal operation; timeouts detect failures). Tolerates **crash faults** (leader, backup, client) and **omission faults** (dropped or delayed UDP messages). Byzantine faults are out of scope.

![BidNet system architecture](docs/architecture.png)

**Operation flow:** client → leader (validate, assign `seq`) → backups over UDP (hold-back queue, store, `ACK`) → leader (after majority `ACK`) → `UPDATE` / `AUCTION_CLOSED` over TCP to connected clients.

## Components

| Part | Approach | Owner |
|---|---|---|
| Dynamic discovery | UDP broadcast `HELLO(role, id, ip, port)` (self-broadcasts ignored), unicast `WELCOME` with group view, view version, leader, epoch, and `last_seq`; new servers run `STATE_SYNC` before joining (`JOIN`); periodic leader `LEADER_CHANGED` UDP broadcasts let clients reconnect and catch concurrent startups; `LEAVE` on exit | TBD |
| Voting (leader election) | Bully algorithm over TCP using auto-generated UUIDs; increments an `epoch` so stale leaders step down; a joining higher-ID server finishes `STATE_SYNC` before taking over; new leader reconciles missing log entries, restarts local monotonic auction timers, and broadcasts `LEADER_CHANGED` over UDP | TBD |
| Fault tolerance | Tolerates crash faults (leader, backup, client) and omission faults; star UDP heartbeats (`Leader ↔ Backups`) carry `(id, epoch, last_seq)` every 1 s (4 s timeout: leader removes crashed backups and updates `view_ver` via `LEAVE`; backups trigger Bully election on leader timeout); majority commit is `floor(N/2) + 1` of active servers (including leader); clients reconnect via `LEADER_CHANGED`/discovery, fetch a snapshot, and retry unacknowledged requests | TBD |
| Reliable ordered multicast | Sequencer-based total order over UDP (leader as sequencer); replicates `CREATE_AUCTION`, `PLACE_BID`, and `CLOSE_AUCTION` as `DATA(epoch, seq, op)`; hold-back queue + `NACK` retransmission (also triggered by leader heartbeat `last_seq`); leader retries unacknowledged `DATA` on timeout and treats backup heartbeat `last_seq` as cumulative `ACK`; duplicates dropped by `(client_id, req_id)` | TBD |
| Auction logic and client | Items, bids, local monotonic duration timers, explicit replicated `CLOSE_AUCTION` (avoids clock skew), console/GUI client | TBD |

Details are in the [updated project form](docs/updated-project-form.pdf) (see also the [preliminary project form](docs/preliminary-project-form.pdf)).

## Messages

| Message | Transport | Purpose |
|---|---|---|
| `HELLO` / `WELCOME` | UDP broadcast / unicast | Discover group view, current leader, epoch, and `last_seq` |
| `STATE_SYNC` | TCP | Transfer full auction state (including remaining auction durations) and log to a joining/lagging server |
| `JOIN` / `LEAVE` | TCP | Update the leader-maintained server group view (`view_ver`) |
| `HEARTBEAT` | UDP (`Leader ↔ Backups`) | Failure detection, tail-loss check, and cumulative `ACK` via `last_seq` |
| `ELECTION` / `ANSWER` / `COORDINATOR` | TCP | Bully leader election between servers |
| `LEADER_CHANGED` | UDP broadcast (on election & periodically) | Notify clients of the active leader and detect concurrent initial leaders |
| `CREATE_AUCTION` / `PLACE_BID` / `SNAPSHOT` | TCP | Client → leader requests |
| `UPDATE` / `AUCTION_CLOSED` | TCP | Leader → clients live updates after majority commit |
| `DATA(epoch, seq, op)` / `ACK` / `NACK` | UDP | Reliable totally ordered replication leader ↔ backups |

## Demo

Run on at least two physical machines on a network that allows broadcast (not eduroam). Demonstrate dynamic node join, simulated UDP drop/reordering recovery via hold-back queue and `NACK`, and killing the leader mid-auction while bidding continues to the same winner.

## How we work

`main` is protected: nobody pushes to it directly. Every change goes through a pull request with one approval from another team member. See [CONTRIBUTING.md](CONTRIBUTING.md).
