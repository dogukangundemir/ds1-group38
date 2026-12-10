# BidNet – A Fault-Tolerant Distributed Online Auction System

Group 38 project for **Distributed Systems I** (University of Stuttgart, WS 2026/27).

BidNet is a distributed online auction written in Python with plain sockets. Sellers list items with a start price and a deadline, and bidders place bids from their own machines. Every bidder must see the same current highest bid, and the winner must be the same for everybody, even if two bids arrive at the same time or a machine crashes during the auction.

## Team

| Name | GitHub |
|---|---|
| Ahmet Dogukan Gündemir | [@dogukangundemir](https://github.com/dogukangundemir) |
| Hazal Kantar | [@hazalkntr](https://github.com/hazalkntr) |
| Mahdi Saadatbakht | [@mhdsdt](https://github.com/mhdsdt) |
| Varun Aswathappa | [@varun1006](https://github.com/varun1006) |

## Architecture

Client-server model with a replicated server group: one **leader** (the auctioneer) and several **backups**.

- **Clients** (bidders and sellers) run a console or simple GUI. They talk only to the current leader over TCP, never to each other.
- **Servers** all run the same code. The leader accepts bids, orders them and closes auctions at the deadline. Backups hold a full replica of the auction state (items, bids, deadlines). Any server can become leader.
- **Communication:** TCP for bids, updates and replication; UDP broadcast for discovery and heartbeats.
- **Failure model:** crash-stop of clients and servers; asynchronous network with message delay and loss.
- **Size:** 3–5 servers and several clients. The leader is a bottleneck and needs an election after a crash, which is acceptable at this size.

![BidNet system architecture](docs/architecture.png)

**Bid flow:** client → leader (validate, assign sequence number) → backups (store, ACK) → leader → client.

## Components

| Part | Approach | Owner |
|---|---|---|
| Dynamic discovery | UDP broadcast `HELLO(role, id, ip, port)`, unicast `WELCOME` with server list, leader and last sequence number; state transfer for new servers; `JOIN` / `LEAVE`; periodic announcements | TBD |
| Voting (leader election) | Bully algorithm on unique server IDs: `ELECTION` / `ANSWER` / `COORDINATOR`; new leader syncs the log and sends `LEADER_CHANGED` (Chang-Roberts ring as an option) | TBD |
| Fault tolerance | Heartbeats every 1 s, failure suspected after 4 s; election on leader crash; clients reconnect via discovery and resend unacknowledged bids; a bid is confirmed only after a majority of backups stored it | TBD |
| Reliable ordered multicast | Sequencer-based total order with the leader as sequencer: `DATA(seq, bid)`, hold-back queue, `NACK` for gaps, `ACK`; duplicates dropped by `(client_id, bid_id)` | TBD |
| Auction logic and client | Items, bids, deadlines, bid validation, console/GUI client | TBD |

Details for each part are in the [preliminary project form](docs/preliminary-project-form.pdf).

## Messages

| Message | Transport | Purpose |
|---|---|---|
| `HELLO` / `WELCOME` | UDP broadcast / unicast | Discovery of servers and the leader |
| `JOIN` / `LEAVE` | TBD | Group membership |
| `HEARTBEAT` | UDP | Failure detection |
| `ELECTION` / `ANSWER` / `COORDINATOR` | UDP | Bully election |
| `LEADER_CHANGED` | TBD | Tell clients about the new leader |
| `BID` / `UPDATE` | TCP | Client ↔ leader |
| `DATA(seq)` / `ACK` / `NACK` | TCP | Ordered replication leader ↔ backups |

## Demo

At least two physical machines on a network that allows broadcast (not eduroam). The leader is killed during an active auction, and the auction continues with the same bids and the same winner.

## How we work

`main` is protected: nobody pushes to it directly. Every change goes through a pull request with one approval from another team member. See [CONTRIBUTING.md](CONTRIBUTING.md).
