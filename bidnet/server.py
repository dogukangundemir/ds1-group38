"""BidNet server: connects discovery, election, multicast and the auction.

Start one or more servers, on one or several machines in the same network:

    python -m bidnet.server
    python -m bidnet.server --drop-rate 0.3   # lose 30% of the DATA messages on purpose

Press Ctrl+C to leave the group.
"""

import argparse
import logging
import time

from bidnet.auction_server import AuctionServer
from bidnet.discovery import Discovery
from bidnet.election import Election
from bidnet.node import Node

JOIN_TRIES = 5  # the leader may have crashed just now, then the group needs a moment
JOIN_INTERVAL = 2.0  # seconds between two tries


class Server:
    def __init__(self, drop_rate=0.0):
        self.node = Node("server")
        self.auction = AuctionServer(self.node, drop_rate)
        self.multicast = self.auction.multicast
        self.discovery = Discovery(self.node, self._get_state, self._set_state)
        self.election = Election(
            self.node,
            remove_member=self.discovery.remove_member,
            entries_after=self.multicast.entries_after,
            add_entries=self.multicast.add_entries,
        )

    def start(self, may_create=True):
        """Join the group, or start a new one if there is none and `may_create` is set.

        Returns False if it did not work. Then stop this server and use a new one,
        because it may have copied operations the group does not know.
        """
        self.node.start()
        self.auction.start()
        if not (self.discovery.start_server() if may_create else self._join_group()):
            return False
        # Only now: a server that is not in the group must not start elections.
        self.election.start()
        return True

    def leave(self):
        """Stop. A backup tells the leader; if the leader stops, the others elect a new one."""
        self.election.stop()  # first, so that this server does not become leader now
        self.discovery.leave()
        self.stop()

    def stop(self):
        """Stop without telling anyone, like a crash."""
        self.election.stop()
        self.auction.stop()
        self.node.stop()

    def _join_group(self):
        discovery = self.discovery
        if not (discovery.find_group() and discovery.sync_state() and discovery.join()):
            return False
        discovery.start_announcing()
        return True

    # STATE_SYNC: all operations, and how much time the open auctions have left

    def _get_state(self):
        with self.node.lock:
            return {
                "log": self.multicast.entries_after(0),
                "remaining": self.auction.house.remaining_times(),
            }

    def _set_state(self, state):
        with self.node.lock:
            self.multicast.add_entries(1, state["log"])
            self.auction.house.set_remaining_times(state["remaining"])


def start_server(drop_rate=0.0):
    """Start a server that is part of a group. Returns None if it did not work."""
    for attempt in range(JOIN_TRIES):
        if attempt > 0:
            time.sleep(JOIN_INTERVAL)
        # After a failed try there is a group, maybe without a leader for a moment.
        server = Server(drop_rate)
        if server.start(may_create=attempt == 0):
            return server
        server.stop()
    return None


class Status:
    """Prints what changed since the last call."""

    def __init__(self, server):
        self.server = server
        self._group = None
        self._last_seq = 0

    def show(self):
        node = self.server.node
        with node.lock:
            leader_id, election_no = node.leader_id, node.election_no
            members = sorted(node.members)
            ops = self.server.multicast.entries_after(self._last_seq)
        group = (leader_id, election_no, members)
        if group != self._group:
            self._group = group
            leader = "none" if leader_id is None else leader_id[:8]
            me = " (this server)" if leader_id == node.id else ""
            names = ", ".join(server_id[:8] for server_id in members)
            print(f"leader {leader}{me}, election {election_no}, {len(members)} servers: {names}")
        for op in ops:
            self._last_seq += 1
            print(f"operation {self._last_seq}: {describe(op)}")


def describe(op):
    hidden = ("type", "client_id", "req_id")
    fields = ", ".join(f"{name}={value}" for name, value in op.items() if name not in hidden)
    return f"{op['type']} {fields}"


def main():
    parser = argparse.ArgumentParser(description="BidNet server")
    parser.add_argument("--drop-rate", type=float, default=0.0, metavar="SHARE",
                        help="share of DATA messages to lose on purpose, 0 to 1")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")

    print("looking for a group ...")
    server = None
    try:
        server = start_server(args.drop_rate)
        if server is None:
            raise SystemExit("could not join the group, please start again")
        ip, port = server.node.address
        print(f"server {server.node.id[:8]} on {ip}:{port}")
        status = Status(server)
        while True:
            status.show()
            time.sleep(0.2)
    except KeyboardInterrupt:
        print("stopping")
        if server is not None:
            server.leave()


if __name__ == "__main__":
    main()
