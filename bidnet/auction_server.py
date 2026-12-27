"""Server side of the auction: answers the clients and replicates what they do.

    server = AuctionServer(node)
    node.start()
    server.start()

Clients send CREATE_AUCTION and PLACE_BID with a `req_id` over TCP. The answer has
the same type and `req_id`, plus `ok` and either `auction_id` or `error`. With
`retry` set, the client should send the same request again, to `leader` if given.
"""

import logging
import threading

from bidnet import messages
from bidnet.auction import AuctionHouse
from bidnet.multicast import NotLeaderError, ReliableMulticast
from bidnet.network import Connection

log = logging.getLogger(__name__)

PUBLISH_TIMEOUT = 5.0  # seconds to wait for a majority
CLOSE_INTERVAL = 0.2  # seconds between two checks for expired auctions

# Fields of a request that become part of the operation
FIELDS = {
    messages.CREATE_AUCTION: ("name", "item", "start_price", "duration"),
    messages.PLACE_BID: ("name", "auction_id", "amount"),
}


class AuctionServer:
    def __init__(self, node, drop_rate=0.0):
        self.node = node
        self.house = AuctionHouse()  # protected by node.lock
        self.multicast = ReliableMulticast(node, self._deliver, drop_rate)
        self._stopped = threading.Event()
        for message_type in FIELDS:
            node.on(message_type, self._on_request)

    def start(self):
        self.multicast.start()
        threading.Thread(target=self._close_loop, daemon=True).start()

    def stop(self):
        self._stopped.set()
        self.multicast.stop()

    def _deliver(self, seq, op):
        """Called in the same order on every server, with the node lock held."""
        self.house.apply(op)

    # Closing

    def _close_loop(self):
        while not self._stopped.wait(CLOSE_INTERVAL):
            with self.node.lock:
                expired = self.house.expired() if self.node.is_leader else []
            for auction_id in expired:
                self._close(auction_id)

    def _close(self, auction_id):
        """Close an auction on all servers. The winner is the highest bid ordered before."""
        op = {
            "type": messages.CLOSE_AUCTION,
            "auction_id": auction_id,
            "client_id": "auctioneer",  # with req_id: retries are stored only once
            "req_id": auction_id,
        }
        try:
            self.multicast.publish(op, PUBLISH_TIMEOUT)
        except (NotLeaderError, TimeoutError) as error:  # tried again in the next round
            log.warning("could not close auction %s: %r", auction_id, error)

    # Requests, each connection has its own thread in Node

    def _on_request(self, message, sender):
        if not isinstance(sender, Connection):  # clients use TCP
            return
        answer = self._answer(message)
        sender.send(self.node.message(message["type"], req_id=message.get("req_id"), **answer))

    def _answer(self, message):
        req_id = message.get("req_id")
        if not isinstance(req_id, int):
            return {"ok": False, "error": "req_id is missing"}
        op = {"type": message["type"], "client_id": message["sender_id"], "req_id": req_id}
        for name in FIELDS[message["type"]]:
            op[name] = message.get(name)

        with self.node.lock:
            if not self.node.is_leader:
                return self._not_leader()
            result = self.house.results.get((op["client_id"], req_id))
            if result is not None:  # a retry, the first answer got lost
                return result
            error = self._check(op)
            if error is not None:
                return {"ok": False, "error": error}
        try:
            self.multicast.publish(op, PUBLISH_TIMEOUT)
        except NotLeaderError:
            return self._not_leader()
        except TimeoutError:
            return {"ok": False, "error": "no majority of the servers answered", "retry": True}
        except ValueError as error:
            return {"ok": False, "error": str(error)}
        with self.node.lock:
            return self.house.results[(op["client_id"], req_id)]

    def _check(self, op):
        """Reject what is clearly not allowed before it is sent to all servers."""
        error = self.house.check(op)
        if error is None and op["type"] == messages.PLACE_BID:
            if self.house.auctions[op["auction_id"]].remaining() == 0:
                return "auction is closed"
        return error

    def _not_leader(self):
        with self.node.lock:
            leader = self.node.members.get(self.node.leader_id)
        return {"ok": False, "error": "not the leader", "retry": True, "leader": leader}
