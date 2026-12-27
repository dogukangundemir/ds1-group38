"""Client side: finds the leader, stays connected and sends requests.

    client = AuctionClient("ada", on_event=print)   # on_event(text)
    client.start()
    client.create("lamp", start_price=10, duration=60)
    client.bid(auction_id=1, amount=20)

The servers are found with HELLO, or tried from `servers` if broadcasts do not work.
"""

import itertools
import logging
import queue
import threading
import time

from bidnet import messages, network
from bidnet.node import Node

log = logging.getLogger(__name__)

WELCOME_TIMEOUT = 1.0  # seconds to wait for a server after HELLO
REPLY_TIMEOUT = 7.0  # longer than a server waits for its majority
REQUEST_TIMEOUT = 30.0  # seconds until a request is given up
RETRY_INTERVAL = 0.3


class AuctionClient:
    def __init__(self, name, servers=(), on_event=lambda text: None):
        self.name = name
        self.servers = [tuple(address) for address in servers]
        self.on_event = on_event
        self.node = Node("client")
        self.auctions = {}  # auction id -> latest version from the leader

        self._lock = threading.Condition()
        self._connection = None
        self._leader_id = None
        self._election_no = 0  # highest one seen, older leaders are ignored
        self._req_ids = itertools.count(1)
        self._answers = {}  # req_id -> queue for the answer
        self._found = queue.Queue()  # leader addresses from WELCOME
        self._stopped = False
        self.node.on(messages.WELCOME, self._on_welcome)
        self.node.on(messages.LEADER_CHANGED, self._on_leader_changed)

    def start(self):
        self.node.start()
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        with self._lock:
            self._stopped = True
            self._lock.notify_all()
        self._disconnect()
        self.node.stop()

    @property
    def is_connected(self):
        return self._connection is not None

    # Requests

    def create(self, item, start_price, duration):
        return self._request(
            messages.CREATE_AUCTION, item=item, start_price=start_price, duration=duration
        )

    def bid(self, auction_id, amount):
        return self._request(messages.PLACE_BID, auction_id=auction_id, amount=amount)

    def _request(self, message_type, **fields):
        """Send a request and return the answer.

        It is sent again with the same req_id if the leader fails, so it counts once.
        """
        req_id = next(self._req_ids)
        message = self.node.message(message_type, req_id=req_id, name=self.name, **fields)
        deadline = time.monotonic() + REQUEST_TIMEOUT
        try:
            while time.monotonic() < deadline:
                connection = self._wait_for_connection(deadline)
                if connection is None:
                    break
                answer = self._send(connection, message)
                if answer is not None and not answer.get("retry"):
                    return answer
                time.sleep(RETRY_INTERVAL)
            return {"ok": False, "error": "no answer, the request may still count"}
        finally:
            with self._lock:
                self._answers.pop(req_id, None)

    def _send(self, connection, message):
        """Send once. Returns None if there was no answer."""
        answers = queue.Queue()
        with self._lock:
            self._answers[message["req_id"]] = answers
        try:
            connection.send(message)
            return answers.get(timeout=REPLY_TIMEOUT)
        except (OSError, queue.Empty):
            self._disconnect(connection)
            return None

    def _wait_for_connection(self, deadline):
        with self._lock:
            self._lock.wait_for(
                lambda: self._connection or self._stopped, deadline - time.monotonic()
            )
            return None if self._stopped else self._connection

    # Connection to the leader

    def _run(self):
        """Stay connected: whenever the connection ends, look for the leader again."""
        while not self._stopped:
            for address in self._find_servers():
                opened = self._open(address)
                if opened is not None:
                    self._listen(*opened)
                    break
            time.sleep(RETRY_INTERVAL)

    def _find_servers(self):
        """Addresses to try, one after the other."""
        yield from self.servers
        while not self._found.empty():
            self._found.get()
        self.node.broadcast(self.node.message(
            messages.HELLO, role=self.node.role, ip=self.node.ip, port=self.node.port))
        try:
            yield self._found.get(timeout=WELCOME_TIMEOUT)
        except queue.Empty:
            pass

    def _on_welcome(self, message, sender):
        leader = message["members"].get(message["leader_id"])
        if leader is not None:
            self._found.put(tuple(leader))

    def _on_leader_changed(self, message, sender):
        """Sent by the leader. Needed if the old one vanished without closing TCP."""
        with self._lock:
            is_newer = message["election_no"] > self._election_no
            is_other = message["sender_id"] != self._leader_id
            self._election_no = max(self._election_no, message["election_no"])
        if is_newer and is_other:
            self._disconnect()

    def _open(self, address, follow=True):
        """Connect to the leader. Returns the connection and the snapshot, or None."""
        try:
            connection = network.connect(address)
        except OSError:
            return None
        try:
            connection.send(self.node.message(messages.SNAPSHOT, req_id=0))
            snapshot = connection.receive() or {}
        except (OSError, ValueError):
            snapshot = {}
        if snapshot.get("ok") and snapshot["election_no"] >= self._election_no:
            connection.sock.settimeout(None)  # the next update may take long
            return connection, snapshot
        connection.close()
        if follow and snapshot.get("leader"):  # this was a backup
            return self._open(tuple(snapshot["leader"]), follow=False)
        return None

    def _listen(self, connection, snapshot):
        """Handle messages of the leader until the connection ends."""
        self.auctions = {}
        for auction in snapshot["auctions"]:
            self._store(auction)
        with self._lock:
            if snapshot["election_no"] < self._election_no:  # replaced in the meantime
                connection.close()
                return
            self._connection = connection
            self._leader_id = snapshot["sender_id"]
            self._election_no = snapshot["election_no"]
            self._lock.notify_all()
        self.on_event("connected to the leader")
        try:
            while not self._stopped and (message := connection.receive()) is not None:
                self._on_message(message)
        except (OSError, ValueError) as error:
            log.info("connection ended: %s", error)
        self._disconnect(connection)
        if not self._stopped:
            self.on_event("connection lost, looking for the leader")

    def _on_message(self, message):
        if message["type"] in (messages.UPDATE, messages.AUCTION_CLOSED):
            auction = message["auction"]
            is_new = auction["id"] not in self.auctions
            self._store(auction)
            self.on_event(describe_change(auction, is_new))
            return
        with self._lock:
            answers = self._answers.get(message.get("req_id"))
        if answers is not None:
            answers.put(message)

    def _store(self, auction):
        auction["ends_at"] = time.monotonic() + auction["remaining"]
        self.auctions[auction["id"]] = auction

    def _disconnect(self, connection=None):
        """Close the connection and wake up everyone who waits for an answer on it."""
        with self._lock:
            if self._connection is None or connection not in (None, self._connection):
                return False
            closed, self._connection = self._connection, None
            waiting = list(self._answers.values())
        closed.close()
        for answers in waiting:
            answers.put(None)
        return True


def describe_change(auction, is_new):
    name = f"auction {auction['id']} ({auction['item']})"
    if not auction["is_open"]:
        if auction["bidder"] is None:
            return f"{name} closed without a bid"
        return f"{name} closed, {auction['bidder']} wins with {auction['highest_bid']}"
    if is_new:
        return f"{name} opened by {auction['seller']}, starts at {auction['start_price']}"
    return f"{name}: {auction['bidder']} bids {auction['highest_bid']}"
