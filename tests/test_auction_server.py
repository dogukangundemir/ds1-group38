import threading
import time
import unittest
from unittest import mock

from bidnet import messages, network
from bidnet.auction_server import AuctionServer
from bidnet.node import Node


def wait_until(condition, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class AuctionServerTest(unittest.TestCase):
    def setUp(self):
        """Three servers with a fixed group view; the first one is the leader."""
        self.nodes = [Node() for _ in range(3)]
        self.servers = [AuctionServer(node) for node in self.nodes]
        for node in self.nodes:
            node.members = {other.id: other.address for other in self.nodes}
            self.addCleanup(node.stop)
        self.set_leader(self.nodes[0], election_no=1)
        for node, server in zip(self.nodes, self.servers):
            self.addCleanup(server.stop)
            node.start()
            server.start()
        self.client = Node("client")
        self.addCleanup(self.client.stop)

    def set_leader(self, leader, election_no):
        for node in self.nodes:
            with node.lock:
                node.leader_id = leader.id
                node.election_no = election_no

    def ask(self, message_type, req_id, server=0, sender_id=None, **fields):
        message = self.client.message(message_type, req_id=req_id, name="ada", **fields)
        message["sender_id"] = sender_id or self.client.id
        return self.client.request(self.nodes[server].address, message, timeout=8)

    def create(self, req_id=1, duration=60, server=0):
        fields = {"item": "lamp", "start_price": 10, "duration": duration}
        return self.ask(messages.CREATE_AUCTION, req_id, server, "seller", **fields)

    def bid(self, req_id, amount, server=0, sender_id=None):
        fields = {"auction_id": 1, "amount": amount}
        return self.ask(messages.PLACE_BID, req_id, server, sender_id, **fields)

    def highest_bids(self):
        return [s.house.auctions[1].highest_bid if s.house.auctions else None
                for s in self.servers]

    def test_bid_reaches_all_servers(self):
        self.assertEqual(self.create()["auction_id"], 1)
        answer = self.bid(7, 20)
        self.assertEqual((answer["ok"], answer["req_id"]), (True, 7))
        self.assertTrue(wait_until(lambda: self.highest_bids() == [20, 20, 20]))

    def test_concurrent_bids_give_the_same_winner(self):
        self.create()
        threads = [
            threading.Thread(target=self.bid, args=(1, amount, 0, f"client {amount}"))
            for amount in range(10, 30)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertTrue(wait_until(lambda: self.highest_bids() == [29, 29, 29]))

    def closed(self):
        return [bool(s.house.auctions) and not s.house.auctions[1].is_open
                for s in self.servers]

    def test_auction_closes_on_all_servers(self):
        self.create(duration=1)
        self.bid(1, 20)
        self.assertTrue(wait_until(lambda: all(self.closed()), timeout=5))
        self.assertEqual(self.bid(2, 30)["error"], "auction is closed")
        self.assertEqual(self.highest_bids(), [20, 20, 20])

    def test_new_leader_closes_the_auction(self):
        self.create(duration=2)
        self.assertTrue(wait_until(lambda: self.nodes[1].last_seq == 1))
        self.servers[0].stop()
        self.nodes[0].stop()
        self.set_leader(self.nodes[1], election_no=2)
        self.assertTrue(wait_until(lambda: self.closed()[1:] == [True, True]))
        self.assertEqual(self.nodes[1].last_seq, 2)

    def test_low_bid_is_rejected_without_replicating_it(self):
        self.create()
        answer = self.bid(1, 5)
        self.assertEqual((answer["ok"], answer["error"]), (False, "bid must be at least 10"))
        self.assertEqual(self.nodes[0].last_seq, 1)

    def test_retry_gets_the_first_answer(self):
        self.create()
        self.assertTrue(self.bid(1, 20)["ok"])
        self.assertTrue(self.bid(1, 20)["ok"])
        self.assertEqual(self.nodes[0].last_seq, 2)

    def test_retry_at_a_new_leader_counts_once(self):
        self.create()
        self.bid(1, 20)
        self.assertTrue(wait_until(lambda: self.nodes[1].last_seq == 2))
        self.set_leader(self.nodes[1], election_no=2)
        self.assertTrue(self.bid(1, 20, server=1)["ok"])
        self.assertEqual(self.nodes[1].last_seq, 2)

    def stop_servers(self, *indexes):
        for index in indexes:
            self.servers[index].stop()
            self.nodes[index].stop()

    @mock.patch("bidnet.auction_server.PUBLISH_TIMEOUT", 0.5)
    def test_new_leader_confirms_a_retry_only_with_a_majority(self):
        self.create()
        self.bid(1, 20)
        self.assertTrue(wait_until(lambda: self.highest_bids()[1] == 20))
        self.stop_servers(0, 2)
        self.set_leader(self.nodes[1], election_no=2)
        answer = self.bid(1, 20, server=1)
        self.assertEqual((answer["ok"], answer.get("retry")), (False, True))

    @mock.patch("bidnet.auction_server.PUBLISH_TIMEOUT", 0.5)
    def test_stored_bid_is_not_rejected_after_the_end(self):
        self.create(duration=2)
        self.stop_servers(1, 2)
        self.assertTrue(self.bid(1, 20)["retry"])  # stored, but no majority
        auction = self.servers[0].house.auctions[1]
        self.assertTrue(wait_until(lambda: auction.remaining() == 0))
        self.assertTrue(self.bid(1, 20).get("retry"))
        with self.nodes[0].lock:  # the crashed backups leave the group
            self.nodes[0].members = {self.nodes[0].id: self.nodes[0].address}
        # It is committed in the next round of the multicast, which may take a moment.
        self.assertTrue(wait_until(lambda: self.bid(1, 20)["ok"]))
        self.assertTrue(wait_until(lambda: not auction.is_open))
        self.assertEqual(auction.highest_bid, 20)

    def subscribe(self):
        connection = network.connect(self.nodes[0].address, timeout=5)
        self.addCleanup(connection.close)
        connection.send(self.client.message(messages.SNAPSHOT, req_id=1))
        return connection, connection.receive()

    def test_snapshot_is_followed_by_live_updates(self):
        self.create(duration=1)
        connection, snapshot = self.subscribe()
        self.assertEqual([a["item"] for a in snapshot["auctions"]], ["lamp"])
        self.bid(1, 20)
        update = connection.receive()
        self.assertEqual((update["type"], update["auction"]["highest_bid"]), ("UPDATE", 20))
        self.assertNotIn(self.client.id, str(update["auction"]))
        closed = connection.receive()
        self.assertEqual((closed["type"], closed["auction"]["bidder"]), ("AUCTION_CLOSED", "ada"))

    def test_clients_are_disconnected_when_the_leader_changes(self):
        connection, _ = self.subscribe()
        self.set_leader(self.nodes[1], election_no=2)
        self.assertIsNone(connection.receive())

    def test_backup_gives_no_snapshot(self):
        message = self.client.message(messages.SNAPSHOT, req_id=1)
        self.assertTrue(self.client.request(self.nodes[1].address, message)["retry"])

    def test_backup_names_the_leader(self):
        answer = self.create(server=1)
        self.assertTrue(answer["retry"])
        self.assertEqual(tuple(answer["leader"]), self.nodes[0].address)

    def test_invalid_request_gets_an_answer(self):
        self.assertFalse(self.ask(messages.PLACE_BID, None)["ok"])
        self.assertFalse(self.ask(messages.PLACE_BID, 1, auction_id={}, amount="x")["ok"])


if __name__ == "__main__":
    unittest.main()
