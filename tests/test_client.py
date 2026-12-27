import threading
import time
import unittest
from unittest import mock

from bidnet import messages
from bidnet.auction_server import AuctionServer
from bidnet.client import AuctionClient
from bidnet.node import Node


def wait_until(condition, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class ClientTest(unittest.TestCase):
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

    def set_leader(self, leader, election_no):
        for node in self.nodes:
            with node.lock:
                node.leader_id = leader.id
                node.election_no = election_no

    def new_client(self, name, servers=None):
        events = []
        if servers is None:
            servers = [node.address for node in self.nodes]
        client = AuctionClient(name, servers, events.append)
        client.events = events
        self.addCleanup(client.stop)
        return client

    def start_client(self, name, servers=None):
        client = self.new_client(name, servers)
        client.start()
        self.assertTrue(wait_until(lambda: client.is_connected))
        return client

    def test_all_clients_see_the_same_winner(self):
        seller, ada, bob = (self.start_client(name) for name in ("seller", "ada", "bob"))
        self.assertTrue(seller.create("lamp", start_price=10, duration=1)["ok"])
        self.assertTrue(ada.bid(1, 10)["ok"])
        self.assertTrue(bob.bid(1, 25)["ok"])
        self.assertEqual(ada.bid(1, 20)["error"], "bid must be higher than 25")
        for client in (seller, ada, bob):
            closed = "auction 1 (lamp) closed, bob wins with 25"
            self.assertTrue(wait_until(lambda: closed in client.events), client.events)
            self.assertIn("auction 1 (lamp) opened by seller, starts at 10", client.events)
            self.assertIn("auction 1 (lamp): ada bids 10", client.events)

    def test_late_client_gets_the_current_state(self):
        self.start_client("seller").create("lamp", 10, 60)
        self.start_client("ada").bid(1, 15)
        late = self.start_client("bob")
        self.assertEqual(late.auctions[1]["highest_bid"], 15)

    def test_backup_leads_to_the_leader(self):
        client = self.start_client("ada", servers=[self.nodes[2].address])
        self.assertTrue(client.create("lamp", 10, 60)["ok"])
        self.assertEqual(self.nodes[0].last_seq, 1)

    def test_leader_is_found_with_hello(self):
        client = self.new_client("ada", servers=[])

        def answer(message, sender):
            backup = self.nodes[1]
            backup.send_udp(sender, backup.message(
                messages.WELCOME, members=backup.members, leader_id=backup.leader_id))

        self.nodes[1].on(messages.HELLO, answer)
        # Not every network lets broadcasts through, so send HELLO directly.
        client.node.broadcast = lambda message: client.node.send_udp(
            self.nodes[1].address, message)
        client.start()
        self.assertTrue(wait_until(lambda: client.is_connected))

    def test_leader_changed_makes_the_client_reconnect(self):
        client = self.start_client("ada")
        new_leader = self.nodes[1]

        def announce(election_no):
            new_leader.send_udp(client.node.address, new_leader.message(
                messages.LEADER_CHANGED, election_no=election_no))

        announce(election_no=1)  # not newer, so it is ignored
        time.sleep(0.2)
        self.assertEqual(client.events, ["connected to the leader"])
        # The old leader does not notice that it was replaced.
        for node in self.nodes[1:]:
            with node.lock:
                node.leader_id = new_leader.id
                node.election_no = 2
        client.servers = [new_leader.address]
        announce(election_no=2)
        self.assertTrue(wait_until(lambda: client.events.count("connected to the leader") == 2))
        self.assertTrue(client.create("lamp", 10, 60)["ok"])
        self.assertEqual(new_leader.last_seq, 1)

    @mock.patch("bidnet.auction_server.PUBLISH_TIMEOUT", 0.2)
    @mock.patch("bidnet.client.REQUEST_TIMEOUT", 1.5)
    def test_request_is_given_up_without_a_majority(self):
        client = self.start_client("ada")
        for node, server in zip(self.nodes[1:], self.servers[1:]):
            server.stop()
            node.stop()
        answers = []
        threading.Thread(
            target=lambda: answers.append(client.create("lamp", 10, 60)), daemon=True).start()
        self.assertTrue(wait_until(lambda: answers, timeout=5))
        self.assertEqual(answers[0]["error"], "no answer, the request may still count")
        self.assertTrue(client.is_connected)

    @mock.patch("bidnet.client.REQUEST_TIMEOUT", 5.0)
    def test_client_does_not_go_back_to_an_old_leader(self):
        client = self.start_client("ada")  # the old leader is the first one it tries
        new_leader = self.nodes[1]
        for node in self.nodes[1:]:  # the old leader missed the election
            with node.lock:
                node.leader_id = new_leader.id
                node.election_no = 2
        new_leader.send_udp(client.node.address, new_leader.message(
            messages.LEADER_CHANGED, election_no=2))
        self.assertTrue(wait_until(lambda: client.events.count("connected to the leader") == 2))
        self.assertTrue(client.create("lamp", 10, 60)["ok"])
        self.assertEqual((self.nodes[0].last_seq, new_leader.last_seq), (0, 1))

    def test_bidding_continues_after_a_leader_crash(self):
        seller, ada = self.start_client("seller"), self.start_client("ada")
        seller.create("lamp", 10, 60)
        ada.bid(1, 10)
        self.assertTrue(wait_until(lambda: all(n.last_seq == 2 for n in self.nodes)))
        self.servers[0].stop()
        self.nodes[0].stop()

        answers = []
        bid = threading.Thread(target=lambda: answers.append(ada.bid(1, 20)))
        bid.start()  # there is no leader yet, so the client has to keep trying
        time.sleep(0.5)
        self.assertEqual(answers, [])
        self.set_leader(self.nodes[1], election_no=2)
        bid.join(timeout=15)
        self.assertTrue(answers and answers[0]["ok"], answers)
        self.assertEqual(self.nodes[1].last_seq, 3)
        self.assertTrue(wait_until(lambda: seller.auctions[1]["highest_bid"] == 20))


if __name__ == "__main__":
    unittest.main()
