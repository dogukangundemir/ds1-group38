import io
import time
import unittest
from contextlib import redirect_stdout
from unittest import mock

from bidnet import config
from bidnet.client import AuctionClient
from bidnet.discovery import Discovery
from bidnet.server import Server, Status, start_server


def wait_until(condition, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class ServerTest(unittest.TestCase):
    """All parts together: discovery, election, multicast, auction and client."""

    def setUp(self):
        # Own ports, so that other running nodes do not disturb the tests.
        for name, value in (("DISCOVERY_PORT", 50910), ("MULTICAST_PORT", 50911),
                            ("HEARTBEAT_INTERVAL", 0.2), ("HEARTBEAT_TIMEOUT", 1.5)):
            patch = mock.patch.object(config, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def new_server(self, drop_rate=0.0):
        server = Server(drop_rate)
        self.addCleanup(server.stop)
        self.assertTrue(server.start())
        return server

    def new_group(self, size, drop_rate=0.0):
        servers = [self.new_server(drop_rate) for _ in range(size)]
        self.assertTrue(wait_until(lambda: all(len(s.node.members) == size for s in servers)))
        return servers

    def new_client(self, name):
        client = AuctionClient(name)
        self.addCleanup(client.stop)
        client.start()
        self.assertTrue(wait_until(lambda: client.is_connected))
        return client

    def assert_same_log(self, servers):
        def logs():
            return [server.multicast.entries_after(0) for server in servers]

        self.assertTrue(wait_until(lambda: all(log == logs()[0] for log in logs())))

    def test_bidding_continues_after_a_leader_crash(self):
        servers = self.new_group(3, drop_rate=0.3)
        seller, ada = self.new_client("seller"), self.new_client("ada")
        self.assertTrue(seller.create("lamp", 10, 60)["ok"])
        self.assertTrue(ada.bid(1, 20)["ok"])

        servers.pop(0).stop()
        self.assertTrue(ada.bid(1, 30)["ok"])
        self.assertTrue(wait_until(lambda: len({s.node.leader_id for s in servers}) == 1))
        self.assertEqual(sum(s.node.is_leader for s in servers), 1)
        self.assertTrue(all(len(s.node.members) == 2 for s in servers))
        self.assert_same_log(servers)

    def test_new_server_copies_auctions_and_remaining_time(self):
        first = self.new_server()
        self.new_client("seller").create("lamp", 10, 60)
        with first.node.lock:
            first.auction.house.set_remaining_times({"1": 20})
        second = self.new_server()
        self.assertFalse(second.node.is_leader)
        self.assert_same_log([first, second])
        self.assertLess(second.auction.house.auctions[1].remaining(), 20)

    def test_leaving_server_is_removed(self):
        first, second = self.new_group(2)
        second.leave()
        self.assertTrue(wait_until(lambda: list(first.node.members) == [first.node.id], 1.0))

    def test_join_after_a_leader_crash_uses_only_the_new_log(self):
        first = self.new_server()
        failed = []

        def join_fails_once(discovery):
            # The leader stored one more operation and crashed after the copy.
            if not failed:
                failed.append(discovery.node.id)
                discovery.set_state({"log": [{"type": "OLD"}], "remaining": {}})
                return False
            return original(discovery)

        original = Discovery.join
        first.multicast.publish({"type": "NEW", "client_id": "c", "req_id": 1})
        with mock.patch("bidnet.server.JOIN_INTERVAL", 0), mock.patch.object(
            Discovery, "sync_state", autospec=True, side_effect=self.skip_first_copy()
        ), mock.patch.object(Discovery, "join", join_fails_once):
            second = start_server()
        self.addCleanup(second.stop)
        self.assertNotEqual(second.node.id, failed[0])
        self.assertEqual([op["type"] for op in second.multicast.entries_after(0)], ["NEW"])

    @staticmethod
    def skip_first_copy():
        original, calls = Discovery.sync_state, []

        def sync(discovery):
            calls.append(1)
            return True if len(calls) == 1 else original(discovery)

        return sync

    def test_only_the_first_try_may_start_a_group(self):
        with mock.patch("bidnet.server.JOIN_INTERVAL", 0), mock.patch(
            "bidnet.server.JOIN_TRIES", 2
        ), mock.patch.object(Discovery, "start_server", return_value=False):
            self.assertIsNone(start_server())

    def test_status_prints_only_changes(self):
        server = self.new_server()
        server.multicast.publish({"type": "PLACE_BID", "client_id": "c", "req_id": 1, "amount": 5})
        status, output = Status(server), io.StringIO()
        with redirect_stdout(output):
            status.show()
            status.show()
        lines = output.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertIn("(this server), election 1, 1 servers", lines[0])
        self.assertEqual(lines[1], "operation 1: PLACE_BID amount=5")


if __name__ == "__main__":
    unittest.main()
