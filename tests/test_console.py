import time
import unittest
from unittest import mock

from bidnet.console import run_command


class ConsoleTest(unittest.TestCase):
    def setUp(self):
        self.client = mock.Mock(auctions={})

    def test_create_and_bid(self):
        self.client.create.return_value = {"ok": True, "auction_id": 3}
        self.assertEqual(run_command(self.client, 'create "old lamp" 10 60'), "auction 3 created")
        self.client.create.assert_called_with("old lamp", 10, 60)
        self.client.bid.return_value = {"ok": False, "error": "auction is closed"}
        self.assertEqual(run_command(self.client, "bid 3 20"), "rejected: auction is closed")
        self.client.bid.assert_called_with(3, 20)

    def test_list(self):
        self.assertEqual(run_command(self.client, "list"), "no auctions yet")
        lamp = {"id": 1, "item": "lamp", "start_price": 10, "highest_bid": None,
                "bidder": None, "is_open": True, "ends_at": time.monotonic() + 30}
        chair = {**lamp, "id": 2, "item": "chair", "highest_bid": 12, "bidder": "ada",
                 "is_open": False}
        self.client.auctions = {1: lamp, 2: chair}
        self.assertEqual(
            run_command(self.client, "list"),
            "1: lamp, no bids, starts at 10, 30 s left\n2: chair, 12 by ada, closed",
        )

    def test_wrong_input_shows_the_help(self):
        for line in ("bid 1", "bid one 5", 'create "lamp 1 2', "sell", "''"):
            with self.subTest(line):
                self.assertIn("create <item>", run_command(self.client, line))


if __name__ == "__main__":
    unittest.main()
