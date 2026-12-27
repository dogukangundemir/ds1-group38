import json
import unittest
from unittest import mock

from bidnet import messages
from bidnet.auction import AuctionHouse


def create(client="seller", **fields):
    op = {"type": messages.CREATE_AUCTION, "client_id": client, "name": client}
    return {**op, "item": "lamp", "start_price": 10, "duration": 60, **fields}


def bid(client, amount, auction_id=1):
    op = {"type": messages.PLACE_BID, "client_id": client, "name": client}
    return {**op, "auction_id": auction_id, "amount": amount}


def close(auction_id=1):
    return {"type": messages.CLOSE_AUCTION, "auction_id": auction_id}


class AuctionHouseTest(unittest.TestCase):
    def setUp(self):
        self.house = AuctionHouse()

    def assert_rejected(self, op, reason):
        result = self.house.apply(op)
        self.assertFalse(result["ok"])
        self.assertIn(reason, result["error"])

    def test_highest_bid_wins(self):
        self.assertEqual(self.house.apply(create()), {"ok": True, "auction_id": 1})
        self.assertTrue(self.house.apply(bid("ada", 10))["ok"])
        self.assertTrue(self.house.apply(bid("bob", 15))["ok"])
        self.assertTrue(self.house.apply(close())["ok"])
        auction = self.house.auctions[1]
        self.assertEqual((auction.bidder, auction.highest_bid), ("bob", 15))
        self.assertFalse(auction.is_open)

    def test_auction_without_bids_has_no_winner(self):
        self.house.apply(create())
        self.house.apply(close())
        self.assertIsNone(self.house.auctions[1].bidder)

    def test_low_bids_are_rejected(self):
        self.house.apply(create())
        self.assert_rejected(bid("ada", 9), "at least 10")
        self.house.apply(bid("ada", 20))
        self.assert_rejected(bid("bob", 20), "higher than 20")
        self.assertEqual(self.house.auctions[1].bidder, "ada")

    def test_no_bids_after_the_close(self):
        self.house.apply(create())
        self.house.apply(close())
        self.assert_rejected(bid("ada", 50), "closed")
        self.assert_rejected(close(), "closed")

    def test_seller_cannot_bid(self):
        self.house.apply(create())
        self.assert_rejected(bid("seller", 50), "own auction")

    def test_invalid_values_are_rejected(self):
        for fields in ({"item": " "}, {"item": None}, {"start_price": 0},
                       {"start_price": "10"}, {"duration": 0}, {"duration": True}):
            with self.subTest(fields):
                self.assertFalse(self.house.apply(create(**fields))["ok"])
        self.house.apply(create())
        self.assert_rejected(bid("ada", 12.5), "whole number")
        self.assert_rejected(bid("ada", 50, auction_id=2), "does not exist")
        self.assert_rejected(bid("ada", 50, auction_id=[1]), "does not exist")
        self.assertEqual(len(self.house.auctions), 1)

    def test_result_of_a_request_is_kept_for_retries(self):
        self.house.apply(create(req_id=1))
        self.house.apply({**bid("ada", 5), "req_id": 1})
        self.assertTrue(self.house.results[("seller", 1)]["ok"])
        self.assertFalse(self.house.results[("ada", 1)]["ok"])

    def test_auction_expires_after_its_duration(self):
        with mock.patch("bidnet.auction.time.monotonic") as clock:
            clock.return_value = 100.0
            self.house.apply(create(duration=60))
            clock.return_value = 159.0
            self.assertEqual(self.house.expired(), [])
            clock.return_value = 160.0
            self.assertEqual(self.house.expired(), [1])
            self.house.apply(close())
            self.assertEqual(self.house.expired(), [])

    def test_new_server_takes_over_the_remaining_time(self):
        new = AuctionHouse()
        with mock.patch("bidnet.auction.time.monotonic") as clock:
            clock.return_value = 100.0
            self.house.apply(create(duration=60))
            clock.return_value = 150.0
            new.apply(create(duration=60))
            self.assertEqual(new.auctions[1].remaining(), 60)
            times = json.loads(json.dumps(self.house.remaining_times()))
            new.set_remaining_times(times)
            self.assertEqual(new.auctions[1].remaining(), 10)

    def test_same_operations_give_the_same_state(self):
        other = AuctionHouse()
        for op in (create(), bid("ada", 10), bid("bob", 10), create("ada"), close()):
            self.assertEqual(self.house.apply(op), other.apply(op))
        self.assertEqual(self.house.auctions, other.auctions)


if __name__ == "__main__":
    unittest.main()
