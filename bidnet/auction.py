"""Auction rules: create auctions, place bids, pick the winner.

Every server keeps one AuctionHouse and applies the same operations in the same
order, so all of them end up with the same highest bid and the same winner.
`apply` must therefore depend only on the operations, never on the local clock.

Every server also counts down the remaining time, but only the leader acts on it:
an auction ends for everyone with the CLOSE_AUCTION operation.

Prices are whole numbers.
"""

import time
from dataclasses import dataclass, field

from bidnet import messages

MAX_TEXT = 100  # characters in an item or a name
MAX_DURATION = 24 * 60 * 60  # seconds


@dataclass
class Auction:
    id: int
    item: str
    seller_id: str
    seller: str
    start_price: int
    duration: int
    highest_bid: int | None = None
    bidder_id: str | None = None
    bidder: str | None = None
    is_open: bool = True
    # Local clock of this server, so it is not part of the shared state.
    deadline: float = field(default=0.0, compare=False)

    def remaining(self):
        """Seconds until the auction ends."""
        return max(0.0, self.deadline - time.monotonic()) if self.is_open else 0.0

    def public(self):
        """What clients may see. Leaves out the ids of the other clients."""
        return {
            "id": self.id,
            "item": self.item,
            "seller": self.seller,
            "start_price": self.start_price,
            "highest_bid": self.highest_bid,
            "bidder": self.bidder,
            "is_open": self.is_open,
            "remaining": self.remaining(),
        }


class AuctionHouse:
    def __init__(self):
        self.auctions = {}  # auction id -> Auction
        self.results = {}  # (client_id, req_id) -> result, to answer retries

    def check(self, op):
        """Reason why an operation is not allowed, or None if it is."""
        if op["type"] == messages.CREATE_AUCTION:
            return self._check_create(op)
        if op["type"] == messages.PLACE_BID:
            return self._check_bid(op)
        if op["type"] == messages.CLOSE_AUCTION:
            return self._check_open(op)[1]
        return "unknown operation"

    def apply(self, op):
        """Carry out one operation and return its result.

        The rules are checked again here, because another bid may have been
        ordered before this one after the leader checked it.
        """
        result = self._carry_out(op)
        if op.get("req_id") is not None:
            self.results[(op["client_id"], op["req_id"])] = result
        return result

    def expired(self):
        """Ids of the auctions that are still open although their time is over."""
        return [a.id for a in self.auctions.values() if a.is_open and a.remaining() == 0]

    def remaining_times(self):
        """Seconds left per open auction, for STATE_SYNC."""
        return {str(a.id): a.remaining() for a in self.auctions.values() if a.is_open}

    def set_remaining_times(self, times):
        """Take over the times of the leader. Call after its operations were applied."""
        for auction_id, seconds in times.items():
            auction = self.auctions.get(int(auction_id))
            if auction is not None:
                auction.deadline = time.monotonic() + seconds

    def _carry_out(self, op):
        error = self.check(op)
        if error is not None:
            return {"ok": False, "error": error}
        if op["type"] == messages.CREATE_AUCTION:
            auction = Auction(
                id=len(self.auctions) + 1,
                item=op["item"],
                seller_id=op["client_id"],
                seller=op["name"],
                start_price=op["start_price"],
                duration=op["duration"],
                deadline=time.monotonic() + op["duration"],
            )
            self.auctions[auction.id] = auction
        else:
            auction = self.auctions[op["auction_id"]]
            if op["type"] == messages.PLACE_BID:
                auction.highest_bid = op["amount"]
                auction.bidder_id = op["client_id"]
                auction.bidder = op["name"]
            else:
                auction.is_open = False
        return {"ok": True, "auction_id": auction.id}

    def _check_create(self, op):
        if not _is_text(op.get("item")) or not _is_text(op.get("name")):
            return f"item and name need 1 to {MAX_TEXT} characters"
        if not _is_number(op.get("start_price")) or op["start_price"] < 1:
            return "start price must be a whole number of at least 1"
        if not _is_number(op.get("duration")) or not 1 <= op["duration"] <= MAX_DURATION:
            return f"duration must be 1 to {MAX_DURATION} seconds"
        return None

    def _check_bid(self, op):
        auction, error = self._check_open(op)
        if error is not None:
            return error
        if not _is_text(op.get("name")):
            return f"name needs 1 to {MAX_TEXT} characters"
        if not _is_number(op.get("amount")):
            return "bid must be a whole number"
        if op["client_id"] == auction.seller_id:
            return "you cannot bid on your own auction"
        if auction.highest_bid is None and op["amount"] < auction.start_price:
            return f"bid must be at least {auction.start_price}"
        if auction.highest_bid is not None and op["amount"] <= auction.highest_bid:
            return f"bid must be higher than {auction.highest_bid}"
        return None

    def _check_open(self, op):
        auction_id = op.get("auction_id")
        auction = self.auctions.get(auction_id) if _is_number(auction_id) else None
        if auction is None:
            return None, "auction does not exist"
        if not auction.is_open:
            return auction, "auction is closed"
        return auction, None


def _is_text(value):
    return isinstance(value, str) and 1 <= len(value.strip()) and len(value) <= MAX_TEXT


def _is_number(value):
    return isinstance(value, int) and not isinstance(value, bool)
