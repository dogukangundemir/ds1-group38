"""Auction with three servers in one process and a leader set by hand.

Usage:
    python -m examples.auction_demo           # bids, a leader crash and a winner
    python -m examples.auction_demo --serve   # keep the servers running for the console
"""

import sys
import time

from bidnet.auction_server import AuctionServer
from bidnet.client import AuctionClient
from bidnet.node import Node

DROP_RATE = 0.3


def set_leader(nodes, leader, election_no):
    for node in nodes:
        with node.lock:
            node.leader_id = leader.id
            node.election_no = election_no


def copy_missing(source, target):
    """What the election does first: a new leader needs every stored operation."""
    after = target.node.last_seq
    target.multicast.add_entries(after + 1, source.multicast.entries_after(after))


def bid(client, amount):
    answer = client.bid(1, amount)
    print(f"{client.name} bids {amount}: {'accepted' if answer['ok'] else answer['error']}")


def play(nodes, servers):
    addresses = [node.address for node in nodes]
    seller = AuctionClient("seller", addresses)
    ada = AuctionClient("ada", addresses)
    bob = AuctionClient("bob", addresses, on_event=lambda text: print(f"  bob sees: {text}"))
    clients = [seller, ada, bob]
    for client in clients:
        client.start()

    seller.create("lamp", start_price=10, duration=6)
    bid(ada, 10)
    bid(bob, 20)
    bid(ada, 15)
    print("the leader crashes")
    servers[0].stop()
    nodes[0].stop()
    copy_missing(servers[2], servers[1])
    set_leader(nodes[1:], nodes[1], election_no=2)
    bid(ada, 30)

    while any(server.house.auctions[1].is_open for server in servers[1:]):
        time.sleep(0.1)
    for number, server in enumerate(servers[1:], start=2):
        auction = server.house.auctions[1]
        print(f"server {number}: {auction.bidder} wins with {auction.highest_bid}")
    time.sleep(0.5)  # let bob see the result
    for client in clients:
        client.stop()


def main():
    nodes = [Node() for _ in range(3)]
    servers = [AuctionServer(node, DROP_RATE) for node in nodes]
    for node in nodes:
        node.members = {other.id: other.address for other in nodes}
    set_leader(nodes, nodes[0], election_no=1)
    for node, server in zip(nodes, servers):
        node.start()
        server.start()

    if "--serve" in sys.argv:
        ip, port = nodes[0].address
        print(f"connect with: python -m bidnet.console <name> --server {ip}:{port}")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
    else:
        play(nodes, servers)

    for node, server in zip(nodes, servers):
        server.stop()
        node.stop()


if __name__ == "__main__":
    main()
