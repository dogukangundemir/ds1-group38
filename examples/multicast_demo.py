"""Multicast alone, with a fixed leader and made-up bids.

Starts three servers in one process. The backups lose 30% of the DATA messages.

Usage:
    python -m examples.multicast_demo
"""

import time

from bidnet.multicast import ReliableMulticast
from bidnet.node import Node

SERVERS = 3
BIDS = 10
DROP_RATE = 0.3


def main():
    nodes = [Node() for _ in range(SERVERS)]
    members = {node.id: node.address for node in nodes}
    delivered = [[] for _ in nodes]
    parts = []
    for node, log in zip(nodes, delivered):
        node.members = dict(members)
        node.leader_id = nodes[0].id
        node.election_no = 1
        parts.append(
            ReliableMulticast(node, lambda seq, op, log=log: log.append((seq, op)), DROP_RATE)
        )
    for node, part in zip(nodes, parts):
        node.start()
        part.start()

    for number in range(1, BIDS + 1):
        op = {"client_id": "demo", "req_id": number, "amount": number * 10}
        seq = parts[0].publish(op)
        print(f"bid of {op['amount']} committed as operation {seq}")

    deadline = time.monotonic() + 10
    while any(len(log) < BIDS for log in delivered) and time.monotonic() < deadline:
        time.sleep(0.1)
    for number, log in enumerate(delivered, start=1):
        role = "leader" if number == 1 else "backup"
        print(f"server {number} ({role}): {[op['amount'] for _, op in log]}")
    print("same order everywhere:", all(log == delivered[0] for log in delivered))

    for node, part in zip(nodes, parts):
        part.stop()
        node.stop()


if __name__ == "__main__":
    main()
