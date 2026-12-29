"""Election demo: three servers, automatic Bully failover, and log continuity.

Usage:
    python -m examples.election_demo
"""

import threading
import time

from bidnet.election import Election
from bidnet.multicast import ReliableMulticast
from bidnet.node import Node


def main():
    print_lock = threading.Lock()

    def log_line(text):
        with print_lock:
            print(text, flush=True)

    nodes = [Node("server") for _ in range(3)]
    nodes.sort(key=lambda n: n.id)
    members = {node.id: node.address for node in nodes}
    delivered = [[] for _ in nodes]
    multicasts = []
    elections = []

    for node, log in zip(nodes, delivered):
        node.members = dict(members)
        node.leader_id = nodes[-1].id
        node.election_no = 1
        mc = ReliableMulticast(
            node, lambda seq, op, out=log: out.append((seq, op))
        )
        el = Election(
            node,
            entries_after=mc.entries_after,
            add_entries=mc.add_entries,
            on_leader_change=lambda lid, eno, nid=node.id: log_line(
                f"[{nid[:8]}] new leader: {lid[:8]} (election #{eno})"
            ),
        )
        multicasts.append(mc)
        elections.append(el)

    for node, mc, el in zip(nodes, multicasts, elections):
        node.start()
        mc.start()
        el.start()

    print(f"initial leader: {nodes[-1].id[:8]} (election #1)")
    for i in range(1, 4):
        seq = multicasts[-1].publish({"client_id": "demo", "req_id": i, "amount": i * 10})
        print(f"committed bid {i * 10} as seq {seq}")

    print(f"killing leader {nodes[-1].id[:8]}...")
    elections[-1].stop()
    multicasts[-1].stop()
    nodes[-1].stop()

    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if all(n.leader_id == nodes[1].id and n.election_no >= 2 for n in nodes[:2]):
            break
        time.sleep(0.1)

    for i in range(4, 7):
        seq = multicasts[1].publish({"client_id": "demo", "req_id": i, "amount": i * 10})
        print(f"committed bid {i * 10} as seq {seq} on new leader")

    deadline = time.monotonic() + 5.0
    while any(len(log) < 6 for log in delivered[:2]) and time.monotonic() < deadline:
        time.sleep(0.1)

    for idx in range(2):
        role = "leader" if nodes[idx].is_leader else "backup"
        print(
            f"server {nodes[idx].id[:8]} ({role}): "
            f"{[op['amount'] for _, op in delivered[idx]]}"
        )
    print("same order on survivors:", delivered[0] == delivered[1])

    for node, mc, el in zip(nodes[:2], multicasts[:2], elections[:2]):
        el.stop()
        mc.stop()
        node.stop()


if __name__ == "__main__":
    main()
