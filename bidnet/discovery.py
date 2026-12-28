"""Discovery: find the group (HELLO / WELCOME) and copy its state (STATE_SYNC).

Try it in two terminals: python -m bidnet.discovery
"""

import threading
import time

from bidnet import messages
from bidnet.node import Node


class Discovery:
    def __init__(self, node, get_state, set_state):
        """get_state() returns the operations so far, set_state(ops) stores them."""
        self.node = node
        self.get_state = get_state
        self.set_state = set_state
        self._welcomed = threading.Event()
        node.on(messages.HELLO, self._on_hello)
        node.on(messages.WELCOME, self._on_welcome)
        node.on(messages.STATE_SYNC, self._on_state_sync)

    def find_group(self):
        """Ask 'is anyone there?' three times. Call after node.start()."""
        self._welcomed.clear()  # forget the answer of an earlier search
        for _ in range(3):
            self.node.broadcast(self.node.message(
                messages.HELLO, role=self.node.role,
                ip=self.node.ip, port=self.node.port))
            if self._welcomed.wait(1.0):
                return True
        return False

    def start_server(self):
        """Find a group and copy its state, or start a new one as leader.

        Returns False if there is a group but the state could not be copied.
        """
        if self.find_group():
            return self.sync_state()
        with self.node.lock:
            self.node.leader_id = self.node.id
            self.node.election_no = 1
        return True

    def sync_state(self):
        """Ask the leader for everything that happened so far."""
        with self.node.lock:
            address = self.node.members.get(self.node.leader_id)
        if address is None:
            return False
        # not inside the lock: waiting for the answer can take a while
        reply = self.node.request(address, self.node.message(messages.STATE_SYNC))
        if reply is None or reply.get("ops") is None:
            return False
        self.set_state(reply["ops"])
        return True

    def _on_hello(self, message, sender):
        node = self.node
        with node.lock:
            if node.role != "server" or node.leader_id is None:
                return
            node.send_udp(sender, node.message(
                messages.WELCOME, members=node.members, view_ver=node.view_ver,
                leader_id=node.leader_id, election_no=node.election_no))

    def _on_state_sync(self, message, connection):
        # only the leader is sure to have everything
        with self.node.lock:  # leadership must not change in between
            ops = self.get_state() if self.node.is_leader else None
        connection.send(self.node.message(messages.STATE_SYNC, ops=ops))

    def _on_welcome(self, message, sender):
        node = self.node
        with node.lock:
            if self._welcomed.is_set():
                return
            for server_id, address in message["members"].items():
                node.members[server_id] = tuple(address)
            node.view_ver = message["view_ver"]
            node.leader_id = message["leader_id"]
            node.election_no = message["election_no"]
            self._welcomed.set()


if __name__ == "__main__":
    node = Node("server")
    ops = []  # fake state until multicast is connected
    discovery = Discovery(node, get_state=lambda: ops, set_state=ops.extend)
    node.start()
    ready = discovery.start_server()
    if node.is_leader:
        ops.extend(["bid 1", "bid 2"])
    print("my id:    ", node.id)
    print("leader id:", node.leader_id, "(me)" if node.is_leader else "")
    print("state:    ", ops if ready else "could not copy it from the leader")
    print("running, press Ctrl+C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()