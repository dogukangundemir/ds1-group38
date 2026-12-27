"""Discovery, step 1: find the group (HELLO / WELCOME).

Try it in two terminals: python -m bidnet.discovery
"""

import threading
import time

from bidnet import messages
from bidnet.node import Node


class Discovery:
    def __init__(self, node):
        self.node = node
        self._welcomed = threading.Event()
        node.on(messages.HELLO, self._on_hello)
        node.on(messages.WELCOME, self._on_welcome)

    def find_group(self):
        """Ask 'is anyone there?' three times. Call after node.start()."""
        for _ in range(3):
            self.node.broadcast(self.node.message(
                messages.HELLO, role=self.node.role,
                ip=self.node.ip, port=self.node.port))
            if self._welcomed.wait(1.0):
                return True
        return False

    def start_server(self):
        """Join an existing group, or start a new one as leader."""
        if not self.find_group():
            with self.node.lock:
                self.node.leader_id = self.node.id
                self.node.election_no = 1

    def _on_hello(self, message, sender):
        node = self.node
        with node.lock:
            if node.role != "server" or node.leader_id is None:
                return
            node.send_udp(sender, node.message(
                messages.WELCOME, members=node.members, view_ver=node.view_ver,
                leader_id=node.leader_id, election_no=node.election_no))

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
    discovery = Discovery(node)
    node.start()
    discovery.start_server()
    print("my id:    ", node.id)
    print("leader id:", node.leader_id, "(me)" if node.is_leader else "")
    print("running, press Ctrl+C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()
