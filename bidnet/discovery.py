"""Discovery: find the group (HELLO / WELCOME), copy its state (STATE_SYNC)
join it (JOIN), leave it (LEAVE) and announce its leader (LEADER_CHANGED).

Try it in two terminals: python -m bidnet.discovery
"""

import logging
import threading
import time

from bidnet import messages
from bidnet.node import Node

ANNOUNCE_INTERVAL = 2.0  # seconds between two LEADER_CHANGED

log = logging.getLogger(__name__)


class Discovery:
    def __init__(self, node, get_state, set_state, on_other_leader=None):
        """get_state() returns the operations so far, set_state(ops) stores them.

        on_other_leader(server_id, election_no) is called on a leader that hears
        another leader. It must return quickly.
        """
        self.on_other_leader = on_other_leader
        self.node = node
        self.get_state = get_state
        self.set_state = set_state
        self._welcomed = threading.Event()
        self._list_election_no = 0  # election in which `members` was made
        node.on(messages.HELLO, self._on_hello)
        node.on(messages.WELCOME, self._on_welcome)
        node.on(messages.STATE_SYNC, self._on_state_sync)
        node.on(messages.JOIN, self._on_join)
        node.on(messages.LEAVE, self._on_leave)
        node.on(messages.LEADER_CHANGED, self._on_leader_changed)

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
        """Find a group and join it, or start a new one as leader.

        Returns False if there is a group but joining it did not work.
        """
        if self.find_group():
            if not (self.sync_state() and self.join()):
                return False
        else:
            with self.node.lock:
                self.node.leader_id = self.node.id
                self.node.election_no = 1
        self.start_announcing()
        return True

    def start_announcing(self):
        """While this server is the leader, tell everyone every few seconds.

        Backups run this too, so a newly elected leader starts by itself.
        """
        threading.Thread(target=self._announce, daemon=True).start()

    def _announce(self):
        node = self.node
        while not node._stopped.wait(ANNOUNCE_INTERVAL):  # ends on node.stop()
            with node.lock:
                if not node.is_leader:
                    continue
                message = node.message(
                    messages.LEADER_CHANGED, election_no=node.election_no)
            node.broadcast(message)

    def _on_leader_changed(self, message, sender):
        with self.node.lock:
            if not self.node.is_leader:
                return
        log.warning("there is a second leader: %s", message["sender_id"])
        if self.on_other_leader is not None:
            self.on_other_leader(message["sender_id"], message["election_no"])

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

    def join(self):
        """Ask the leader to add this server to the group."""
        with self.node.lock:
            address = self.node.members.get(self.node.leader_id)
        if address is None:
            return False
        reply = self.node.request(address, self.node.message(
            messages.JOIN, ip=self.node.ip, port=self.node.port))
        if reply is None or reply.get("members") is None:
            return False
        self._use_list(reply)
        return True

    def leave(self):
        """Tell the leader that this server is shutting down.

        A leader that stops sends nothing: the election notices it is gone.
        """
        with self.node.lock:
            if self.node.is_leader:
                return
            address = self.node.members.get(self.node.leader_id)
        if address is not None:
            self.node.send_tcp(address, self.node.message(messages.LEAVE))

    def remove_member(self, server_id):
        """Leader only: take a server off the list and tell the others.

        For servers that left or crashed. Returns False if nothing changed.
        """
        node = self.node
        with node.lock:
            if (not node.is_leader or server_id == node.id
                    or server_id not in node.members):
                return False
            del node.members[server_id]
            node.view_ver += 1
            self._list_election_no = node.election_no
            update = node.message(
                messages.LEAVE, members=dict(node.members),
                view_ver=node.view_ver, election_no=node.election_no)
        for other_id, address in update["members"].items():
            if other_id != node.id:
                node.send_tcp(address, update)
        return True

    def _on_leave(self, message, connection):
        if "members" in message:  # the leader sends the new server list
            self._use_list(message)
        else:  # a server says goodbye
            self.remove_member(message["sender_id"])

    def _on_join(self, message, connection):
        if "members" in message:  # the leader sends the new server list
            self._use_list(message)
        else:  # a new server asks to be added
            self._add_member(message, connection)

    def _add_member(self, message, connection):
        node = self.node
        new_id = message["sender_id"]
        with node.lock:
            if not node.is_leader:
                connection.send(node.message(messages.JOIN, members=None))
                return
            node.members[new_id] = (message["ip"], message["port"])
            node.view_ver += 1
            self._list_election_no = node.election_no
            update = node.message(
                messages.JOIN, members=dict(node.members),
                view_ver=node.view_ver, election_no=node.election_no)
        connection.send(update)
        # tell the other servers, outside the lock because TCP can be slow
        for server_id, address in update["members"].items():
            if server_id not in (node.id, new_id):
                node.send_tcp(address, update)

    def _use_list(self, message):
        """Replace the server list, if it is from the leader and newer."""
        node = self.node
        # a newer election wins, then the higher list number
        version = (message["election_no"], message["view_ver"])
        with node.lock:
            if (message["sender_id"] != node.leader_id
                    or version <= (self._list_election_no, node.view_ver)):
                return
            self._list_election_no = message["election_no"]
            node.members.clear()
            for server_id, address in message["members"].items():
                node.members[server_id] = tuple(address)
            node.view_ver = message["view_ver"]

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
            self._list_election_no = message["election_no"]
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
        shown = None
        while True:
            if len(node.members) != shown:
                shown = len(node.members)
                print("servers in the group:", shown)
            time.sleep(1)
    except KeyboardInterrupt:
        discovery.leave()
        node.stop()