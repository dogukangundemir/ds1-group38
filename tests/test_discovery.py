import queue
import time
import unittest
from unittest import mock

from bidnet import config, discovery, messages
from bidnet.discovery import Discovery
from bidnet.node import Node


class DiscoveryTest(unittest.TestCase):
    def setUp(self):
        # own port, so that nodes you have running do not answer the tests
        patch = mock.patch.object(config, "DISCOVERY_PORT", 50900)
        patch.start()
        self.addCleanup(patch.stop)
        faster = mock.patch.object(discovery, "ANNOUNCE_INTERVAL", 0.05)
        faster.start()
        self.addCleanup(faster.stop)

    def new_node(self, ops, role="server"):
        node = Node(role)
        discovery = Discovery(node, get_state=lambda: ops, set_state=ops.extend)
        self.addCleanup(node.stop)
        node.start()
        return node, discovery

    def test_first_server_becomes_leader(self):
        node, discovery = self.new_node([])
        self.assertTrue(discovery.start_server())
        self.assertTrue(node.is_leader)
        self.assertEqual(node.election_no, 1)

    def test_new_server_finds_leader_and_copies_state(self):
        leader, first = self.new_node(["bid 1", "bid 2"])
        first.start_server()
        ops = []
        node, second = self.new_node(ops)
        self.assertTrue(second.start_server())
        self.assertEqual(node.leader_id, leader.id)
        self.assertEqual(ops, ["bid 1", "bid 2"])

    def test_client_finds_leader(self):
        leader, first = self.new_node([])
        first.start_server()
        client, discovery = self.new_node([], role="client")
        self.assertTrue(discovery.find_group())
        self.assertEqual(client.leader_id, leader.id)

    def wait_until(self, condition):
        deadline = time.monotonic() + 2
        while not condition() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(condition())

    def test_every_server_gets_the_new_list(self):
        nodes = []
        for _ in range(3):
            node, discovery = self.new_node([])
            self.assertTrue(discovery.start_server())
            nodes.append(node)
        everyone = {node.id: node.address for node in nodes}
        for node in nodes:  # the older servers get the list a moment later
            self.wait_until(lambda: node.members == everyone)
            self.assertEqual(node.view_ver, 2)

    def test_client_is_not_added(self):
        leader, first = self.new_node([])
        first.start_server()
        client, discovery = self.new_node([], role="client")
        self.assertTrue(discovery.find_group())
        self.assertEqual(list(leader.members), [leader.id])

    def test_only_the_leader_adds_servers(self):
        leader, first = self.new_node([])
        first.start_server()
        backup, second = self.new_node([])
        second.start_server()
        node, third = self.new_node([])
        self.assertTrue(third.find_group())
        node.leader_id = backup.id  # ask the wrong server
        self.assertFalse(third.join())
        self.assertNotIn(node.id, leader.members)

    def new_group(self, size):
        servers = []
        for _ in range(size):
            node, discovery = self.new_node([])
            self.assertTrue(discovery.start_server())
            servers.append((node, discovery))
        for node, _ in servers:
            self.wait_until(lambda: len(node.members) == size)
        return servers

    def test_server_that_leaves_is_removed_everywhere(self):
        (leader, _), (backup, _), (leaving, discovery) = self.new_group(3)
        discovery.leave()
        leaving.stop()
        for node in (leader, backup):
            self.wait_until(lambda: leaving.id not in node.members)
            self.assertEqual(len(node.members), 2)

    def test_leader_can_remove_a_crashed_server(self):
        (leader, first), (backup, _), (crashed, _) = self.new_group(3)
        crashed.stop()
        self.assertTrue(first.remove_member(crashed.id))
        self.wait_until(lambda: crashed.id not in backup.members)
        self.assertFalse(first.remove_member(crashed.id))  # already gone

    def test_backup_cannot_remove_servers(self):
        (leader, _), (backup, second) = self.new_group(2)
        self.assertFalse(second.remove_member(leader.id))
        self.assertIn(leader.id, backup.members)

    def test_new_leader_list_counts_even_with_a_known_number(self):
        (old, _), (new, discovery), (backup, _) = self.new_group(3)
        backup.view_ver += 1  # the old leader's last list reached only this one
        old.stop()
        for node in (new, backup):  # election done by hand
            with node.lock:
                node.leader_id, node.election_no = new.id, 2
        self.assertTrue(discovery.remove_member(old.id))
        self.wait_until(lambda: old.id not in backup.members)

    def test_copy_fails_if_leader_is_gone(self):
        leader, first = self.new_node([])
        first.start_server()
        node, second = self.new_node([])
        self.assertTrue(second.find_group())
        leader.stop()
        self.assertFalse(second.sync_state())

    def test_searching_again_forgets_the_old_answer(self):
        leader, first = self.new_node([])
        first.start_server()
        node, second = self.new_node([])
        self.assertTrue(second.find_group())
        leader.stop()
        self.assertFalse(second.find_group())

    def test_only_the_leader_announces_itself(self):
        client = Node("client")
        heard = queue.Queue()
        client.on(messages.LEADER_CHANGED, lambda message, _: heard.put(message))
        self.addCleanup(client.stop)
        client.start()
        (leader, _), _backup = self.new_group(2)
        for _ in range(5):
            message = heard.get(timeout=2)
            self.assertEqual(message["sender_id"], leader.id)
            self.assertEqual(message["election_no"], 1)

    def test_two_leaders_notice_each_other(self):
        heard = queue.Queue()
        for _ in range(2):  # both start a group of their own
            node, search = self.new_node([])
            search.on_other_leader = lambda other, _, me=node.id: heard.put((me, other))
            node.leader_id, node.election_no = node.id, 1
            search.start_announcing()
        pairs = set()
        while len(pairs) < 2:
            pairs.add(heard.get(timeout=2))


if __name__ == "__main__":
    unittest.main()