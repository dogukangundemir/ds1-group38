import unittest
from unittest import mock

from bidnet import config
from bidnet.discovery import Discovery
from bidnet.node import Node


class DiscoveryTest(unittest.TestCase):
    def setUp(self):
        # own port, so that nodes you have running do not answer the tests
        patch = mock.patch.object(config, "DISCOVERY_PORT", 50900)
        patch.start()
        self.addCleanup(patch.stop)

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


if __name__ == "__main__":
    unittest.main()