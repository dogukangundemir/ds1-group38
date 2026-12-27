import queue
import socket
import unittest
from unittest import mock

from bidnet import config, messages, network
from bidnet.node import Node


class LocalIpTest(unittest.TestCase):
    def test_address_can_be_set_by_hand(self):
        with mock.patch.object(config, "NODE_IP", "192.168.1.5"):
            self.assertEqual(network.local_ip(), "192.168.1.5")

    def test_missing_route_is_reported(self):
        with mock.patch.object(config, "NODE_IP", None):
            with mock.patch("bidnet.network.socket.socket.connect", side_effect=OSError):
                with self.assertLogs("bidnet.network", "WARNING"):
                    self.assertEqual(network.local_ip(), "127.0.0.1")


class NodeTest(unittest.TestCase):
    def setUp(self):
        self.a = self.new_node()
        self.b = self.new_node()

    def new_node(self, role="server"):
        node = Node(role)
        self.addCleanup(node.stop)
        node.received = queue.Queue()
        node.start()
        return node

    def collect(self, node, message_type):
        def handler(message, sender):
            # Other nodes in the same network may be running at the same time.
            if message["sender_id"] in (self.a.id, self.b.id):
                node.received.put(message)

        node.on(message_type, handler)

    def test_udp_message_arrives(self):
        self.collect(self.b, messages.HEARTBEAT)
        self.a.send_udp(self.b.address, self.a.message(messages.HEARTBEAT, last_seq=3))
        message = self.b.received.get(timeout=2)
        self.assertEqual((message["sender_id"], message["last_seq"]), (self.a.id, 3))

    def test_broadcast_reaches_servers_and_clients_but_not_the_sender(self):
        client = self.new_node("client")
        for node in (self.a, self.b, client):
            self.collect(node, messages.HELLO)
        self.a.broadcast(self.a.message(messages.HELLO))
        self.assertEqual(self.b.received.get(timeout=2)["sender_id"], self.a.id)
        self.assertEqual(client.received.get(timeout=2)["sender_id"], self.a.id)
        with self.assertRaises(queue.Empty):
            self.a.received.get(timeout=0.3)

    def test_multicast_reaches_all_servers(self):
        c = self.new_node()
        for node in (self.b, c):
            self.collect(node, messages.DATA)
        self.a.multicast(self.a.message(messages.DATA, seq=1))
        self.assertEqual(self.b.received.get(timeout=2)["seq"], 1)
        self.assertEqual(c.received.get(timeout=2)["seq"], 1)

    def test_tcp_request_gets_an_answer(self):
        self.b.on(
            messages.ELECTION,
            lambda message, sender: sender.send(self.b.message(messages.ANSWER)),
        )
        answer = self.a.request(self.b.address, self.a.message(messages.ELECTION))
        self.assertEqual((answer["type"], answer["sender_id"]), (messages.ANSWER, self.b.id))

    def test_large_tcp_message_arrives_complete(self):
        self.collect(self.b, messages.STATE_SYNC)
        text = "ü" * 300_000
        self.assertTrue(
            self.a.send_tcp(self.b.address, self.a.message(messages.STATE_SYNC, text=text))
        )
        self.assertEqual(self.b.received.get(timeout=5)["text"], text)

    def test_crashed_server_gives_no_answer(self):
        address = self.b.address
        self.b.stop()
        self.assertIsNone(self.a.request(address, self.a.message(messages.ELECTION)))
        self.assertFalse(self.a.send_tcp(address, self.a.message(messages.COORDINATOR)))

    def test_invalid_messages_and_failing_handlers_do_not_stop_the_node(self):
        def fail(message, sender):
            raise RuntimeError("test")

        self.b.on(messages.HEARTBEAT, fail)
        self.collect(self.b, messages.HEARTBEAT)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            for data in (b"\xff", b"[]", b"{}", b'{"type": [], "sender_id": "x"}'):
                sock.sendto(data, self.b.address)
        with self.assertLogs("bidnet.node"):
            self.a.send_udp(self.b.address, self.a.message(messages.HEARTBEAT))
            self.assertIsNotNone(self.b.received.get(timeout=2))


if __name__ == "__main__":
    unittest.main()
