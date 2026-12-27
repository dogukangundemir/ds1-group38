import threading
import time
import unittest

from bidnet import messages
from bidnet.multicast import NotLeaderError, ReliableMulticast
from bidnet.node import Node


def wait_until(condition, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class MulticastTest(unittest.TestCase):
    def start_group(self, size, drop_rate=0.0):
        """Servers with a fixed group view; the first one is the leader."""
        self.nodes = [Node() for _ in range(size)]
        self.delivered = []
        self.parts = []
        members = {node.id: node.address for node in self.nodes}
        for node in self.nodes:
            node.members = dict(members)
            node.leader_id = self.nodes[0].id
            node.election_no = 1
            delivered = []
            part = ReliableMulticast(
                node, lambda seq, op, out=delivered: out.append((seq, op)), drop_rate
            )
            self.delivered.append(delivered)
            self.parts.append(part)
            self.addCleanup(node.stop)
            self.addCleanup(part.stop)
        for node, part in zip(self.nodes, self.parts):
            node.start()
            part.start()

    def assert_all_delivered(self, count, servers=None):
        logs = servers if servers is not None else self.delivered
        self.assertTrue(
            wait_until(lambda: all(len(log) == count for log in logs)),
            [len(log) for log in logs],
        )
        for log in logs:
            self.assertEqual(log, logs[0])
            self.assertEqual([seq for seq, _ in log], list(range(1, count + 1)))

    def test_concurrent_bids_have_the_same_order_everywhere(self):
        self.start_group(3)

        def bid(client):
            for number in range(20):
                self.parts[0].publish({"client_id": client, "req_id": number})

        threads = [threading.Thread(target=bid, args=(f"c{i}",)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assert_all_delivered(80)

    def test_lost_messages_are_recovered(self):
        self.start_group(3, drop_rate=0.4)
        for number in range(30):
            self.parts[0].publish({"bid": number})
        self.assert_all_delivered(30)

    def test_out_of_order_data_waits_in_the_hold_back_queue(self):
        self.start_group(2)
        leader, backup = self.nodes
        nacks = []
        leader.on(messages.NACK, lambda message, sender: nacks.append(message["missing"]))
        leader.send_udp(
            backup.address, leader.message(messages.DATA, election_no=1, seq=3, op={"n": 3})
        )
        self.assertTrue(wait_until(lambda: nacks))
        leader.send_udp(
            backup.address, leader.message(messages.DATA, election_no=1, seq=2, op={"n": 2})
        )
        self.assertTrue(wait_until(lambda: 2 in self.parts[1]._hold_back))
        self.assertEqual(nacks[0], [1, 2])
        self.assertEqual(self.delivered[1], [])
        leader.send_udp(
            backup.address, leader.message(messages.DATA, election_no=1, seq=1, op={"n": 1})
        )
        self.assertTrue(wait_until(lambda: len(self.delivered[1]) == 3))
        self.assertEqual([op["n"] for _, op in self.delivered[1]], [1, 2, 3])

    def test_heartbeat_reveals_a_lost_last_message(self):
        self.start_group(2)
        self.parts[0].stop()  # no retries, only the heartbeat can help
        with self.nodes[0].lock:
            seq = self.parts[0]._store({"bid": 1})  # stored but never sent
        self.nodes[0].send_udp(
            self.nodes[1].address,
            self.nodes[0].message(messages.HEARTBEAT, election_no=1, last_seq=seq),
        )
        self.assert_all_delivered(1)

    def test_retried_request_is_stored_once(self):
        self.start_group(3)
        op = {"client_id": "c1", "req_id": 1, "amount": 50}
        self.assertFalse(self.parts[0].has_request("c1", 1))
        self.assertEqual(self.parts[0].publish(op), 1)
        self.assertTrue(self.parts[0].has_request("c1", 1))
        self.assertEqual(self.parts[0].publish(op), 1)
        self.assert_all_delivered(1)

    def test_only_the_leader_can_publish(self):
        self.start_group(2)
        with self.assertRaises(NotLeaderError):
            self.parts[1].publish({"bid": 1})

    def test_nothing_is_committed_without_a_majority(self):
        self.start_group(3)
        self.nodes[1].stop()
        self.nodes[2].stop()
        with self.assertRaises(TimeoutError):
            self.parts[0].publish({"bid": 1}, timeout=1.0)
        self.assertEqual(self.delivered[0], [])
        with self.nodes[0].lock:  # the leader removes the crashed backups
            for node in self.nodes[1:]:
                del self.nodes[0].members[node.id]
        self.assertTrue(wait_until(lambda: len(self.delivered[0]) == 1))

    def test_one_crashed_backup_does_not_stop_the_group(self):
        self.start_group(3)
        self.nodes[2].stop()
        self.assertEqual(self.parts[0].publish({"bid": 1}), 1)
        self.assert_all_delivered(1, self.delivered[:2])

    def test_messages_of_an_old_leader_are_ignored(self):
        self.start_group(2)
        leader, backup = self.nodes
        backup.election_no = 2
        leader.send_udp(
            backup.address, leader.message(messages.DATA, election_no=1, seq=1, op={})
        )
        time.sleep(0.3)
        self.assertEqual(self.delivered[1], [])

    def test_new_leader_continues_after_a_crash(self):
        self.start_group(3)
        op = {"client_id": "c1", "req_id": 1}
        self.parts[0].publish(op)
        self.assert_all_delivered(1)
        self.nodes[0].stop()
        self.parts[0].stop()
        for node in self.nodes[1:]:
            with node.lock:
                del node.members[self.nodes[0].id]
                node.election_no = 2
                node.leader_id = self.nodes[1].id
        self.assertEqual(self.parts[1].publish(op), 1)  # client retries
        self.assertEqual(self.parts[1].publish({"client_id": "c1", "req_id": 2}), 2)
        self.assert_all_delivered(2, self.delivered[1:])

    def test_new_leader_confirms_a_retry_only_with_a_majority(self):
        self.start_group(3)
        op = {"client_id": "c1", "req_id": 1}
        self.nodes[2].stop()
        self.parts[0].publish(op)
        self.assert_all_delivered(1, self.delivered[:2])
        self.nodes[0].stop()
        with self.nodes[1].lock:
            self.nodes[1].election_no = 2
            self.nodes[1].leader_id = self.nodes[1].id
        with self.assertRaises(TimeoutError):
            self.parts[1].publish(op, timeout=1.0)

    def test_too_large_operation_does_not_block_the_next_one(self):
        self.start_group(2)
        with self.assertRaises(ValueError):
            self.parts[0].publish({"text": "x" * 10_000})
        self.assertEqual(self.parts[0].publish({"bid": 1}), 1)
        self.assert_all_delivered(1)

    def test_different_operation_with_the_same_number_is_not_confirmed(self):
        self.start_group(2)
        acks = []
        self.nodes[0].on(messages.ACK, lambda message, sender: acks.append(message))
        self.parts[1].add_entries(1, [{"bid": "old"}])
        with self.assertLogs("bidnet.multicast", "ERROR"):
            with self.assertRaises(TimeoutError):
                self.parts[0].publish({"bid": "new"}, timeout=1.0)
        self.assertEqual(acks, [])

    def test_copied_entries_must_not_leave_a_gap(self):
        self.start_group(2)
        with self.assertRaises(ValueError):
            self.parts[1].add_entries(3, [{"bid": 1}])

    def test_new_server_catches_up_with_copied_entries(self):
        self.start_group(2)
        for number in range(5):
            self.parts[0].publish({"bid": number})
        late = Node()
        self.addCleanup(late.stop)
        received = []
        part = ReliableMulticast(late, lambda seq, op: received.append((seq, op)))
        part.add_entries(1, self.parts[0].entries_after(0))
        self.assertEqual(received, self.delivered[0])
        self.assertEqual(late.last_seq, 5)


if __name__ == "__main__":
    unittest.main()
