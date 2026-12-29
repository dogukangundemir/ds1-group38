import queue
import time
import unittest
from unittest import mock

from bidnet import config, messages
from bidnet.heartbeat import HeartbeatMonitor
from bidnet.node import Node


def wait_until(condition, timeout=3.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(interval)
    return condition()


class HeartbeatMonitorTest(unittest.TestCase):
    def setUp(self):
        patches = [
            mock.patch.object(config, "DISCOVERY_PORT", 50912),
            mock.patch.object(config, "HEARTBEAT_INTERVAL", 0.06),
            mock.patch.object(config, "HEARTBEAT_TIMEOUT", 0.25),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def make_pair(self):
        leader = Node("server", node_id="leader")
        backup = Node("server", node_id="backup")
        members = {leader.id: leader.address, backup.id: backup.address}
        for node in (leader, backup):
            node.members = dict(members)
            node.leader_id = leader.id
            node.election_no = 1
            self.addCleanup(node.stop)
        return leader, backup

    def test_backup_fires_leader_timeout_with_election_no_when_leader_stops(self):
        leader, backup = self.make_pair()
        timed_out = []
        lm = HeartbeatMonitor(leader, lambda eno: None, lambda sid: None)
        bm = HeartbeatMonitor(backup, timed_out.append, lambda sid: None)
        self.addCleanup(lm.stop)
        self.addCleanup(bm.stop)

        leader.start()
        backup.start()
        lm.start()
        bm.start()

        time.sleep(0.35)
        self.assertEqual(timed_out, [])

        lm.stop()
        leader.stop()
        self.assertTrue(wait_until(lambda: bool(timed_out)))
        self.assertEqual(timed_out[0], 1)

    def test_leader_fires_backup_timeout_when_backup_stops(self):
        leader, backup = self.make_pair()
        dead = []
        lm = HeartbeatMonitor(leader, lambda eno: None, dead.append)
        bm = HeartbeatMonitor(backup, lambda eno: None, lambda sid: None)
        self.addCleanup(lm.stop)
        self.addCleanup(bm.stop)

        leader.start()
        backup.start()
        lm.start()
        bm.start()

        time.sleep(0.35)
        self.assertEqual(dead, [])

        bm.stop()
        backup.stop()
        self.assertTrue(wait_until(lambda: "backup" in dead))

    def test_slow_backup_eviction_does_not_block_heartbeats_to_live_backups(self):
        leader = Node("server", node_id="leader")
        dead_backup = Node("server", node_id="dead_backup")
        live_backup = Node("server", node_id="live_backup")
        members = {n.id: n.address for n in (leader, dead_backup, live_backup)}
        for node in (leader, dead_backup, live_backup):
            node.members = dict(members)
            node.leader_id = leader.id
            node.election_no = 1
            self.addCleanup(node.stop)

        evicted = []
        live_timeouts = []

        def slow_evict(server_id):
            evicted.append(server_id)
            time.sleep(0.5)

        lm = HeartbeatMonitor(leader, lambda eno: None, slow_evict)
        dm = HeartbeatMonitor(dead_backup, lambda eno: None, lambda sid: None)
        hm = HeartbeatMonitor(live_backup, live_timeouts.append, lambda sid: None)
        for monitor in (lm, dm, hm):
            self.addCleanup(monitor.stop)

        for node in (leader, dead_backup, live_backup):
            node.start()
        for monitor in (lm, dm, hm):
            monitor.start()

        dm.stop()
        dead_backup.stop()
        self.assertTrue(wait_until(lambda: "dead_backup" in evicted))
        # Even while slow_evict blocks longer than HEARTBEAT_TIMEOUT, live_backup stays healthy
        # and dead_backup is not evicted a second time concurrently.
        time.sleep(0.45)
        self.assertEqual(live_timeouts, [])
        self.assertEqual(evicted, ["dead_backup"])

    def test_leader_periodically_broadcasts_leader_changed(self):
        leader, _ = self.make_pair()
        listener = Node("client")
        self.addCleanup(listener.stop)
        seen = queue.Queue()
        listener.on(messages.LEADER_CHANGED, lambda msg, sender: seen.put(msg))

        lm = HeartbeatMonitor(leader, lambda eno: None, lambda sid: None)
        self.addCleanup(lm.stop)
        listener.start()
        leader.start()
        lm.start()

        first = seen.get(timeout=2.0)
        second = seen.get(timeout=2.0)
        self.assertEqual((first["sender_id"], first["election_no"]), ("leader", 1))
        self.assertEqual((second["sender_id"], second["election_no"]), ("leader", 1))


if __name__ == "__main__":
    unittest.main()
