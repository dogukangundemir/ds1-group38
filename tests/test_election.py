import queue
import threading
import time
import unittest
from unittest import mock

from bidnet import config, messages
from bidnet.discovery import Discovery
from bidnet.election import Election
from bidnet.multicast import NotLeaderError, ReliableMulticast
from bidnet.node import Node


def wait_until(condition, timeout=5.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(interval)
    return condition()


class ElectionTest(unittest.TestCase):
    def setUp(self):
        patches = [
            mock.patch.object(config, "DISCOVERY_PORT", 50910),
            mock.patch.object(config, "HEARTBEAT_INTERVAL", 0.08),
            mock.patch.object(config, "HEARTBEAT_TIMEOUT", 0.35),
            mock.patch.object(config, "TCP_TIMEOUT", 0.25),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def start_cluster(self, ids, leader_index: int | None = 0, election_no=1, **kwargs):
        nodes = [Node("server", node_id=nid) for nid in ids]
        members = {n.id: n.address for n in nodes}
        leader_id = None if leader_index is None else nodes[leader_index].id
        elections = []
        for node in nodes:
            node.members = dict(members)
            node.leader_id = leader_id
            node.election_no = election_no
            election = Election(node, **kwargs)
            elections.append(election)
            self.addCleanup(node.stop)
            self.addCleanup(election.stop)
        for node, election in zip(nodes, elections):
            node.start()
            election.start()
        return nodes, elections

    def start_multicast_cluster(self, ids, leader_index=0, drop_rate=0.0):
        nodes = [Node("server", node_id=nid) for nid in ids]
        members = {n.id: n.address for n in nodes}
        elections, multicasts, delivered = [], [], []
        for node in nodes:
            node.members = dict(members)
            node.leader_id = nodes[leader_index].id
            node.election_no = 1
            log_out = []
            mc = ReliableMulticast(
                node, lambda seq, op, out=log_out: out.append((seq, op)), drop_rate=drop_rate
            )
            el = Election(node, entries_after=mc.entries_after, add_entries=mc.add_entries)
            multicasts.append(mc)
            delivered.append(log_out)
            elections.append(el)
            self.addCleanup(node.stop)
            self.addCleanup(mc.stop)
            self.addCleanup(el.stop)
        for node, mc, el in zip(nodes, multicasts, elections):
            node.start()
            mc.start()
            el.start()
        return nodes, elections, multicasts, delivered

    def test_rejects_client_node(self):
        client = Node("client")
        self.addCleanup(client.stop)
        with self.assertRaises(ValueError):
            Election(client)

    def test_start_and_stop_are_idempotent(self):
        node = Node("server")
        self.addCleanup(node.stop)
        election = Election(node)
        node.start()
        election.start()
        election.start()
        election.stop()
        election.stop()
        election.start_election()

    def test_healthy_leader_prevents_spurious_elections(self):
        nodes, _ = self.start_cluster(["s1", "s2", "s3"], leader_index=0)
        time.sleep(config.HEARTBEAT_TIMEOUT * 2.2)
        for node in nodes:
            self.assertEqual((node.leader_id, node.election_no), ("s1", 1))

    def test_no_preemption_when_higher_id_joins_healthy_leader(self):
        nodes, _ = self.start_cluster(["aaa", "bbb"], leader_index=0)
        leader = nodes[0]
        higher = Node("server", node_id="zzz")
        self.addCleanup(higher.stop)
        higher.leader_id = leader.id
        higher.election_no = leader.election_no
        higher.members = {leader.id: leader.address, nodes[1].id: nodes[1].address, higher.id: higher.address}
        with leader.lock:
            leader.members[higher.id] = higher.address
        higher_el = Election(higher)
        self.addCleanup(higher_el.stop)
        higher.start()
        higher_el.start()

        time.sleep(config.HEARTBEAT_TIMEOUT * 2.2)
        self.assertEqual((leader.leader_id, leader.election_no), ("aaa", 1))
        self.assertEqual((higher.leader_id, higher.election_no), ("aaa", 1))

    def test_leader_detects_crashed_backup_and_calls_callback(self):
        dead = []
        nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=2, remove_member=dead.append)
        elections[0].stop()
        nodes[0].stop()
        self.assertTrue(wait_until(lambda: "s1" in dead))
        self.assertNotIn("s2", dead)

    def test_default_backup_eviction_propagates_leave(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=2)
        elections[0].stop()
        nodes[0].stop()
        self.assertTrue(wait_until(lambda: "s1" not in nodes[2].members and "s1" not in nodes[1].members))
        self.assertEqual(nodes[1].view_ver, nodes[2].view_ver)

    def test_newly_joined_backup_gets_full_timeout_window(self):
        dead = []
        nodes, _ = self.start_cluster(["s1", "s2"], leader_index=1, remove_member=dead.append)
        time.sleep(0.45)
        late = Node("server", node_id="s3")
        self.addCleanup(late.stop)
        with nodes[1].lock:
            nodes[1].members[late.id] = late.address
        time.sleep(0.12)
        self.assertNotIn("s3", dead)
        self.assertTrue(wait_until(lambda: "s3" in dead))

    def test_stale_election_heartbeat_does_not_keep_leader_alive(self):
        nodes, elections = self.start_cluster(["s1", "s2"], leader_index=1, election_no=2)
        elections[1].stop()
        nodes[1].stop()

        stale = Node("server", node_id="s2")
        self.addCleanup(stale.stop)
        stale.start()
        stop_spam = threading.Event()
        self.addCleanup(stop_spam.set)

        def spam():
            while not stop_spam.is_set():
                stale.send_udp(nodes[0].address, stale.message(messages.HEARTBEAT, election_no=1, last_seq=0))
                time.sleep(0.04)

        threading.Thread(target=spam, daemon=True).start()
        self.assertTrue(wait_until(lambda: nodes[0].is_leader and nodes[0].election_no >= 3))

    def test_highest_surviving_uuid_wins_after_leader_crash(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3", "s4"], leader_index=3)
        elections[3].stop()
        nodes[3].stop()
        survivors = nodes[:3]
        self.assertTrue(
            wait_until(
                lambda: all(n.leader_id == "s3" and n.election_no >= 2 and "s4" not in n.members for n in survivors)
                and len({n.election_no for n in survivors}) == 1
            )
        )

    def test_lower_id_leader_crash_elects_higher_backup_and_removes_old_leader(self):
        nodes, elections = self.start_cluster(["s1", "s2"], leader_index=0)
        elections[0].stop()
        nodes[0].stop()
        self.assertTrue(wait_until(lambda: nodes[1].is_leader and list(nodes[1].members) == ["s2"]))

    def test_higher_node_crashing_mid_election_still_terminates(self):
        s1, s2, s3 = (Node("server", node_id=nid) for nid in ("s1", "s2", "s3"))
        for n in (s1, s2, s3):
            self.addCleanup(n.stop)
        members = {n.id: n.address for n in (s1, s2, s3)}
        for n in (s1, s2):
            n.members, n.leader_id, n.election_no = dict(members), "s3", 1
        s3.stop()

        def answer_then_crash(message, conn):
            conn.send(s2.message(messages.ANSWER, election_no=message["election_no"]))
            threading.Thread(target=s2.stop, daemon=True).start()

        s2.on(messages.ELECTION, answer_then_crash)
        e1 = Election(s1)
        self.addCleanup(e1.stop)
        s1.start()
        s2.start()
        e1.start()
        e1.start_election()
        self.assertTrue(wait_until(lambda: s1.is_leader and s1.election_no >= 3 and list(s1.members) == ["s1"]))

    def test_simultaneous_crash_of_top_two_servers(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=2)
        for idx in (1, 2):
            elections[idx].stop()
            nodes[idx].stop()
        self.assertTrue(wait_until(lambda: nodes[0].is_leader and list(nodes[0].members) == ["s1"]))

    def test_cold_start_and_concurrent_election_storm(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3", "s4"], leader_index=None, election_no=0)
        barrier = threading.Barrier(4)

        def trigger(el):
            barrier.wait()
            el.start_election()

        threads = [threading.Thread(target=trigger, args=(el,), daemon=True) for el in elections]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertTrue(
            wait_until(
                lambda: all(n.leader_id == "s4" and n.election_no >= 1 for n in nodes)
                and len({n.election_no for n in nodes}) == 1
            )
        )

    def test_cascading_leader_crashes(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3", "s4"], leader_index=3)
        prev = 1
        for dead_idx, expected in ((3, "s3"), (2, "s2"), (1, "s1")):
            elections[dead_idx].stop()
            nodes[dead_idx].stop()
            survivors = nodes[:dead_idx]
            self.assertTrue(
                wait_until(
                    lambda s=survivors, exp=expected, p=prev: all(n.leader_id == exp and n.election_no > p for n in s)
                    and len({n.election_no for n in s}) == 1
                )
            )
            prev = survivors[0].election_no

    def test_client_receives_leader_changed_on_election_and_periodically(self):
        client = Node("client")
        self.addCleanup(client.stop)
        announced = queue.Queue()
        client.on(messages.LEADER_CHANGED, lambda msg, sender: announced.put(msg))
        client.start()

        nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=2)
        elections[2].stop()
        nodes[2].stop()
        self.assertTrue(wait_until(lambda: nodes[1].is_leader and nodes[1].election_no >= 2))

        matched = []
        deadline = time.monotonic() + 3.0
        while len(matched) < 2 and time.monotonic() < deadline:
            try:
                msg = announced.get(timeout=0.3)
            except queue.Empty:
                continue
            if msg["sender_id"] == "s2" and msg["election_no"] == nodes[1].election_no:
                matched.append(msg)
        self.assertGreaterEqual(len(matched), 2)

    def test_dual_leader_startup_conflict_resolves_to_highest_id(self):
        s1, s2 = Node("server", node_id="s1"), Node("server", node_id="s2")
        for n in (s1, s2):
            self.addCleanup(n.stop)
            n.leader_id, n.election_no = n.id, 1
        e1, e2 = Election(s1), Election(s2)
        self.addCleanup(e1.stop)
        self.addCleanup(e2.stop)
        s1.start()
        s2.start()
        e1.start()
        e2.start()
        self.assertTrue(
            wait_until(
                lambda: s1.leader_id == "s2"
                and s2.leader_id == "s2"
                and s1.election_no == s2.election_no >= 2
                and set(s1.members) == {"s1", "s2"}
                and set(s2.members) == {"s1", "s2"}
            )
        )

    def test_dual_leader_converges_with_one_way_broadcast_loss(self):
        s1, s2 = Node("server", node_id="s1"), Node("server", node_id="s2")
        for n in (s1, s2):
            self.addCleanup(n.stop)
            n.leader_id, n.election_no = n.id, 1
        e1, e2 = Election(s1), Election(s2)
        self.addCleanup(e1.stop)
        self.addCleanup(e2.stop)
        s2._handlers[messages.LEADER_CHANGED] = []
        s1.start()
        s2.start()
        e1.start()
        e2.start()
        self.assertTrue(
            wait_until(
                lambda: s1.leader_id == "s2"
                and s2.leader_id == "s2"
                and s1.election_no == s2.election_no >= 2
                and set(s1.members) == {"s1", "s2"}
                and set(s2.members) == {"s1", "s2"}
            )
        )

    def test_zombie_old_leader_steps_down_on_higher_leader_changed(self):
        zombie = Node("server", node_id="s9")
        newer = Node("server", node_id="s2")
        for n in (zombie, newer):
            self.addCleanup(n.stop)
        zombie.leader_id, zombie.election_no = "s9", 1
        newer.leader_id, newer.election_no = "s2", 2
        ez, en = Election(zombie), Election(newer)
        self.addCleanup(ez.stop)
        self.addCleanup(en.stop)
        zombie.start()
        newer.start()
        ez.start()
        en.start()
        self.assertTrue(wait_until(lambda: not zombie.is_leader and zombie.leader_id == "s2" and zombie.election_no == 2))

    def test_stale_election_is_redirected_without_bumping_leader_round(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections = self.start_cluster(["s1", "s2"], leader_index=1, election_no=3)
            with nodes[0].lock:
                nodes[0].election_no = 1
                nodes[0].leader_id = "s0"
            elections[0].start_election()
            self.assertTrue(wait_until(lambda: nodes[0].leader_id == "s2" and nodes[0].election_no == 3))
            self.assertEqual(nodes[1].election_no, 3)

    def test_joining_node_without_leader_ignores_premature_leader_changed(self):
        joining, leader = Node("server", node_id="s1"), Node("server", node_id="s2")
        for n in (joining, leader):
            self.addCleanup(n.stop)
        leader.leader_id, leader.election_no = "s2", 1
        ej, el = Election(joining), Election(leader)
        self.addCleanup(ej.stop)
        self.addCleanup(el.stop)
        joining.start()
        leader.start()
        ej.start()
        el.start()
        time.sleep(0.35)
        self.assertIsNone(joining.leader_id)
        self.assertEqual(joining.election_no, 0)

    def test_leader_changed_resolves_election_if_coordinator_tcp_is_lost(self):
        s1, s2, s3 = (Node("server", node_id=nid) for nid in ("s1", "s2", "s3"))
        for n in (s1, s2, s3):
            self.addCleanup(n.stop)
        members = {n.id: n.address for n in (s1, s2, s3)}
        for n in (s1, s2):
            n.members, n.leader_id, n.election_no = dict(members), "s3", 1
        s3.stop()
        e1, e2 = Election(s1), Election(s2)
        self.addCleanup(e1.stop)
        self.addCleanup(e2.stop)
        s1._handlers[messages.COORDINATOR] = []
        s1.start()
        s2.start()
        e1.start()
        e2.start()
        e1.start_election()
        self.assertTrue(wait_until(lambda: s1.leader_id == "s2" and s2.leader_id == "s2" and s1.election_no == 2))

    def test_winner_syncs_missing_uncommitted_ops_before_takeover(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections, multicasts, delivered = self.start_multicast_cluster(["s1", "s2", "s3"], leader_index=2)
            for i in (1, 2):
                self.assertEqual(multicasts[2].publish({"client_id": "c", "req_id": i, "v": i * 10}), i)
            self.assertTrue(wait_until(lambda: all(n.last_seq == 2 for n in nodes)))

            multicasts[0].add_entries(3, [{"client_id": "c", "req_id": 3, "v": 30}])
            elections[2].stop()
            multicasts[2].stop()
            nodes[2].stop()

            elections[1].start_election()
            self.assertTrue(wait_until(lambda: nodes[1].is_leader and nodes[0].leader_id == "s2" and nodes[1].last_seq == 3))
            self.assertEqual(multicasts[1].publish({"client_id": "c", "req_id": 4, "v": 40}), 4)
            self.assertTrue(wait_until(lambda: len(delivered[0]) == 4 and len(delivered[1]) == 4))
            self.assertEqual(delivered[0], delivered[1])
            self.assertEqual([op["v"] for _, op in delivered[1]], [10, 20, 30, 40])

    def test_end_to_end_multicast_failover_with_packet_loss(self):
        nodes, elections, multicasts, delivered = self.start_multicast_cluster(["s1", "s2", "s3"], leader_index=2, drop_rate=0.2)
        for i in range(1, 11):
            multicasts[2].publish({"client_id": "demo", "req_id": i, "v": i})
        self.assertTrue(wait_until(lambda: all(len(d) == 10 for d in delivered)))

        elections[2].stop()
        multicasts[2].stop()
        nodes[2].stop()
        self.assertTrue(wait_until(lambda: nodes[1].is_leader and nodes[0].leader_id == "s2" and "s3" not in nodes[1].members))

        for i in range(11, 21):
            multicasts[1].publish({"client_id": "demo", "req_id": i, "v": i})
        self.assertTrue(wait_until(lambda: len(delivered[0]) == 20 and len(delivered[1]) == 20))
        self.assertEqual(delivered[0], delivered[1])

    def test_discovery_and_election_coexist_without_state_sync_collision(self):
        n1, n2 = Node("server", node_id="s1"), Node("server", node_id="s2")
        for n in (n1, n2):
            self.addCleanup(n.stop)
        mc1 = ReliableMulticast(n1, lambda seq, op: None)
        mc2 = ReliableMulticast(n2, lambda seq, op: None)
        d1 = Discovery(n1, get_state=lambda: mc1.entries_after(0), set_state=lambda ops: mc1.add_entries(1, ops))
        d2 = Discovery(n2, get_state=lambda: mc2.entries_after(0), set_state=lambda ops: mc2.add_entries(1, ops))
        e1 = Election(n1, entries_after=mc1.entries_after, add_entries=mc1.add_entries)
        e2 = Election(n2, entries_after=mc2.entries_after, add_entries=mc2.add_entries)
        for item in (mc1, mc2, e1, e2):
            self.addCleanup(item.stop)

        n1.start()
        mc1.start()
        self.assertTrue(d1.start_server())
        e1.start()
        for i in range(1, 4):
            mc1.publish({"client_id": "c", "req_id": i, "v": i})

        n2.start()
        mc2.start()
        self.assertTrue(d2.start_server())
        with n1.lock:
            n1.members[n2.id] = n2.address
        e2.start()
        self.assertEqual((n2.leader_id, n2.last_seq), ("s1", 3))

        e1.stop()
        mc1.stop()
        n1.stop()
        self.assertTrue(wait_until(lambda: n2.is_leader and n2.last_seq == 3 and list(n2.members) == ["s2"]))
        self.assertEqual(mc2.publish({"client_id": "c", "req_id": 4, "v": 4}), 4)

    def test_malformed_messages_are_ignored_safely(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, _ = self.start_cluster(["s1", "s2"], leader_index=1, election_no=2)
            bad = Node("server", node_id="s9")
            self.addCleanup(bad.stop)
            bad.start()
            for msg in (
                bad.message(messages.HEARTBEAT, election_no=True),
                bad.message(messages.LEADER_CHANGED, election_no=0),
                bad.message(messages.ELECTION, election_no=9),
                bad.message(messages.COORDINATOR, election_no=9),
            ):
                bad.send_udp(nodes[0].address, msg)
            for msg in (
                bad.message(messages.ELECTION, election_no=True),
                bad.message(messages.COORDINATOR, election_no=0),
                bad.message(messages.LOG_SYNC, after_seq=-1),
                bad.message(messages.LEAVE, members="bad", view_ver=9),
            ):
                bad.send_tcp(nodes[0].address, msg)
            time.sleep(0.15)
            self.assertEqual((nodes[0].leader_id, nodes[0].election_no), ("s2", 2))

    def test_silent_tcp_blackhole_peers_do_not_livelock(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            s0a = Node("server", node_id="s0a")
            s0b = Node("server", node_id="s0b")
            s1 = Node("server", node_id="s1")
            s2 = Node("server", node_id="s2")
            for n in (s0a, s0b, s1, s2):
                self.addCleanup(n.stop)
            members = {n.id: n.address for n in (s0a, s0b, s1, s2)}
            for n in (s1, s2):
                n.members, n.leader_id, n.election_no = dict(members), "s0a", 1

            # s0a and s0b accept TCP connections but never reply (simulating silent LAN drop).
            s0a.start()
            s0b.start()
            e1, e2 = Election(s1), Election(s2)
            self.addCleanup(e1.stop)
            self.addCleanup(e2.stop)
            s1.start()
            s2.start()
            e1.start()
            e2.start()

            e1.start_election()
            self.assertTrue(
                wait_until(
                    lambda: s1.leader_id == "s2"
                    and s2.leader_id == "s2"
                    and s1.election_no == 2
                    and s2.election_no == 2
                    and set(s1.members) == {"s1", "s2"}
                    and set(s2.members) == {"s1", "s2"},
                    timeout=3.0,
                )
            )

    def test_log_sync_prefers_longer_log_over_higher_empty_election_no(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections, multicasts, delivered = self.start_multicast_cluster(["s0", "s1", "s2", "s3"], leader_index=3)
            self.assertEqual(multicasts[3].publish({"client_id": "c", "req_id": 1, "v": 10}), 1)
            self.assertTrue(wait_until(lambda: all(n.last_seq == 1 for n in nodes)))

            # s0 heard round 2 with no new ops; s1 stayed at round 1 but holds tail op #2.
            with nodes[0].lock:
                nodes[0].election_no = 2
            multicasts[1].add_entries(2, [{"client_id": "c", "req_id": 2, "v": 20}])

            elections[3].stop()
            multicasts[3].stop()
            nodes[3].stop()

            elections[2].start_election()
            self.assertTrue(wait_until(lambda: nodes[2].is_leader and nodes[2].last_seq == 2))
            self.assertEqual([op["v"] for op in multicasts[2].entries_after(0)], [10, 20])
            self.assertEqual(multicasts[2].publish({"client_id": "c", "req_id": 3, "v": 30}), 3)
            self.assertTrue(wait_until(lambda: len(delivered[1]) == 3 and len(delivered[2]) == 3))
            self.assertEqual(delivered[1], delivered[2])

    def test_view_ver_never_regresses_on_failover(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=2)
            with nodes[0].lock:
                nodes[0].view_ver = 5
            with nodes[1].lock:
                nodes[1].view_ver = 1

            elections[2].stop()
            nodes[2].stop()
            elections[1].start_election()

            self.assertTrue(
                wait_until(
                    lambda: nodes[1].is_leader
                    and nodes[0].leader_id == "s2"
                    and nodes[1].view_ver >= 6
                    and nodes[0].view_ver == nodes[1].view_ver
                    and set(nodes[0].members) == {"s1", "s2"}
                )
            )

    def test_takeover_removes_dead_peers_atomically_without_calling_remove_member(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            removed = []
            nodes, elections = self.start_cluster(
                ["s1", "s2", "s3"], leader_index=2, remove_member=removed.append
            )
            elections[2].stop()
            nodes[2].stop()
            elections[1].start_election()

            self.assertTrue(
                wait_until(
                    lambda: nodes[1].is_leader
                    and nodes[0].leader_id == "s2"
                    and set(nodes[1].members) == {"s1", "s2"}
                    and set(nodes[0].members) == {"s1", "s2"}
                )
            )
            self.assertEqual(removed, [])

    def test_exception_during_election_does_not_wedge_future_timeouts(self):
        nodes, elections = self.start_cluster(["s1", "s2"], leader_index=1)
        original = elections[0]._run_election
        failed_once = []

        def fail_first_round(round_no):
            if not failed_once:
                failed_once.append(round_no)
                raise RuntimeError("boom")
            original(round_no)

        elections[0]._run_election = fail_first_round
        with self.assertLogs("bidnet.election", "ERROR"):
            elections[1].stop()
            nodes[1].stop()
            self.assertTrue(wait_until(lambda: nodes[0].is_leader and nodes[0].election_no >= 2))
        self.assertEqual(len(failed_once), 1)

    def test_stale_leader_timeout_for_old_term_is_ignored(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections = self.start_cluster(["s1", "s2"], leader_index=1, election_no=2)
            elections[0]._on_leader_timeout(1)
            time.sleep(0.2)
            self.assertEqual((nodes[0].leader_id, nodes[0].election_no), ("s2", 2))
            self.assertEqual(nodes[1].election_no, 2)

    def test_handlers_inactive_before_start_and_after_stop(self):
        node = Node("server", node_id="s2")
        peer = Node("server", node_id="s1")
        for n in (node, peer):
            self.addCleanup(n.stop)
        node.leader_id, node.election_no = "s2", 1
        election = Election(node)
        self.addCleanup(election.stop)
        node.start()
        peer.start()

        # Before election.start(): handlers must not mutate state or reply.
        peer.send_tcp(node.address, peer.message(messages.COORDINATOR, election_no=5, ip=peer.ip, port=peer.port))
        time.sleep(0.1)
        self.assertEqual((node.leader_id, node.election_no), ("s2", 1))
        self.assertIsNone(peer.request(node.address, peer.message(messages.ELECTION, election_no=2), timeout=0.15))

        # After election.stop(): handlers must again stop mutating or replying.
        election.start()
        election.stop()
        peer.send_tcp(node.address, peer.message(messages.COORDINATOR, election_no=6, ip=peer.ip, port=peer.port))
        time.sleep(0.1)
        self.assertEqual((node.leader_id, node.election_no), ("s2", 1))
        self.assertIsNone(
            peer.request(
                node.address,
                peer.message(messages.LOG_SYNC, election_no=2, after_seq=0),
                timeout=0.15,
            )
        )

    def test_single_initiator_cold_start_delivers_coordinator_to_passive_peers(self):
        nodes, elections = self.start_cluster(["s1", "s2", "s3"], leader_index=None, election_no=0)
        # Highest server starts alone, so s1 and s2 stay completely passive until COORDINATOR.
        elections[2].start_election()
        self.assertTrue(
            wait_until(
                lambda: all(n.leader_id == "s3" and n.election_no == 1 for n in nodes)
            )
        )

    def test_evicted_backup_times_out_despite_periodic_leader_changed(self):
        nodes, _ = self.start_cluster(["s1", "s2"], leader_index=1, election_no=1)
        # Leader evicts s1 from its view while continuing periodic LEADER_CHANGED broadcasts.
        with nodes[1].lock:
            nodes[1].members.pop("s1", None)

        self.assertTrue(
            wait_until(
                lambda: nodes[0].leader_id == "s2"
                and nodes[1].leader_id == "s2"
                and nodes[0].election_no >= 2
                and nodes[1].election_no == nodes[0].election_no
                and set(nodes[1].members) == {"s1", "s2"},
                timeout=3.0,
            )
        )

    def test_superseded_candidate_does_not_apply_stale_log_sync_ops(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            s1 = Node("server", node_id="s1")
            s2 = Node("server", node_id="s2")
            for n in (s1, s2):
                self.addCleanup(n.stop)
            members = {s1.id: s1.address, s2.id: s2.address}
            s1.members, s1.leader_id, s1.election_no = dict(members), "s1", 1
            s2.members, s2.leader_id, s2.election_no = dict(members), "s1", 1

            applied = []
            e1 = Election(
                s1,
                entries_after=lambda seq: [{"client_id": "c", "req_id": 1}],
                add_entries=lambda first_seq, ops: applied.append((first_seq, ops)),
            )
            e2 = Election(
                s2,
                entries_after=lambda seq: [{"client_id": "c", "req_id": 1}],
                add_entries=lambda first_seq, ops: applied.append((first_seq, ops)),
            )
            self.addCleanup(e1.stop)
            self.addCleanup(e2.stop)
            s1.start()
            s2.start()
            e1.start()
            e2.start()

            orig_sync = e2._sync_missing_ops

            def supersede_during_sync(round_no, dead_peers):
                result = orig_sync(round_no, dead_peers)
                # Another leader finishes a higher round before e2 can take leadership.
                with s2.lock:
                    s2.leader_id = "s3"
                    s2.election_no = 5
                return result

            e2._sync_missing_ops = supersede_during_sync
            e2._run_election(2)
            self.assertEqual(applied, [])
            self.assertEqual((s2.leader_id, s2.election_no), ("s3", 5))

    def test_stale_election_redirect_does_not_diverge_membership_view(self):
        nodes, elections = self.start_cluster(["s0", "s1", "s2"], leader_index=2, election_no=2)
        # s0 and s2 are at round 2 without s1; s1 is still behind at round 1.
        for node in (nodes[0], nodes[2]):
            with node.lock:
                node.members.pop("s1", None)
                node.view_ver = 2
        with nodes[1].lock:
            nodes[1].election_no = 1
            nodes[1].view_ver = 1

        # s1 sends ELECTION(2) to s2 and gets redirected without mutating s2.members;
        # s1 then times out on round 2 and triggers round 3 so every server converges cleanly.
        elections[1].start_election()
        self.assertTrue(
            wait_until(
                lambda: all(
                    n.leader_id == "s2"
                    and n.election_no >= 3
                    and n.view_ver >= 3
                    and set(n.members) == {"s0", "s1", "s2"}
                    for n in nodes
                ),
                timeout=3.0,
            )
        )
        self.assertEqual({n.view_ver for n in nodes}, {nodes[2].view_ver})

    def test_live_old_leader_publishing_during_election_never_diverges(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            # Live old leader publishing from 4 concurrent threads while a backup starts
            # an election (both lower-ID old leader handoff and higher-ID leader re-election).
            scenarios = [(0, 4), (2, 2)]
            for leader_index, runs in scenarios:
                for run in range(runs):
                    nodes, elections, multicasts, delivered = self.start_multicast_cluster(
                        ["s0", "s1", "s2"], leader_index=leader_index
                    )
                    stop_publishing = threading.Event()
                    started = threading.Event()

                    def publisher(
                        worker_id,
                        mc=multicasts[leader_index],
                        stop=stop_publishing,
                        ready=started,
                        tag=f"{leader_index}-{run}",
                    ):
                        req = 0
                        while not stop.is_set():
                            req += 1
                            op = {"client_id": f"w{tag}-{worker_id}", "req_id": req, "v": req}
                            try:
                                mc.publish(op, timeout=0.5)
                                ready.set()
                            except (NotLeaderError, TimeoutError):
                                if stop.is_set():
                                    return
                                time.sleep(0.005)

                    workers = [
                        threading.Thread(target=publisher, args=(i,), daemon=True)
                        for i in range(4)
                    ]
                    for worker in workers:
                        worker.start()

                    self.assertTrue(started.wait(timeout=2.0))
                    elections[1].start_election()

                    self.assertTrue(
                        wait_until(
                            lambda ns=nodes: all(
                                n.leader_id == "s2" and n.election_no >= 2 for n in ns
                            ),
                            timeout=3.0,
                        )
                    )
                    stop_publishing.set()
                    for worker in workers:
                        worker.join(timeout=1.5)

                    # Publish more ops on the new leader and verify identical logs and deliveries.
                    for i in range(1, 6):
                        multicasts[2].publish(
                            {
                                "client_id": f"after-{leader_index}-{run}",
                                "req_id": i,
                                "v": 1000 + i,
                            },
                            timeout=2.0,
                        )
                    target_seq = nodes[2].last_seq
                    self.assertTrue(
                        wait_until(
                            lambda ns=nodes, ds=delivered, seq=target_seq: all(
                                n.last_seq == seq for n in ns
                            )
                            and all(len(d) == seq for d in ds),
                            timeout=3.0,
                        )
                    )
                    logs = [mc.entries_after(0) for mc in multicasts]
                    self.assertEqual(logs[0], logs[2])
                    self.assertEqual(logs[1], logs[2])
                    self.assertEqual(delivered[0], delivered[2])
                    self.assertEqual(delivered[1], delivered[2])

                    for election in elections:
                        election.stop()
                    for mc in multicasts:
                        mc.stop()
                    for node in nodes:
                        node.stop()

    def test_fenced_peers_recover_if_candidate_crashes_after_log_sync(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections = self.start_cluster(["s0", "s1", "s2"], leader_index=0, election_no=1)
            # s2 sends LOG_SYNC(2), fencing s0 and s1, then crashes before sending COORDINATOR(2).
            orig_take = elections[2]._take_leadership

            def crash_before_coordinator(*args, **kwargs):
                elections[2].stop()
                nodes[2].stop()

            elections[2]._take_leadership = crash_before_coordinator
            self.addCleanup(setattr, elections[2], "_take_leadership", orig_take)

            elections[2].start_election()
            self.assertTrue(
                wait_until(
                    lambda: nodes[0].leader_id == "s1"
                    and nodes[1].leader_id == "s1"
                    and nodes[0].election_no >= 3
                    and nodes[1].election_no == nodes[0].election_no
                    and set(nodes[1].members) == {"s0", "s1"},
                    timeout=3.0,
                )
            )

    def test_stale_log_sync_does_not_fence_higher_term_leader(self):
        with mock.patch.object(config, "HEARTBEAT_TIMEOUT", 20.0):
            nodes, elections = self.start_cluster(["s0", "s1", "s2"], leader_index=0, election_no=5)
            # s2 fell behind at round 1 and triggers round 2 against the healthy round-5 cluster.
            with nodes[2].lock:
                nodes[2].election_no = 1
                nodes[2].leader_id = "s0"

            elections[2].start_election()
            self.assertTrue(
                wait_until(
                    lambda: all(n.leader_id == "s0" and n.election_no == 5 for n in nodes),
                    timeout=3.0,
                )
            )


if __name__ == "__main__":
    unittest.main()
