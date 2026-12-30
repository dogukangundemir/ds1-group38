"""TCP Bully leader election with election numbers and pre-takeover log sync."""

import logging
import threading
import time

from bidnet import config, messages
from bidnet.heartbeat import HeartbeatMonitor
from bidnet.network import Connection

log = logging.getLogger(__name__)


def _positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _non_negative_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _read_address(message):
    ip = message.get("ip")
    port = message.get("port")
    if isinstance(ip, str) and _positive_int(port):
        return (ip, port)
    return None


def _call_peers(peers, action):
    """Run one TCP action per peer concurrently so silent LAN drops do not stack."""
    if not peers:
        return []
    results = [(peer, None) for peer in peers]

    def run(index, peer):
        try:
            results[index] = (peer, action(peer))
        except Exception:
            log.exception("peer call failed for %s", peer[0])

    if len(peers) == 1:
        run(0, peers[0])
        return results

    threads = [
        threading.Thread(target=run, args=(i, peer), daemon=True)
        for i, peer in enumerate(peers)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results


class Election:
    def __init__(
        self,
        node,
        remove_member=None,
        entries_after=None,
        add_entries=None,
        on_leader_change=None,
    ):
        if node.role != "server":
            raise ValueError("election only runs on server nodes")

        self.node = node
        self._remove_member_fn = remove_member
        self._entries_after = entries_after
        self._add_entries = add_entries
        self._on_leader_change = on_leader_change

        self._cond = threading.Condition(node.lock)
        self._stopped = threading.Event()
        self._active = False
        self._thread = None

        # node.election_no is the decided term; _active_round is running now;
        # _pending_round is a higher round queued next; _awaiting_round is a
        # higher round we fenced ourselves for during LOG_SYNC while awaiting COORDINATOR.
        self._pending_round = 0
        self._active_round = 0
        self._awaiting_round = 0
        self._await_deadline = 0.0

        self._heartbeats = HeartbeatMonitor(
            node,
            on_leader_timeout=self._on_leader_timeout,
            on_backup_timeout=self._evict_backup,
        )

        node.on(messages.ELECTION, self._on_election)
        node.on(messages.LOG_SYNC, self._on_log_sync)
        node.on(messages.COORDINATOR, self._on_coordinator)
        node.on(messages.LEADER_CHANGED, self._on_leader_changed)
        node.on(messages.LEAVE, self._on_leave)

    # Lifecycle

    def start(self):
        with self._cond:
            if self._thread is not None or self._stopped.is_set():
                return
            self._active = True
            self._thread = threading.Thread(target=self._election_loop, daemon=True)
            self._heartbeats.start()
            self._thread.start()

    def stop(self):
        with self._cond:
            if self._stopped.is_set():
                return
            self._active = False
            self._stopped.set()
            self._cond.notify_all()
            thread = self._thread
        self._heartbeats.stop()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=config.TCP_TIMEOUT + 0.5)

    def start_election(self):
        with self._cond:
            if not self._active:
                return
            next_round = (
                max(
                    self.node.election_no,
                    self._active_round,
                    self._pending_round,
                    self._awaiting_round,
                )
                + 1
            )
            self._request_round(next_round)

    def _on_leader_timeout(self, timed_out_election_no):
        with self._cond:
            if (
                not self._active
                or timed_out_election_no != self.node.election_no
                or self._active_round > 0
                or self._pending_round > self.node.election_no
                or self._awaiting_round > self.node.election_no
            ):
                return
            self._request_round(self.node.election_no + 1)

    def _request_round(self, round_no):
        if (
            round_no > self.node.election_no
            and round_no > self._active_round
            and round_no > self._pending_round
            and round_no > self._awaiting_round
        ):
            self._pending_round = round_no
            self._cond.notify_all()

    def _superseded(self, round_no):
        return (
            not self._active
            or self._stopped.is_set()
            or self.node.election_no >= round_no
            or self._pending_round > round_no
            or self._awaiting_round >= round_no
        )

    # Bully protocol

    def _election_loop(self):
        while True:
            with self._cond:
                while not self._stopped.is_set() and self._pending_round <= self.node.election_no:
                    if self._awaiting_round <= self.node.election_no:
                        self._awaiting_round = 0
                        self._cond.wait()
                        continue
                    remaining = self._await_deadline - time.monotonic()
                    if remaining <= 0:
                        next_round = self._awaiting_round + 1
                        self._awaiting_round = 0
                        self._request_round(next_round)
                        break
                    self._cond.wait(remaining)

                if self._stopped.is_set():
                    return
                round_no = self._pending_round
                self._pending_round = 0
                if self._awaiting_round < round_no:
                    self._awaiting_round = 0
                self._active_round = round_no
            try:
                self._run_election(round_no)
            except Exception:
                log.exception("election round %s failed", round_no)
                with self._cond:
                    if (
                        self._active
                        and self.node.leader_id is None
                        and self._awaiting_round <= self.node.election_no
                        and self._pending_round <= self.node.election_no
                    ):
                        self._awaiting_round = round_no
                        self._await_deadline = time.monotonic() + config.TCP_TIMEOUT
            finally:
                with self._cond:
                    self._active_round = 0
                    self._cond.notify_all()

    def _run_election(self, round_no):
        outcome, dead_peers = self._challenge_higher_servers(round_no)
        if outcome == "redirected":
            return
        if outcome == "yielded":
            self._wait_for_winner(round_no)
            return

        outcome, unreachable, max_view_ver, base_seq, missing_ops = self._sync_missing_ops(
            round_no, dead_peers
        )
        if outcome != "ready":
            return

        dead_peers |= unreachable
        self._take_leadership(round_no, dead_peers, max_view_ver, base_seq, missing_ops)

    def _challenge_higher_servers(self, round_no):
        with self._cond:
            higher_servers = [
                (server_id, address)
                for server_id, address in self.node.members.items()
                if server_id > self.node.id
            ]

        request = self.node.message(
            messages.ELECTION,
            election_no=round_no,
            ip=self.node.ip,
            port=self.node.port,
        )
        replies = _call_peers(
            higher_servers,
            lambda peer: self.node.request(peer[1], request, config.TCP_TIMEOUT),
        )

        higher_alive = False
        dead_peers = set()
        redirect = None

        for (server_id, _), reply in replies:
            if reply is None:
                dead_peers.add(server_id)
                continue
            if reply.get("type") != messages.ANSWER:
                continue
            reply_no = reply.get("election_no")
            if not _positive_int(reply_no) or reply_no < round_no:
                continue
            if isinstance(reply.get("leader_id"), str) and reply["leader_id"]:
                if redirect is None or reply_no > redirect["election_no"]:
                    redirect = reply
                continue
            higher_alive = True

        if redirect is not None:
            self._handle_leader_announcement(
                redirect["leader_id"], redirect["election_no"], _read_address(redirect)
            )
            return "redirected", dead_peers

        return ("yielded" if higher_alive else "won"), dead_peers

    def _wait_for_winner(self, round_no):
        # Allow 1 TCP_TIMEOUT for the winner's challenge + 1 for LOG_SYNC + margin.
        deadline = time.monotonic() + 3 * config.TCP_TIMEOUT
        with self._cond:
            while not self._superseded(round_no):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._request_round(round_no + 1)
                    return
                self._cond.wait(remaining)

    def _sync_missing_ops(self, round_no, dead_peers):
        with self._cond:
            if self._superseded(round_no):
                return "abort", set(), -1, 0, []
            # Fence ourselves before reading last_seq so old-term DATA cannot slip in.
            self.node.leader_id = None
            base_seq = self.node.last_seq
            peers = [
                (server_id, address)
                for server_id, address in self.node.members.items()
                if server_id != self.node.id and server_id not in dead_peers
            ]

        request = self.node.message(
            messages.LOG_SYNC,
            election_no=round_no,
            after_seq=base_seq,
        )
        replies = _call_peers(
            peers,
            lambda peer: self.node.request(peer[1], request, config.TCP_TIMEOUT),
        )

        best_ops = []
        best_rank = (0, -1)
        max_view_ver = -1
        higher_no = 0
        redirect = None
        unreachable = set()

        for (server_id, _), reply in replies:
            if reply is None:
                unreachable.add(server_id)
                continue
            if reply.get("type") != messages.LOG_SYNC:
                continue
            peer_no = reply.get("election_no", 0)
            if not _non_negative_int(peer_no):
                continue
            view_ver = reply.get("view_ver")
            if _non_negative_int(view_ver):
                max_view_ver = max(max_view_ver, view_ver)
            if peer_no >= round_no:
                if peer_no > higher_no:
                    higher_no = peer_no
                    redirect = None
                if (
                    peer_no == higher_no
                    and isinstance(reply.get("leader_id"), str)
                    and reply["leader_id"]
                ):
                    redirect = reply
                continue
            ops = reply.get("ops")
            if isinstance(ops, list) and (len(ops), peer_no) > best_rank:
                best_rank = (len(ops), peer_no)
                best_ops = ops

        if higher_no >= round_no:
            known_dead = dead_peers | unreachable
            if (
                redirect is not None
                and redirect["leader_id"] not in known_dead
                and redirect["leader_id"] != self.node.id
            ):
                self._handle_leader_announcement(
                    redirect["leader_id"],
                    redirect["election_no"],
                    _read_address(redirect),
                )
            else:
                with self._cond:
                    self._request_round(higher_no + 1)
            return "abort", unreachable, max_view_ver, base_seq, []

        return "ready", unreachable, max_view_ver, base_seq, best_ops

    def _take_leadership(self, round_no, dead_peers, max_view_ver, base_seq, missing_ops):
        with self._cond:
            if self._superseded(round_no):
                return
            # Apply missing ops before claiming leadership so seq numbers never collide.
            if missing_ops and self._add_entries is not None:
                self._add_entries(base_seq + 1, missing_ops)
            for server_id in dead_peers:
                if server_id != self.node.id:
                    self.node.members.pop(server_id, None)
            self.node.members[self.node.id] = self.node.address
            self.node.view_ver = max(self.node.view_ver, max_view_ver) + 1
            self.node.election_no = round_no
            self.node.leader_id = self.node.id
            members = dict(self.node.members)
            view_ver = self.node.view_ver
            last_seq = self.node.last_seq
            self._cond.notify_all()

        coordinator = self.node.message(
            messages.COORDINATOR,
            election_no=round_no,
            ip=self.node.ip,
            port=self.node.port,
            members=members,
            view_ver=view_ver,
        )
        heartbeat = self.node.message(
            messages.HEARTBEAT,
            election_no=round_no,
            last_seq=last_seq,
        )
        survivors = [
            (server_id, address)
            for server_id, address in members.items()
            if server_id != self.node.id
        ]
        _call_peers(survivors, lambda peer: self.node.send_tcp(peer[1], coordinator))
        with self._cond:
            if not self._active or self.node.election_no != round_no or not self.node.is_leader:
                return
        for _, address in survivors:
            self.node.send_udp(address, heartbeat)

        self._heartbeats.broadcast_leader(round_no)
        self._notify_leader_change(self.node.id, round_no)

    # Message handlers

    def _on_election(self, message, connection):
        if not isinstance(connection, Connection):
            return
        election_no = message.get("election_no")
        if not _positive_int(election_no):
            return

        sender_id = message["sender_id"]
        sender_address = _read_address(message)
        reply = None

        with self._cond:
            if not self._active:
                return
            if election_no <= self.node.election_no and self.node.leader_id is not None:
                leader_address = self.node.members.get(self.node.leader_id)
                extra = {"ip": leader_address[0], "port": leader_address[1]} if leader_address else {}
                reply = self.node.message(
                    messages.ANSWER,
                    election_no=self.node.election_no,
                    leader_id=self.node.leader_id,
                    **extra,
                )
            elif election_no > self.node.election_no and sender_id < self.node.id:
                if sender_address is not None:
                    self.node.members.setdefault(sender_id, sender_address)
                reply = self.node.message(messages.ANSWER, election_no=election_no)
                self._request_round(election_no)

        if reply is not None:
            connection.send(reply)

    def _on_log_sync(self, message, connection):
        if not isinstance(connection, Connection):
            return
        election_no = message.get("election_no")
        after_seq = message.get("after_seq", 0)
        if not _positive_int(election_no) or not _non_negative_int(after_seq):
            return
        with self._cond:
            if not self._active:
                return
            if election_no > self.node.election_no:
                # Fence this server so no old-term ops can be stored or sent after replying.
                self.node.leader_id = None
                if self._pending_round <= election_no:
                    self._pending_round = 0
                if election_no > self._awaiting_round:
                    self._awaiting_round = election_no
                    self._await_deadline = time.monotonic() + 2 * config.TCP_TIMEOUT
                    self._cond.notify_all()
                ops = list(self._entries_after(after_seq)) if self._entries_after is not None else []
                reply = self.node.message(
                    messages.LOG_SYNC,
                    ops=ops,
                    election_no=self.node.election_no,
                    view_ver=self.node.view_ver,
                )
            else:
                leader_address = self.node.members.get(self.node.leader_id)
                extra = {"ip": leader_address[0], "port": leader_address[1]} if leader_address else {}
                reply = self.node.message(
                    messages.LOG_SYNC,
                    ops=[],
                    election_no=self.node.election_no,
                    view_ver=self.node.view_ver,
                    leader_id=self.node.leader_id,
                    **extra,
                )
        connection.send(reply)

    def _on_coordinator(self, message, connection):
        if not isinstance(connection, Connection):
            return
        election_no = message.get("election_no")
        if not _positive_int(election_no):
            return
        self._handle_leader_announcement(
            message["sender_id"],
            election_no,
            _read_address(message),
            message.get("members"),
            message.get("view_ver"),
        )

    def _on_leader_changed(self, message, sender):
        election_no = message.get("election_no")
        if not _positive_int(election_no):
            return
        with self._cond:
            # Ignore stray broadcasts while Discovery is still syncing a joining server.
            if (
                self.node.leader_id is None
                and self.node.election_no == 0
                and self._active_round == 0
                and self._pending_round == 0
                and self._awaiting_round == 0
            ):
                return
        self._handle_leader_announcement(
            message["sender_id"], election_no, _read_address(message)
        )

    def _on_leave(self, message, connection):
        if not isinstance(connection, Connection):
            return
        members = message.get("members")
        view_ver = message.get("view_ver")
        election_no = message.get("election_no")
        if not isinstance(members, dict) or not _non_negative_int(view_ver):
            return
        if election_no is not None and not _positive_int(election_no):
            return
        with self._cond:
            if (
                self._active
                and message["sender_id"] == self.node.leader_id
                and (election_no is None or election_no == self.node.election_no)
                and view_ver > self.node.view_ver
            ):
                self._update_members(members, view_ver)

    def _handle_leader_announcement(
        self, leader_id, election_no, leader_address=None, members=None, view_ver=None
    ):
        with self._cond:
            if not self._active or election_no < self.node.election_no:
                return

            if election_no == self.node.election_no and leader_id != self.node.leader_id:
                if leader_address is not None:
                    self.node.members[leader_id] = leader_address
                self._request_round(election_no + 1)
                return

            if isinstance(members, dict):
                self._update_members(members, view_ver)

            is_new_term = election_no > self.node.election_no
            if is_new_term:
                self.node.leader_id = leader_id
                self.node.election_no = election_no
                if leader_address is not None:
                    self.node.members[leader_id] = leader_address
                self.node.members.setdefault(self.node.id, self.node.address)
                if self._pending_round <= election_no:
                    self._pending_round = 0
                if self._awaiting_round <= election_no:
                    self._awaiting_round = 0
                self._cond.notify_all()

        if is_new_term:
            self._notify_leader_change(leader_id, election_no)

    # View & eviction

    def _update_members(self, members, view_ver):
        new_ver = view_ver if _non_negative_int(view_ver) else self.node.view_ver
        if new_ver < self.node.view_ver:
            return
        self.node.members.clear()
        for server_id, address in members.items():
            self.node.members[server_id] = tuple(address)
        self.node.view_ver = new_ver

    def _evict_backup(self, server_id):
        if self._remove_member_fn is not None:
            try:
                self._remove_member_fn(server_id)
            except Exception:
                log.exception("remove_member callback failed for %s", server_id)
            return

        with self._cond:
            if (
                not self._active
                or not self.node.is_leader
                or server_id == self.node.id
                or server_id not in self.node.members
            ):
                return
            del self.node.members[server_id]
            self.node.view_ver += 1
            members = dict(self.node.members)
            view_ver = self.node.view_ver
            election_no = self.node.election_no

        leave = self.node.message(
            messages.LEAVE, members=members, view_ver=view_ver, election_no=election_no
        )
        survivors = [
            (other_id, address)
            for other_id, address in members.items()
            if other_id != self.node.id
        ]
        _call_peers(survivors, lambda peer: self.node.send_tcp(peer[1], leave))

    def _notify_leader_change(self, leader_id, election_no):
        if self._on_leader_change is not None:
            try:
                self._on_leader_change(leader_id, election_no)
            except Exception:
                log.exception("on_leader_change failed")
