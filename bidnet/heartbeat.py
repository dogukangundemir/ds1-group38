"""Star UDP heartbeats between the leader and backups for failure detection."""

import logging
import threading
import time

from bidnet import config, messages

log = logging.getLogger(__name__)


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


class HeartbeatMonitor:
    def __init__(self, node, on_leader_timeout, on_backup_timeout):
        self.node = node
        self._on_leader_timeout = on_leader_timeout
        self._on_backup_timeout = on_backup_timeout

        self._stopped = threading.Event()
        self._active = False
        self._thread = None

        self._term = (None, 0)
        self._leader_seen = 0.0
        self._backup_seen = {}
        self._evicting = set()
        self._last_announced = 0.0

        node.on(messages.HEARTBEAT, self._on_heartbeat)

    def start(self):
        with self.node.lock:
            if self._thread is not None or self._stopped.is_set():
                return
            self._active = True
            self._reset_if_term_changed(time.monotonic())
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()

    def stop(self):
        with self.node.lock:
            self._active = False
            self._stopped.set()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=config.HEARTBEAT_INTERVAL + 0.5)

    def broadcast_leader(self, election_no):
        now = time.monotonic()
        with self.node.lock:
            self._reset_if_term_changed(now)
            if self.node.is_leader and self.node.election_no == election_no:
                self._last_announced = now
        self.node.broadcast(
            self.node.message(
                messages.LEADER_CHANGED,
                election_no=election_no,
                ip=self.node.ip,
                port=self.node.port,
            )
        )

    def _loop(self):
        while not self._stopped.is_set():
            has_leader = self._tick(time.monotonic())
            # Poll quickly while Discovery is still finding or forming a group.
            wait = config.HEARTBEAT_INTERVAL if has_leader else min(config.HEARTBEAT_INTERVAL, 0.05)
            self._stopped.wait(wait)

    def _tick(self, now):
        dead_backups = []
        targets = []
        heartbeat = None
        announce_no = None
        timed_out_election_no = None

        with self.node.lock:
            if not self._active:
                return False
            self._reset_if_term_changed(now)
            term = self._term
            leader_id = self.node.leader_id
            election_no = self.node.election_no
            last_seq = self.node.last_seq

            if self.node.is_leader:
                dead_backups, targets = self._check_backups(now)
                if now - self._last_announced >= 2 * config.HEARTBEAT_INTERVAL:
                    self._last_announced = now
                    announce_no = election_no
            elif leader_id is not None:
                if now - self._leader_seen > config.HEARTBEAT_TIMEOUT:
                    timed_out_election_no = election_no
                elif leader_id in self.node.members:
                    targets = [self.node.members[leader_id]]

            if targets:
                heartbeat = self.node.message(
                    messages.HEARTBEAT,
                    election_no=election_no,
                    last_seq=last_seq,
                )

        if heartbeat is not None:
            for address in targets:
                self.node.send_udp(address, heartbeat)

        if announce_no is not None:
            self.broadcast_leader(announce_no)

        if timed_out_election_no is not None:
            self._safe_call(self._on_leader_timeout, timed_out_election_no)

        if dead_backups:
            threading.Thread(
                target=self._report_dead_backups,
                args=(dead_backups, term),
                daemon=True,
            ).start()

        return leader_id is not None

    def _report_dead_backups(self, server_ids, term):
        try:
            for server_id in server_ids:
                with self.node.lock:
                    if not self._active or (self.node.leader_id, self.node.election_no) != term:
                        return
                self._safe_call(self._on_backup_timeout, server_id)
        finally:
            with self.node.lock:
                self._evicting.difference_update(server_ids)

    def _check_backups(self, now):
        for server_id in list(self._backup_seen):
            if server_id not in self.node.members or server_id == self.node.id:
                del self._backup_seen[server_id]
        self._evicting.intersection_update(self.node.members)

        dead_backups = []
        live_addresses = []
        for server_id, address in self.node.members.items():
            if server_id == self.node.id or server_id in self._evicting:
                continue
            last_seen = self._backup_seen.setdefault(server_id, now)
            if now - last_seen > config.HEARTBEAT_TIMEOUT:
                dead_backups.append(server_id)
            else:
                live_addresses.append(address)

        for server_id in dead_backups:
            del self._backup_seen[server_id]
            self._evicting.add(server_id)

        return dead_backups, live_addresses

    def _on_heartbeat(self, message, sender):
        election_no = message.get("election_no")
        if not _is_int(election_no):
            return
        now = time.monotonic()
        with self.node.lock:
            if not self._active:
                return
            self._reset_if_term_changed(now)
            if election_no != self.node.election_no:
                return
            sender_id = message["sender_id"]
            if self.node.is_leader and sender_id in self.node.members:
                self._backup_seen[sender_id] = now
            elif not self.node.is_leader and sender_id == self.node.leader_id:
                self._leader_seen = now

    def _reset_if_term_changed(self, now):
        term = (self.node.leader_id, self.node.election_no)
        if term == self._term:
            return
        self._term = term
        self._leader_seen = now
        self._backup_seen = {
            server_id: now
            for server_id in self.node.members
            if server_id != self.node.id
        }
        self._evicting.clear()
        self._last_announced = 0.0

    @staticmethod
    def _safe_call(callback, *args):
        try:
            callback(*args)
        except Exception:
            log.exception("heartbeat callback failed")
