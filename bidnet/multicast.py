"""Reliable, totally ordered multicast with the leader as sequencer.

The leader numbers every operation and multicasts it as DATA(election_no, seq, op).
Backups store operations in the order of `seq`, keep early ones in a hold-back
queue and ask for missing ones with NACK. The leader delivers an operation once a
majority of the servers has stored it.

    multicast = ReliableMulticast(node, deliver)   # deliver(seq, op)
    multicast.start()
    multicast.publish(op)                          # only on the leader

`deliver` is called in the same order on every server. It runs while the node lock
is held, so it has to be short and must not call `publish` or wait for the network.

A new leader first copies missing operations from the other servers with
`entries_after` and `add_entries`, and only then sets `leader_id` to itself.
Otherwise two servers could store different operations under the same `seq`.
"""

import logging
import random
import threading
import time

from bidnet import config, messages

log = logging.getLogger(__name__)

RETRY_INTERVAL = 0.5  # seconds until unacknowledged DATA is sent again
NACK_INTERVAL = 0.1  # seconds between two NACKs for the same gap
MAX_RESEND = 50  # operations sent again at once to one backup


class NotLeaderError(Exception):
    """The operation has to be sent to the current leader."""


class ReliableMulticast:
    def __init__(self, node, deliver, drop_rate=0.0):
        self.node = node
        self.deliver = deliver
        self.drop_rate = drop_rate  # share of DATA to lose on purpose, for the demo

        # All fields are protected by node.lock.
        self._changed = threading.Condition(node.lock)
        self._log = []  # stored operations, seq 1 is at index 0
        self._requests = {}  # (client_id, req_id) -> seq
        self._delivered = 0  # last seq passed to `deliver`
        self._stopped = False

        # Only valid for one election_no
        self._election_no = node.election_no
        self._hold_back = {}  # seq -> op
        self._acked = {}  # backup id -> last seq it has stored
        self._committed = 0  # last seq a majority has confirmed to this leader
        self._sent_at = {}  # seq -> time of the last multicast
        self._last_nack = (0, 0.0)  # (first missing seq, time)

        node.on(messages.DATA, self._on_data)
        node.on(messages.ACK, self._on_ack)
        node.on(messages.NACK, self._on_nack)
        node.on(messages.HEARTBEAT, self._on_heartbeat)

    def start(self):
        threading.Thread(target=self._retry_loop, daemon=True).start()

    def stop(self):
        with self._changed:
            self._stopped = True
            self._changed.notify_all()

    # Used by the other parts

    def publish(self, op, timeout=10.0):
        """Send an operation to all servers and return its seq after the majority commit.

        An operation with a `client_id` and `req_id` that is already stored is not
        added again, so clients can safely retry. Raises NotLeaderError on a backup
        and TimeoutError if there is no majority in time; the operation may still be
        committed later in that case. Raises ValueError if it does not fit into one
        UDP message.
        """
        with self._changed:
            self._check_election()
            if not self.node.is_leader:
                raise NotLeaderError()
            election_no = self.node.election_no
            seq = self._requests.get(self._request_key(op))
            if seq is None:
                self._check_size(op)
                seq = self._store(op)
                self._sent_at[seq] = time.monotonic()
                self.node.multicast(self._data(seq, op))
                self._commit()

            deadline = time.monotonic() + timeout
            while self._committed < seq:
                if self.node.election_no != election_no or not self.node.is_leader:
                    raise NotLeaderError()
                remaining = deadline - time.monotonic()
                if self._stopped or remaining <= 0:
                    raise TimeoutError(f"no majority for operation {seq}")
                self._changed.wait(min(remaining, RETRY_INTERVAL))
            return seq

    def has_request(self, client_id, req_id):
        """True if this server has already stored the request, committed or not.

        The leader should then call `publish` with the same operation again instead of
        checking it: `publish` does not add it twice, but waits for the majority.
        """
        with self.node.lock:
            return (client_id, req_id) in self._requests

    def entries_after(self, seq):
        """Stored operations after `seq`, for STATE_SYNC and for a new leader."""
        with self.node.lock:
            return self._log[seq:]

    def add_entries(self, first_seq, ops):
        """Store and deliver operations copied from another server.

        `first_seq` is the number of the first one. Raises ValueError if operations
        before it are missing. A new server starts with an empty state and gets all
        operations from 1, so it needs no separate copy of the auctions.
        """
        with self._changed:
            if first_seq > self.node.last_seq + 1:
                raise ValueError(f"operations before {first_seq} are missing")
            for seq, op in enumerate(ops, start=first_seq):
                if seq == self.node.last_seq + 1:
                    self._store(op)
            self._store_held_back()
            self._deliver_until(self.node.last_seq)

    # Backup

    def _on_data(self, message, sender):
        if random.random() < self.drop_rate:
            log.info("dropped DATA %s on purpose", message["seq"])
            return
        with self._changed:
            if not self._from_leader(message):
                return
            seq = message["seq"]
            if seq > self.node.last_seq:
                self._hold_back[seq] = message["op"]
            elif self._log[seq - 1] != message["op"]:
                log.error("operation %s differs from the one of the leader", seq)
                return  # do not confirm it
            self._store_held_back()
            self._deliver_until(self.node.last_seq)
            self._send_ack(message["sender_id"])
            if self._hold_back:
                self._send_nack(message["sender_id"], max(self._hold_back))

    def _store_held_back(self):
        while self.node.last_seq + 1 in self._hold_back:
            self._store(self._hold_back.pop(self.node.last_seq + 1))
        for seq in [seq for seq in self._hold_back if seq <= self.node.last_seq]:
            del self._hold_back[seq]

    def _on_heartbeat(self, message, sender):
        with self._changed:
            if self.node.is_leader:
                self._on_ack(message, sender)
            elif self._from_leader(message) and message["last_seq"] > self.node.last_seq:
                self._send_nack(message["sender_id"], message["last_seq"])

    def _from_leader(self, message):
        """False for messages of an old leader or one we do not know yet."""
        self._check_election()
        return (
            message["election_no"] == self.node.election_no
            and message["sender_id"] == self.node.leader_id
        )

    def _send_ack(self, leader_id):
        self._send(leader_id, messages.ACK, last_seq=self.node.last_seq)

    def _send_nack(self, leader_id, known_seq):
        """Ask for everything missing up to `known_seq`."""
        first = self.node.last_seq + 1
        last_first, sent_at = self._last_nack
        if first == last_first and time.monotonic() - sent_at < NACK_INTERVAL:
            return
        self._last_nack = (first, time.monotonic())
        missing = [seq for seq in range(first, known_seq + 1) if seq not in self._hold_back]
        self._send(leader_id, messages.NACK, missing=missing[:MAX_RESEND])

    # Leader

    def _on_ack(self, message, sender):
        """An ACK is cumulative: the backup has stored everything up to last_seq."""
        with self._changed:
            self._check_election()
            if not self.node.is_leader or message["election_no"] != self.node.election_no:
                return
            backup_id = message["sender_id"]
            self._acked[backup_id] = max(self._acked.get(backup_id, 0), message["last_seq"])
            self._commit()

    def _on_nack(self, message, sender):
        with self._changed:
            self._check_election()
            if not self.node.is_leader or message["election_no"] != self.node.election_no:
                return
            for seq in message["missing"][:MAX_RESEND]:
                if 1 <= seq <= self.node.last_seq:
                    self._send_data(message["sender_id"], seq)

    def _commit(self):
        """Deliver everything that a majority of the current servers has stored."""
        stored = [
            self.node.last_seq if server_id == self.node.id else self._acked.get(server_id, 0)
            for server_id in self.node.members
        ]
        majority = len(stored) // 2 + 1
        if len(stored) >= majority:
            committed = sorted(stored, reverse=True)[majority - 1]
            self._committed = max(self._committed, min(committed, self.node.last_seq))
            self._deliver_until(self._committed)

    def _retry_loop(self):
        while True:
            with self._changed:
                if self._stopped:
                    return
                try:
                    self._check_election()
                    if self.node.is_leader:
                        self._commit()  # a crashed backup may have left the group
                        self._resend_unacknowledged()
                except Exception:  # keep retrying
                    log.exception("retry failed")
            time.sleep(RETRY_INTERVAL)

    def _resend_unacknowledged(self):
        now = time.monotonic()
        for backup_id in list(self.node.members):
            if backup_id == self.node.id:
                continue
            first = self._acked.get(backup_id, 0) + 1
            last = min(self.node.last_seq, first + MAX_RESEND - 1)
            for seq in range(first, last + 1):
                if now - self._sent_at.get(seq, 0.0) >= RETRY_INTERVAL:
                    self._send_data(backup_id, seq)

    # Both

    def _check_election(self):
        """Forget what belongs to the previous leader."""
        if self._election_no != self.node.election_no:
            self._election_no = self.node.election_no
            self._hold_back.clear()
            self._acked.clear()
            self._committed = 0
            self._sent_at.clear()
            self._last_nack = (0, 0.0)
            self._changed.notify_all()

    def _store(self, op):
        self._log.append(op)
        self.node.last_seq = len(self._log)
        key = self._request_key(op)
        if key is not None:
            self._requests[key] = self.node.last_seq
        return self.node.last_seq

    def _deliver_until(self, seq):
        while self._delivered < seq:
            self._delivered += 1
            try:
                self.deliver(self._delivered, self._log[self._delivered - 1])
            except Exception:  # must not block the operations after it
                log.exception("deliver failed for operation %s", self._delivered)
        self._changed.notify_all()

    @staticmethod
    def _request_key(op):
        if op.get("client_id") is None or op.get("req_id") is None:
            return None
        return (op["client_id"], op["req_id"])

    def _check_size(self, op):
        data = messages.encode(self._data(self.node.last_seq + 1, op))
        if len(data) > config.MAX_DATA_SIZE:
            raise ValueError("operation is too large")

    def _data(self, seq, op):
        return self.node.message(
            messages.DATA, election_no=self.node.election_no, seq=seq, op=op
        )

    def _send_data(self, backup_id, seq):
        address = self.node.members.get(backup_id)
        if address is not None:
            self.node.send_udp(address, self._data(seq, self._log[seq - 1]))

    def _send(self, server_id, message_type, **fields):
        address = self.node.members.get(server_id)
        if address is not None:
            message = self.node.message(
                message_type, election_no=self.node.election_no, **fields
            )
            self.node.send_udp(address, message)
