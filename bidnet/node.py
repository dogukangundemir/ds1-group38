"""A node: its sockets, the state all parts share, and message handling.

Each part registers handlers for its messages and uses the send methods:

    node = Node("server")
    node.on(messages.HELLO, handle_hello)   # handle_hello(message, sender)
    node.start()

`sender` is the address (ip, port) for UDP messages and the Connection for TCP
messages, so a TCP handler can answer with `sender.send(...)`.
"""

import logging
import socket
import threading
import uuid

from bidnet import config, messages, network

log = logging.getLogger(__name__)


class Node:
    def __init__(self, role="server", node_id=None, ip=None):
        self.id = node_id or str(uuid.uuid4())
        self.role = role
        self.ip = ip or network.local_ip()

        # Shared state. Hold `lock` while reading or changing it.
        self.lock = threading.RLock()
        self.members = {}  # server id -> (ip, port), including this server
        self.view_ver = 0  # version of `members`
        self.leader_id: str | None = None
        self.election_no = 0
        self.last_seq = 0  # last operation stored without a gap

        self._tcp, self._udp, self.port = network.open_node_sockets(self.ip)
        self._udp_sockets = [self._udp]
        try:
            self._udp_sockets.append(network.open_discovery_socket())
            if role == "server":
                self._udp_sockets.append(network.open_multicast_socket(self.ip))
        except OSError:
            self._close_sockets()
            raise
        if role == "server":
            self.members[self.id] = self.address

        self._handlers = {}
        self._connections = set()
        self._stopped = threading.Event()

    @property
    def address(self):
        return (self.ip, self.port)

    @property
    def is_leader(self):
        return self.leader_id == self.id

    def on(self, message_type, handler):
        """Call handler(message, sender) for every message of this type."""
        self._handlers.setdefault(message_type, []).append(handler)

    def message(self, message_type, **fields):
        return {"type": message_type, "sender_id": self.id, **fields}

    # Sending

    def send_udp(self, address, message):
        data = messages.encode(message)
        if len(data) > config.MAX_UDP_SIZE:
            raise ValueError("message is too large for UDP")
        try:
            self._udp.sendto(data, tuple(address))
        except OSError as error:  # UDP may lose messages anyway
            log.warning("could not send %s to %s: %s", message["type"], address, error)

    def broadcast(self, message):
        """Send to every node in the local network."""
        self.send_udp((config.BROADCAST_ADDRESS, config.DISCOVERY_PORT), message)

    def multicast(self, message):
        """Send to every server in the multicast group."""
        self.send_udp((config.MULTICAST_GROUP, config.MULTICAST_PORT), message)

    def send_tcp(self, address, message):
        """Send one message over a new connection. Returns False if it failed."""
        try:
            connection = network.connect(tuple(address))
        except OSError:
            return False
        try:
            connection.send(message)
            return True
        except (OSError, ValueError):
            return False
        finally:
            connection.close()

    def request(self, address, message, timeout=config.TCP_TIMEOUT):
        """Send one message over TCP and return the answer, or None if it failed."""
        try:
            connection = network.connect(tuple(address), timeout)
        except OSError:
            return None
        try:
            connection.send(message)
            return connection.receive()
        except (OSError, ValueError):
            return None
        finally:
            connection.close()

    # Receiving

    def start(self):
        for sock in self._udp_sockets:
            self._run(self._receive_udp, sock)
        self._run(self._accept_tcp)

    def stop(self):
        self._stopped.set()
        with self.lock:
            connections = list(self._connections)
        for connection in connections:
            connection.close()
        self._close_sockets()

    def _close_sockets(self):
        for sock in [self._tcp, *self._udp_sockets]:
            sock.close()

    def _run(self, target, *args):
        threading.Thread(target=target, args=args, daemon=True).start()

    def _receive_udp(self, sock):
        while not self._stopped.is_set():
            try:
                sock.settimeout(0.5)  # wake up regularly to notice stop()
                data, address = sock.recvfrom(config.MAX_UDP_SIZE)
            except (socket.timeout, ConnectionResetError):  # reset: Windows only
                continue
            except OSError:
                if not self._stopped.is_set():
                    log.exception("UDP socket failed")
                return
            try:
                message = messages.decode(data)
            except ValueError:
                log.warning("ignored an invalid UDP message from %s", address)
                continue
            self._handle(message, address)

    def _accept_tcp(self):
        while not self._stopped.is_set():
            try:
                self._tcp.settimeout(0.5)
                sock, _ = self._tcp.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._stopped.is_set():
                    log.exception("TCP socket failed")
                return
            sock.settimeout(None)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            self._run(self._receive_tcp, network.Connection(sock))

    def _receive_tcp(self, connection):
        with self.lock:
            self._connections.add(connection)
        try:
            while not self._stopped.is_set():
                message = connection.receive()
                if message is None:
                    return
                self._handle(message, connection)
        except (OSError, ValueError) as error:
            log.info("TCP connection closed: %s", error)
        finally:
            connection.close()
            with self.lock:
                self._connections.discard(connection)

    def _handle(self, message, sender):
        if message["sender_id"] == self.id:  # our own broadcast or multicast
            return
        for handler in self._handlers.get(message["type"], []):
            try:
                handler(message, sender)
            except Exception:  # one bad message must not stop the receiver
                log.exception("handler for %s failed", message["type"])
