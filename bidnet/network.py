"""Socket helpers: UDP sockets and length-prefixed JSON messages over TCP."""

import logging
import socket
import struct
import threading

from bidnet import config
from bidnet.messages import decode, encode

log = logging.getLogger(__name__)

HEADER = struct.Struct("!I")  # message length, 4 bytes


def local_ip():
    """IP address of the interface used for the local network."""
    if config.NODE_IP:
        return config.NODE_IP
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.connect(("8.8.8.8", 80))  # only picks a route, sends nothing
            return sock.getsockname()[0]
        except OSError:
            log.warning("no network route found, set BIDNET_IP to reach other machines")
            return "127.0.0.1"


def _shared_udp_socket(port):
    """UDP socket on a port that several nodes on one machine can listen on."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SO_REUSEPORT"):  # needed on macOS, not available on Windows
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    sock.bind(("", port))
    return sock


def open_discovery_socket():
    """Socket that receives broadcasts."""
    return _shared_udp_socket(config.DISCOVERY_PORT)


def open_multicast_socket(ip):
    """Socket that receives messages sent to the multicast group."""
    sock = _shared_udp_socket(config.MULTICAST_PORT)
    membership = socket.inet_aton(config.MULTICAST_GROUP) + socket.inet_aton(ip)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
    return sock


def open_node_sockets(ip):
    """Open a TCP and a UDP socket on the same free port. Returns (tcp, udp, port)."""
    for _ in range(20):
        tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            tcp.bind(("", 0))
            port = tcp.getsockname()[1]
            udp.bind(("", port))
            udp.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            udp.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, config.MULTICAST_TTL)
            udp.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(ip))
            tcp.listen()
            return tcp, udp, port
        except OSError:
            tcp.close()
            udp.close()
    raise OSError("no free port for TCP and UDP found")


class Connection:
    """TCP connection that sends and receives whole messages."""

    def __init__(self, sock):
        self.sock = sock
        self._send_lock = threading.Lock()

    def send(self, message):
        data = encode(message)
        if len(data) > config.MAX_TCP_SIZE:
            raise ValueError("message is too large for TCP")
        with self._send_lock:
            self.sock.sendall(HEADER.pack(len(data)) + data)

    def receive(self):
        """Wait for the next message. Returns None when the other side closed."""
        header = self._receive_bytes(HEADER.size)
        if header is None:
            return None
        (length,) = HEADER.unpack(header)
        if length > config.MAX_TCP_SIZE:
            raise ValueError("message is too large for TCP")
        data = self._receive_bytes(length)
        return None if data is None else decode(data)

    def _receive_bytes(self, count):
        data = bytearray()
        while len(data) < count:
            chunk = self.sock.recv(count - len(data))
            if not chunk:
                return None
            data += chunk
        return bytes(data)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()


def connect(address, timeout=config.TCP_TIMEOUT):
    """Open a TCP connection to (ip, port). Raises OSError if it fails."""
    return Connection(socket.create_connection(address, timeout=timeout))
