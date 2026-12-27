"""Settings used by every part. All nodes must run with the same values."""

import os

# Address of this machine, only needed if the automatic choice is wrong
NODE_IP = os.environ.get("BIDNET_IP")

# UDP port every node listens on for broadcasts (HELLO, LEADER_CHANGED)
DISCOVERY_PORT = 50000
BROADCAST_ADDRESS = os.environ.get("BIDNET_BROADCAST", "255.255.255.255")

# UDP IP multicast group for DATA messages (leader -> backups)
MULTICAST_GROUP = "239.38.1.1"
MULTICAST_PORT = 50001
MULTICAST_TTL = 1

# Seconds
HEARTBEAT_INTERVAL = 1.0
HEARTBEAT_TIMEOUT = 4.0
TCP_TIMEOUT = 2.0

# Bytes
MAX_UDP_SIZE = 65507
MAX_DATA_SIZE = 8192  # macOS sends at most 9216 bytes per UDP message
MAX_TCP_SIZE = 16 * 1024 * 1024
