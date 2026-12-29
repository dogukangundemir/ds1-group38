"""Message names and the JSON format shared by all parts.

Every message is a JSON object with the fields `type` and `sender_id`.
"""

import json

# Discovery and group view
HELLO = "HELLO"
WELCOME = "WELCOME"
STATE_SYNC = "STATE_SYNC"
JOIN = "JOIN"
LEAVE = "LEAVE"

# Failure detection and leader election
HEARTBEAT = "HEARTBEAT"
ELECTION = "ELECTION"
ANSWER = "ANSWER"
COORDINATOR = "COORDINATOR"
LEADER_CHANGED = "LEADER_CHANGED"
LOG_SYNC = "LOG_SYNC"

# Reliable ordered multicast
DATA = "DATA"
ACK = "ACK"
NACK = "NACK"

# Clients
CREATE_AUCTION = "CREATE_AUCTION"
PLACE_BID = "PLACE_BID"
CLOSE_AUCTION = "CLOSE_AUCTION"
SNAPSHOT = "SNAPSHOT"
UPDATE = "UPDATE"
AUCTION_CLOSED = "AUCTION_CLOSED"


def encode(message):
    return json.dumps(message).encode("utf-8")


def decode(data):
    """Turn received bytes into a message. Raises ValueError if it is not one."""
    message = json.loads(data.decode("utf-8"))
    if not isinstance(message, dict):
        raise ValueError("message is not a JSON object")
    if not isinstance(message.get("type"), str) or not isinstance(message.get("sender_id"), str):
        raise ValueError("message needs the fields type and sender_id")
    return message
