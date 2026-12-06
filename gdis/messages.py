"""Message types, constructors, validation, and the one-JSON-object-per-line encoding.

Every message is a dict with "type", "from" and "body". Client messages may carry a
"req_id". Raft and read replica messages carry "term" at the top level.
"""

import json
from typing import Any

Message = dict[str, Any]

# Message types
BUY = "BUY"
BUY_REPLY = "BUY_REPLY"
CANCEL = "CANCEL"
CANCEL_REPLY = "CANCEL_REPLY"
ADD_STOCK = "ADD_STOCK"
ADD_STOCK_REPLY = "ADD_STOCK_REPLY"
GET = "GET"
GET_REPLY = "GET_REPLY"
STATUS_QUERY = "STATUS_QUERY"
REDIRECT = "REDIRECT"
ADD_VOTER = "ADD_VOTER"
REMOVE_VOTER = "REMOVE_VOTER"
CONFIG_REPLY = "CONFIG_REPLY"
APPEND_ENTRIES = "AppendEntries"
APPEND_REPLY = "AppendReply"
REQUEST_VOTE = "RequestVote"
VOTE_REPLY = "VoteReply"
STATUS = "STATUS"
JOIN = "JOIN"
JOIN_ACK = "JOIN_ACK"

# Log entry commands
CMD_BUY = "BUY"
CMD_CANCEL = "CANCEL"
CMD_ADD_STOCK = "ADD_STOCK"
CMD_NOOP = "NOOP"
CMD_CONFIG = "CONFIG"

# Roles
ROLE_LEADER = "leader"
ROLE_FOLLOWER = "follower"
ROLE_CANDIDATE = "candidate"
ROLE_READ_REPLICA = "read_replica"

# Reply statuses
STATUS_OK = "OK"
STATUS_OUT_OF_STOCK = "OUT_OF_STOCK"
STATUS_NOT_FOUND = "NOT_FOUND"
STATUS_ALREADY_CANCELLED = "ALREADY_CANCELLED"
STATUS_NOT_CAUGHT_UP = "NOT_CAUGHT_UP"
STATUS_CHANGE_IN_PROGRESS = "CHANGE_IN_PROGRESS"
STATUS_ALREADY_VOTER = "ALREADY_VOTER"
STATUS_TOO_FEW_VOTERS = "TOO_FEW_VOTERS"

REQUIRED_FIELDS: dict[str, dict[str, type]] = {
    BUY: {"order_id": str, "sku": str, "qty": int},
    BUY_REPLY: {"order_id": str, "status": str, "duplicate": bool, "log_index": int},
    CANCEL: {"order_id": str},
    CANCEL_REPLY: {"order_id": str, "status": str},
    ADD_STOCK: {"request_id": str, "sku": str, "qty": int},
    ADD_STOCK_REPLY: {"request_id": str, "status": str, "duplicate": bool, "log_index": int},
    GET: {"sku": str},
    GET_REPLY: {"sku": str, "stock": int, "last_applied": int, "role": str},
    STATUS_QUERY: {},
    REDIRECT: {"leader_id": str, "leader_addr": str},
    ADD_VOTER: {"node_id": str, "address": str},
    REMOVE_VOTER: {"node_id": str},
    CONFIG_REPLY: {"status": str, "voters": list},
    APPEND_ENTRIES: {
        "leader_id": str,
        "prev_log_index": int,
        "prev_log_term": int,
        "entries": list,
        "leader_commit": int,
    },
    APPEND_REPLY: {"success": bool, "match_index": int, "role": str, "last_applied": int},
    REQUEST_VOTE: {"candidate_id": str, "last_log_index": int, "last_log_term": int},
    VOTE_REPLY: {"granted": bool},
    STATUS: {
        "node_id": str,
        "role": str,
        "term": int,
        "leader_id": str,
        "commit_index": int,
        "last_applied": int,
    },
    JOIN: {"node_id": str, "address": str, "last_log_index": int},
    JOIN_ACK: {"leader_id": str, "commit_index": int},
}

# Raft and read replica messages: these must carry a term.
RAFT_TYPES = frozenset({APPEND_ENTRIES, APPEND_REPLY, REQUEST_VOTE, VOTE_REPLY, JOIN, JOIN_ACK})

ENTRY_FIELDS: dict[str, dict[str, type]] = {
    CMD_BUY: {"order_id": str, "sku": str, "qty": int},
    CMD_CANCEL: {"order_id": str},
    CMD_ADD_STOCK: {"request_id": str, "sku": str, "qty": int},
    CMD_NOOP: {},
    CMD_CONFIG: {"voters": list},
}


def _message(
    msg_type: str,
    sender: str,
    body: dict[str, Any],
    term: int | None = None,
    req_id: str | None = None,
) -> Message:
    msg: Message = {"type": msg_type, "from": sender}
    if term is not None:
        msg["term"] = term
    if req_id is not None:
        msg["req_id"] = req_id
    msg["body"] = body
    return msg


# Client messages


def buy(sender: str, order_id: str, sku: str, qty: int, req_id: str | None = None) -> Message:
    """Ask the leader to sell qty units of sku under order_id."""
    return _message(BUY, sender, {"order_id": order_id, "sku": sku, "qty": qty}, req_id=req_id)


def buy_reply(
    sender: str,
    order_id: str,
    status: str,
    duplicate: bool,
    log_index: int,
    req_id: str | None = None,
) -> Message:
    """Result of a BUY: OK or OUT_OF_STOCK."""
    body = {"order_id": order_id, "status": status, "duplicate": duplicate, "log_index": log_index}
    return _message(BUY_REPLY, sender, body, req_id=req_id)


def cancel(sender: str, order_id: str, req_id: str | None = None) -> Message:
    """Ask the leader to cancel an order."""
    return _message(CANCEL, sender, {"order_id": order_id}, req_id=req_id)


def cancel_reply(sender: str, order_id: str, status: str, req_id: str | None = None) -> Message:
    """Result of a CANCEL: OK, NOT_FOUND or ALREADY_CANCELLED."""
    return _message(CANCEL_REPLY, sender, {"order_id": order_id, "status": status}, req_id=req_id)


def add_stock(
    sender: str, request_id: str, sku: str, qty: int, req_id: str | None = None
) -> Message:
    """Ask the leader to add qty units of sku under request_id."""
    body = {"request_id": request_id, "sku": sku, "qty": qty}
    return _message(ADD_STOCK, sender, body, req_id=req_id)


def add_stock_reply(
    sender: str,
    request_id: str,
    status: str,
    duplicate: bool,
    log_index: int,
    req_id: str | None = None,
) -> Message:
    """Result of an ADD_STOCK."""
    body = {
        "request_id": request_id,
        "status": status,
        "duplicate": duplicate,
        "log_index": log_index,
    }
    return _message(ADD_STOCK_REPLY, sender, body, req_id=req_id)


def get(sender: str, sku: str, req_id: str | None = None) -> Message:
    """Ask any node for the stock of sku."""
    return _message(GET, sender, {"sku": sku}, req_id=req_id)


def get_reply(
    sender: str,
    sku: str,
    stock: int,
    last_applied: int,
    role: str,
    req_id: str | None = None,
) -> Message:
    """Stock of sku as seen by the answering node after applying up to last_applied."""
    body = {"sku": sku, "stock": stock, "last_applied": last_applied, "role": role}
    return _message(GET_REPLY, sender, body, req_id=req_id)


def status_query(sender: str, req_id: str | None = None) -> Message:
    """Ask a node for its STATUS."""
    return _message(STATUS_QUERY, sender, {}, req_id=req_id)


def redirect(sender: str, leader_id: str, leader_addr: str, req_id: str | None = None) -> Message:
    """Tell a client where the leader is; both fields are "" when no leader is known."""
    body = {"leader_id": leader_id, "leader_addr": leader_addr}
    return _message(REDIRECT, sender, body, req_id=req_id)


def add_voter(sender: str, node_id: str, address: str, req_id: str | None = None) -> Message:
    """Ask the leader to make node_id a voter."""
    return _message(ADD_VOTER, sender, {"node_id": node_id, "address": address}, req_id=req_id)


def remove_voter(sender: str, node_id: str, req_id: str | None = None) -> Message:
    """Ask the leader to remove node_id from the voters."""
    return _message(REMOVE_VOTER, sender, {"node_id": node_id}, req_id=req_id)


def config_reply(
    sender: str, status: str, voters: list[dict[str, str]], req_id: str | None = None
) -> Message:
    """Result of ADD_VOTER or REMOVE_VOTER, with the voters as {node_id, address} dicts."""
    return _message(CONFIG_REPLY, sender, {"status": status, "voters": voters}, req_id=req_id)


def status(
    sender: str,
    node_id: str,
    role: str,
    term: int,
    leader_id: str,
    commit_index: int,
    last_applied: int,
    req_id: str | None = None,
) -> Message:
    """A node's answer to STATUS_QUERY."""
    body = {
        "node_id": node_id,
        "role": role,
        "term": term,
        "leader_id": leader_id,
        "commit_index": commit_index,
        "last_applied": last_applied,
    }
    return _message(STATUS, sender, body, req_id=req_id)


# Raft and read replica messages


def append_entries(
    sender: str,
    term: int,
    leader_id: str,
    prev_log_index: int,
    prev_log_term: int,
    entries: list[dict[str, Any]],
    leader_commit: int,
) -> Message:
    """Leader to follower or read replica: new entries, or a heartbeat when entries is empty."""
    body = {
        "leader_id": leader_id,
        "prev_log_index": prev_log_index,
        "prev_log_term": prev_log_term,
        "entries": entries,
        "leader_commit": leader_commit,
    }
    return _message(APPEND_ENTRIES, sender, body, term=term)


def append_reply(
    sender: str, term: int, success: bool, match_index: int, role: str, last_applied: int
) -> Message:
    """Answer to AppendEntries."""
    body = {
        "success": success,
        "match_index": match_index,
        "role": role,
        "last_applied": last_applied,
    }
    return _message(APPEND_REPLY, sender, body, term=term)


def request_vote(
    sender: str, term: int, candidate_id: str, last_log_index: int, last_log_term: int
) -> Message:
    """Candidate asks a voter for its vote in term."""
    body = {
        "candidate_id": candidate_id,
        "last_log_index": last_log_index,
        "last_log_term": last_log_term,
    }
    return _message(REQUEST_VOTE, sender, body, term=term)


def vote_reply(sender: str, term: int, granted: bool) -> Message:
    """Answer to RequestVote."""
    return _message(VOTE_REPLY, sender, {"granted": granted}, term=term)


def join(sender: str, term: int, node_id: str, address: str, last_log_index: int) -> Message:
    """Read replica asks the leader to start sending it AppendEntries."""
    body = {"node_id": node_id, "address": address, "last_log_index": last_log_index}
    return _message(JOIN, sender, body, term=term)


def join_ack(sender: str, term: int, leader_id: str, commit_index: int) -> Message:
    """Leader accepts a JOIN."""
    body = {"leader_id": leader_id, "commit_index": commit_index}
    return _message(JOIN_ACK, sender, body, term=term)


# Log entries


def log_entry(index: int, term: int, cmd: str, **fields: Any) -> dict[str, Any]:
    """A log entry: index, term, cmd, and the fields of that command."""
    return {"index": index, "term": term, "cmd": cmd, **fields}


# Validation


def _has_type(value: Any, expected: type) -> bool:
    # bool is a subclass of int in Python, but true/false is not a valid count or index.
    if expected is int and isinstance(value, bool):
        return False
    return isinstance(value, expected)


def _check_fields(data: dict[str, Any], fields: dict[str, type], where: str) -> None:
    for name, expected in fields.items():
        if name not in data:
            raise ValueError(f"{where}: missing field {name!r}")
        if not _has_type(data[name], expected):
            raise ValueError(
                f"{where}: field {name!r} should be {expected.__name__}, "
                f"got {type(data[name]).__name__}"
            )


def _check_voters(voters: list[Any], where: str) -> None:
    for voter in voters:
        if not isinstance(voter, dict):
            raise ValueError(f"{where}: each voter should be an object, got {voter!r}")
        _check_fields(voter, {"node_id": str, "address": str}, f"{where} voter")


def _check_qty(data: dict[str, Any], where: str) -> None:
    # A zero or negative qty would let BUY add stock and ADD_STOCK remove it.
    if data["qty"] < 1:
        raise ValueError(f"{where}: qty must be at least 1, got {data['qty']}")


def validate(msg: Any) -> None:
    """Raise ValueError if msg is not a well-formed message of a known type."""
    if not isinstance(msg, dict):
        raise ValueError(f"message should be a JSON object, got {type(msg).__name__}")
    msg_type = msg.get("type")
    if not isinstance(msg_type, str) or msg_type not in REQUIRED_FIELDS:
        raise ValueError(f"unknown message type {msg_type!r}")

    _check_fields(msg, {"from": str, "body": dict}, msg_type)
    if msg_type in RAFT_TYPES:
        _check_fields(msg, {"term": int}, msg_type)
        if msg["term"] < 0:
            raise ValueError(f"{msg_type}: term must not be negative, got {msg['term']}")
    if "req_id" in msg and not isinstance(msg["req_id"], str):
        raise ValueError(f"{msg_type}: field 'req_id' should be str")

    body = msg["body"]
    _check_fields(body, REQUIRED_FIELDS[msg_type], msg_type)
    if msg_type in (BUY, ADD_STOCK):
        _check_qty(body, msg_type)
    if msg_type == APPEND_ENTRIES:
        for entry in body["entries"]:
            validate_entry(entry)
    if msg_type == CONFIG_REPLY:
        _check_voters(body["voters"], msg_type)


def validate_entry(entry: Any) -> None:
    """Raise ValueError if entry is not a well-formed log entry."""
    if not isinstance(entry, dict):
        raise ValueError(f"log entry should be a JSON object, got {type(entry).__name__}")
    cmd = entry.get("cmd")
    if not isinstance(cmd, str) or cmd not in ENTRY_FIELDS:
        raise ValueError(f"unknown log entry command {cmd!r}")

    where = f"{cmd} entry"
    _check_fields(entry, {"index": int, "term": int}, where)
    if entry["index"] < 1:
        raise ValueError(f"{where}: index must be at least 1, got {entry['index']}")
    if entry["term"] < 1:
        raise ValueError(f"{where}: term must be at least 1, got {entry['term']}")
    _check_fields(entry, ENTRY_FIELDS[cmd], where)
    if cmd in (CMD_BUY, CMD_ADD_STOCK):
        _check_qty(entry, where)
    if cmd == CMD_CONFIG:
        _check_voters(entry["voters"], where)


# Encoding


def encode(msg: Message) -> bytes:
    """Validate msg and encode it as one line of UTF-8 JSON ending in a newline."""
    validate(msg)
    # json.dumps escapes newlines inside strings, so the output is always a single line.
    return (json.dumps(msg, separators=(",", ":")) + "\n").encode("utf-8")


def decode(line: bytes | str) -> Message:
    """Parse one line of JSON into a message and validate it."""
    try:
        msg = json.loads(line)
    except ValueError as error:  # JSONDecodeError and UnicodeDecodeError
        raise ValueError(f"message is not valid JSON: {error}") from error
    validate(msg)
    return msg
