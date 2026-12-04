"""Tests for gdis.messages: constructors, validation and line encoding."""

import copy

import pytest

from gdis import messages as m

VOTERS = [
    {"node_id": "n1", "address": "127.0.0.1:7001"},
    {"node_id": "n2", "address": "127.0.0.1:7002"},
    {"node_id": "n3", "address": "127.0.0.1:7003"},
]

ENTRIES = [
    m.log_entry(1, 1, m.CMD_NOOP),
    m.log_entry(2, 1, m.CMD_CONFIG, voters=VOTERS),
    m.log_entry(3, 2, m.CMD_ADD_STOCK, request_id="s-1", sku="A-100", qty=10),
    m.log_entry(4, 2, m.CMD_BUY, order_id="o-5501", sku="A-100", qty=2),
    m.log_entry(5, 2, m.CMD_CANCEL, order_id="o-5501"),
]

# One example of every message type.
SAMPLES = [
    m.buy("client-3", "o-5501", "A-100", 2, req_id="r-17"),
    m.buy_reply("n1", "o-5501", m.STATUS_OK, False, 42, req_id="r-17"),
    m.cancel("client-3", "o-5501", req_id="r-18"),
    m.cancel_reply("n1", "o-5501", m.STATUS_ALREADY_CANCELLED, req_id="r-18"),
    m.add_stock("client-3", "s-1", "A-100", 10),
    m.add_stock_reply("n1", "s-1", m.STATUS_OK, True, 3),
    m.get("client-3", "A-100"),
    m.get_reply("r1", "A-100", 8, 41, m.ROLE_READ_REPLICA),
    m.status_query("cli"),
    m.redirect("n2", "", ""),
    m.add_voter("cli", "n4", "127.0.0.1:7004"),
    m.remove_voter("cli", "n3"),
    m.config_reply("n1", m.STATUS_OK, VOTERS),
    m.append_entries("n1", 4, "n1", 41, 4, ENTRIES, 41),
    m.append_reply("n2", 4, True, 46, m.ROLE_FOLLOWER, 41),
    m.request_vote("n3", 5, "n3", 46, 4),
    m.vote_reply("n1", 5, True),
    m.status("n1", "n1", m.ROLE_LEADER, 4, "n1", 46, 46),
    m.join("r1", 4, "r1", "127.0.0.1:7101", 0),
    m.join_ack("n1", 4, "n1", 46),
]

RAFT_SAMPLES = [msg for msg in SAMPLES if msg["type"] in m.RAFT_TYPES]


def sample(msg_type: str) -> dict:
    """A fresh copy of the sample of one type, safe to modify."""
    for msg in SAMPLES:
        if msg["type"] == msg_type:
            return copy.deepcopy(msg)
    raise KeyError(msg_type)


def test_samples_cover_every_message_type() -> None:
    assert sorted(msg["type"] for msg in SAMPLES) == sorted(m.REQUIRED_FIELDS)


@pytest.mark.parametrize("msg", SAMPLES, ids=lambda msg: msg["type"])
def test_round_trip(msg: dict) -> None:
    assert m.decode(m.encode(msg)) == msg


@pytest.mark.parametrize("msg", SAMPLES, ids=lambda msg: msg["type"])
def test_encode_gives_exactly_one_line(msg: dict) -> None:
    data = m.encode(msg)
    assert data.endswith(b"\n")
    assert data.count(b"\n") == 1


def test_newline_inside_a_string_stays_on_one_line() -> None:
    msg = m.buy("client-3", "o-1", "A\n100", 1)
    data = m.encode(msg)
    assert data.count(b"\n") == 1
    assert m.decode(data) == msg


def test_decode_accepts_str() -> None:
    line = '{"type": "GET", "from": "client-1", "body": {"sku": "A-100"}}\n'
    assert m.decode(line) == m.get("client-1", "A-100")


def test_raft_constructors_put_term_at_top_level() -> None:
    msg = m.append_entries("n1", 4, "n1", 0, 0, [], 0)
    assert msg["term"] == 4
    assert "term" not in msg["body"]


def test_req_id_is_left_out_when_not_given() -> None:
    assert "req_id" not in m.get("client-1", "A-100")
    assert m.get("client-1", "A-100", req_id="r-1")["req_id"] == "r-1"


def test_validate_rejects_missing_field() -> None:
    msg = sample(m.BUY)
    del msg["body"]["qty"]
    with pytest.raises(ValueError, match="BUY: missing field 'qty'"):
        m.validate(msg)


def test_validate_rejects_wrong_type() -> None:
    msg = sample(m.BUY)
    msg["body"]["qty"] = "2"
    with pytest.raises(ValueError, match="BUY: field 'qty' should be int, got str"):
        m.validate(msg)


def test_validate_rejects_bool_where_int_expected() -> None:
    msg = sample(m.BUY)
    msg["body"]["qty"] = True
    with pytest.raises(ValueError, match="'qty' should be int, got bool"):
        m.validate(msg)


def test_validate_rejects_unknown_type() -> None:
    with pytest.raises(ValueError, match="unknown message type 'SELL'"):
        m.validate({"type": "SELL", "from": "client-1", "body": {}})


def test_validate_rejects_missing_type() -> None:
    with pytest.raises(ValueError, match="unknown message type None"):
        m.validate({"from": "client-1", "body": {}})


@pytest.mark.parametrize("msg", RAFT_SAMPLES, ids=lambda msg: msg["type"])
def test_validate_rejects_raft_message_without_term(msg: dict) -> None:
    msg = copy.deepcopy(msg)
    del msg["term"]
    with pytest.raises(ValueError, match=f"{msg['type']}: missing field 'term'"):
        m.validate(msg)


def test_validate_rejects_missing_sender() -> None:
    msg = sample(m.GET)
    del msg["from"]
    with pytest.raises(ValueError, match="GET: missing field 'from'"):
        m.validate(msg)


def test_validate_rejects_bad_entry_inside_append_entries() -> None:
    msg = sample(m.APPEND_ENTRIES)
    del msg["body"]["entries"][3]["sku"]
    with pytest.raises(ValueError, match="BUY entry: missing field 'sku'"):
        m.validate(msg)


def test_validate_rejects_bad_voter_in_config_reply() -> None:
    msg = sample(m.CONFIG_REPLY)
    msg["body"]["voters"] = ["n1", "n2", "n3"]
    with pytest.raises(ValueError, match="CONFIG_REPLY: each voter should be an object"):
        m.validate(msg)


def test_decode_rejects_invalid_json() -> None:
    with pytest.raises(ValueError, match="not valid JSON"):
        m.decode(b'{"type": "GET", \n')


def test_decode_validates() -> None:
    with pytest.raises(ValueError, match="GET: missing field 'sku'"):
        m.decode(b'{"type": "GET", "from": "client-1", "body": {}}\n')


@pytest.mark.parametrize("entry", ENTRIES, ids=lambda entry: entry["cmd"])
def test_validate_entry_accepts_every_command(entry: dict) -> None:
    m.validate_entry(entry)


def test_entries_cover_every_command() -> None:
    assert sorted(entry["cmd"] for entry in ENTRIES) == sorted(m.ENTRY_FIELDS)


def test_validate_entry_rejects_unknown_command() -> None:
    with pytest.raises(ValueError, match="unknown log entry command 'SELL'"):
        m.validate_entry(m.log_entry(1, 1, "SELL"))


def test_validate_entry_rejects_missing_field() -> None:
    with pytest.raises(ValueError, match="CANCEL entry: missing field 'order_id'"):
        m.validate_entry(m.log_entry(1, 1, m.CMD_CANCEL))


def test_validate_entry_rejects_index_zero() -> None:
    with pytest.raises(ValueError, match="index must be at least 1"):
        m.validate_entry(m.log_entry(0, 1, m.CMD_NOOP))


@pytest.mark.parametrize("qty", [0, -5])
def test_validate_rejects_buy_without_positive_qty(qty: int) -> None:
    with pytest.raises(ValueError, match=f"BUY: qty must be at least 1, got {qty}"):
        m.validate(m.buy("client-1", "o-1", "A-100", qty))


@pytest.mark.parametrize("qty", [0, -5])
def test_validate_rejects_add_stock_without_positive_qty(qty: int) -> None:
    with pytest.raises(ValueError, match=f"ADD_STOCK: qty must be at least 1, got {qty}"):
        m.validate(m.add_stock("client-1", "s-1", "A-100", qty))


def test_validate_entry_rejects_buy_without_positive_qty() -> None:
    entry = m.log_entry(1, 1, m.CMD_BUY, order_id="o-1", sku="A-100", qty=-5)
    with pytest.raises(ValueError, match="BUY entry: qty must be at least 1, got -5"):
        m.validate_entry(entry)


def test_append_entries_with_negative_qty_is_rejected() -> None:
    entry = m.log_entry(1, 1, m.CMD_ADD_STOCK, request_id="s-1", sku="A-100", qty=-1)
    msg = m.append_entries("n1", 1, "n1", 0, 0, [entry], 0)
    with pytest.raises(ValueError, match="ADD_STOCK entry: qty must be at least 1"):
        m.validate(msg)


def test_status_carries_term_in_body_only() -> None:
    msg = m.status("n1", "n1", m.ROLE_FOLLOWER, 7, "n2", 10, 9)
    assert msg["body"]["term"] == 7
    assert "term" not in msg
    del msg["body"]["term"]
    with pytest.raises(ValueError, match="STATUS: missing field 'term'"):
        m.validate(msg)
