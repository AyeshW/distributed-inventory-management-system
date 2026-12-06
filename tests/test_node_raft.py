"""End-to-end tests of node.py with RaftCore: several nodes in one process over local TCP.

test_node_stub.py covers node.py with StubRaft. Every reply is read with messages.decode, so
a reply that does not follow the agreed message format fails the test. Timing is shorter
than in the real config so elections take well under a second.
"""

import asyncio
import json
import socket
from pathlib import Path
from typing import Any

from gdis import messages
from gdis.config import ClusterConfig, parse_config
from gdis.node import Node, build
from gdis.raft import RaftCore
from gdis.state_machine import StateMachine

VOTERS = ["n1", "n2", "n3"]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def local_cluster() -> ClusterConfig:
    """Voters n1-n3, spare n4 and read replica r1 on free local ports."""
    roles = {"n1": "voter", "n2": "voter", "n3": "voter", "n4": "spare", "r1": "read_replica"}
    return parse_config({
        "cluster": "test",
        "timing": {"heartbeat_ms": 50, "election_timeout_ms": [300, 600], "tick_ms": 10},
        "network": {"inject": False, "one_way_delay_ms": {}, "drop_rate": 0.0},
        "nodes": [
            {"node_id": node_id, "host": "127.0.0.1", "port": free_port(), "region": "eu",
             "initial_role": role, "data_dir": "unused"}
            for node_id, role in roles.items()
        ],
    })


def make_node(cfg: ClusterConfig, node_id: str, tmp_path: Path) -> Node:
    return build(node_id, cfg, str(tmp_path / node_id), RaftCore, StateMachine(), fsync=False,
                 log_dir=str(tmp_path / "logs"))


async def start_nodes(cfg: ClusterConfig, tmp_path: Path, node_ids: list[str]) -> dict[str, Node]:
    nodes = {node_id: make_node(cfg, node_id, tmp_path) for node_id in node_ids}
    for node in nodes.values():
        await node.start()
    return nodes


async def stop_nodes(nodes: dict[str, Node]) -> None:
    for node in nodes.values():
        await node.stop()


async def request(cfg: ClusterConfig, node_id: str, msg: dict) -> dict:
    node = cfg.node(node_id)
    reader, writer = await asyncio.open_connection(node.host, node.port)
    writer.write(messages.encode(msg))
    await writer.drain()
    line = await asyncio.wait_for(reader.readline(), 5.0)
    writer.close()
    await writer.wait_closed()
    return messages.decode(line)


async def wait_until(condition: Any, what: str, timeout: float = 5.0) -> None:
    for _ in range(int(timeout / 0.02)):
        if condition():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"timed out waiting for {what}")


async def wait_for_leader(nodes: dict[str, Node]) -> str:
    """Wait until exactly one node leads and every voter follows it; return its id."""
    def settled() -> bool:
        leaders = [node_id for node_id, node in nodes.items() if node.core.role == messages.ROLE_LEADER]
        return len(leaders) == 1 and all(node.core.leader_id == leaders[0] for node in nodes.values()
                                         if node.core.role == messages.ROLE_FOLLOWER)
    await wait_until(settled, "a leader")
    return next(node_id for node_id, node in nodes.items() if node.core.role == messages.ROLE_LEADER)


async def wait_for_stock(cfg: ClusterConfig, node_id: str, sku: str, stock: int) -> dict:
    """Ask node_id for sku until it reports the expected stock, for up to 5 seconds."""
    for _ in range(100):
        reply = await request(cfg, node_id, messages.get("client-1", sku))
        if reply["body"]["stock"] == stock:
            return reply
        await asyncio.sleep(0.05)
    raise AssertionError(f"{node_id} never reported stock {stock} for {sku}: {reply}")


def read_events(tmp_path: Path, node_id: str) -> list[dict]:
    return [json.loads(line) for line in (tmp_path / "logs" / f"{node_id}.log").read_text().splitlines()]


async def run_scenario(tmp_path: Path) -> None:
    cfg = local_cluster()
    nodes = await start_nodes(cfg, tmp_path, VOTERS + ["r1"])
    try:
        leader = await wait_for_leader(nodes)
        follower = next(node_id for node_id in VOTERS if node_id != leader)

        reply = await request(cfg, leader, messages.add_stock("client-1", "s-1", "A-100", 10, req_id="r-1"))
        assert reply["type"] == messages.ADD_STOCK_REPLY
        assert reply["req_id"] == "r-1"
        assert reply["body"]["status"] == messages.STATUS_OK
        assert reply["body"]["log_index"] == nodes[leader].core.last_log_index()

        reply = await request(cfg, leader, messages.buy("client-1", "o-1", "A-100", 3, req_id="r-2"))
        assert reply["type"] == messages.BUY_REPLY
        assert reply["req_id"] == "r-2"
        assert reply["body"]["order_id"] == "o-1"
        assert reply["body"]["status"] == messages.STATUS_OK and reply["body"]["duplicate"] is False

        reply = await request(cfg, leader, messages.buy("client-1", "o-1", "A-100", 3))
        assert reply["body"]["status"] == messages.STATUS_OK and reply["body"]["duplicate"] is True

        reply = await request(cfg, leader, messages.buy("client-1", "o-2", "A-100", 50))
        assert reply["body"]["status"] == messages.STATUS_OUT_OF_STOCK

        reply = await request(cfg, leader, messages.cancel("client-1", "o-9", req_id="r-6"))
        assert reply["type"] == messages.CANCEL_REPLY and reply["body"]["status"] == messages.STATUS_NOT_FOUND

        reply = await request(cfg, leader, messages.get("client-1", "A-100", req_id="r-3"))
        assert reply["req_id"] == "r-3"
        assert reply["body"]["stock"] == 7
        assert reply["body"]["role"] == messages.ROLE_LEADER

        reply = await request(cfg, leader, messages.get("client-1", "NO-SUCH-SKU"))
        assert reply["body"]["stock"] == 0

        reply = await request(cfg, leader, messages.status_query("cli", req_id="r-4"))
        assert reply["type"] == messages.STATUS
        assert reply["req_id"] == "r-4"
        assert reply["body"]["node_id"] == leader
        assert reply["body"]["term"] == nodes[leader].core.current_term >= 1
        assert reply["body"]["leader_id"] == leader
        assert reply["body"]["commit_index"] == reply["body"]["last_applied"] == nodes[leader].core.last_log_index()

        reply = await request(cfg, follower, messages.buy("client-1", "o-3", "A-100", 1, req_id="r-7"))
        assert reply["type"] == messages.REDIRECT and reply["req_id"] == "r-7"
        assert reply["body"] == {"leader_id": leader, "leader_addr": cfg.address(leader)}

        # The read replica joins the leader, copies the log and answers GET from its own state.
        reply = await wait_for_stock(cfg, "r1", "A-100", 7)
        assert reply["body"]["role"] == messages.ROLE_READ_REPLICA
        assert reply["body"]["last_applied"] == nodes[leader].core.commit_index

        reply = await request(cfg, "r1", messages.buy("client-1", "o-3", "A-100", 1, req_id="r-5"))
        assert reply["type"] == messages.REDIRECT
        assert reply["req_id"] == "r-5"
        assert reply["body"] == {"leader_id": leader, "leader_addr": cfg.address(leader)}
    finally:
        await stop_nodes(nodes)

    # RaftCore's events reach the event log with the node's role, term and index, and the
    # read replica applies every entry once, in order.
    events = read_events(tmp_path, "r1")
    appended = [event for event in events if event["event"] == "appended"]
    assert appended and all({"node", "role", "term", "index", "entry_index"} <= event.keys() for event in appended)
    applied = [event["entry_index"] for event in events if event["event"] == "apply"]
    assert applied == list(range(1, len(applied) + 1)) and len(applied) == len(appended)


def test_three_voters_and_a_read_replica_end_to_end(tmp_path: Path) -> None:
    asyncio.run(run_scenario(tmp_path))


def test_reply_has_no_req_id_when_request_has_none(tmp_path: Path) -> None:
    async def scenario() -> None:
        cfg = local_cluster()
        nodes = await start_nodes(cfg, tmp_path, ["n1"])
        try:
            reply = await request(cfg, "n1", messages.get("client-1", "A-100"))
            assert "req_id" not in reply
        finally:
            await stop_nodes(nodes)

    asyncio.run(scenario())


BAD_LINES = [
    b"not json\n",
    b'{"type": "GET", "from": "client-1"}\n',
    b'{"type": "BUY", "from": "client-1", "body": {"order_id": "o-1", "sku": "A-100", "qty": "2"}}\n',
    b'{"type": "BUY", "from": "client-1", "body": {"order_id": "o-2", "sku": "A-100", "qty": -5}}\n',
    b'{"type": "ADD_STOCK", "from": "client-1", "body": {"request_id": "s-9", "sku": "A-100", "qty": 0}}\n',
]


async def run_bad_messages(cfg: ClusterConfig, tmp_path: Path) -> str:
    nodes = await start_nodes(cfg, tmp_path, VOTERS)
    try:
        leader = await wait_for_leader(nodes)
        await request(cfg, leader, messages.add_stock("client-1", "s-1", "A-100", 10))
        # The bad lines and a good GET share one connection: the node must skip the bad
        # lines without closing it, and answer the GET.
        address = cfg.node(leader)
        reader, writer = await asyncio.open_connection(address.host, address.port)
        writer.write(b"".join(BAD_LINES) + messages.encode(messages.get("client-1", "A-100")))
        await writer.drain()
        reply = messages.decode(await asyncio.wait_for(reader.readline(), 5.0))
        writer.close()
        await writer.wait_closed()
        assert reply["type"] == messages.GET_REPLY
        assert reply["body"]["stock"] == 10
        return leader
    finally:
        await stop_nodes(nodes)


def test_bad_messages_are_dropped_and_never_reach_the_log(tmp_path: Path) -> None:
    cfg = local_cluster()
    leader = asyncio.run(run_bad_messages(cfg, tmp_path))

    log = [json.loads(line) for line in (tmp_path / leader / "log.jsonl").read_text().splitlines()]
    assert [entry["cmd"] for entry in log if entry["cmd"] != messages.CMD_NOOP] == [messages.CMD_ADD_STOCK]
    events = read_events(tmp_path, leader)
    assert sum(event["event"] == "bad_message" for event in events) == len(BAD_LINES)

    # Every saved entry is valid, so a restart loads the log without errors.
    restarted = make_node(cfg, leader, tmp_path)
    assert [entry["cmd"] for entry in restarted.core.log] == [entry["cmd"] for entry in log]
    for entry in restarted.core.log:
        messages.validate_entry(entry)


async def run_voter_changes(tmp_path: Path) -> None:
    cfg = local_cluster()
    nodes = await start_nodes(cfg, tmp_path, VOTERS + ["n4"])
    try:
        leader = await wait_for_leader(nodes)
        follower = next(node_id for node_id in VOTERS if node_id != leader)

        reply = await request(cfg, leader, messages.remove_voter("cli", "n2", req_id="c-1"))
        assert reply["type"] == messages.CONFIG_REPLY and reply["req_id"] == "c-1"
        assert reply["body"]["status"] == messages.STATUS_TOO_FEW_VOTERS
        assert [voter["node_id"] for voter in reply["body"]["voters"]] == VOTERS

        reply = await request(cfg, leader, messages.add_voter("cli", "n2", cfg.address("n2")))
        assert reply["body"]["status"] == messages.STATUS_ALREADY_VOTER

        reply = await request(cfg, follower, messages.add_voter("cli", "n4", cfg.address("n4"), req_id="c-2"))
        assert reply["type"] == messages.REDIRECT and reply["body"]["leader_id"] == leader

        # The spare runs as a read replica and JOINs the leader by itself.
        assert nodes["n4"].core.role == messages.ROLE_READ_REPLICA
        await wait_until(lambda: "n4" in nodes[leader].core.match_index, "n4 to join")
        await request(cfg, leader, messages.add_stock("client-1", "s-1", "A-100", 5))
        await wait_for_stock(cfg, "n4", "A-100", 5)

        reply = await request(cfg, leader, messages.add_voter("cli", "n4", cfg.address("n4"), req_id="c-3"))
        assert reply["type"] == messages.CONFIG_REPLY and reply["req_id"] == "c-3"
        assert reply["body"]["status"] == messages.STATUS_OK
        assert reply["body"]["voters"] == [{"node_id": node_id, "address": cfg.address(node_id)}
                                           for node_id in VOTERS + ["n4"]]
        await wait_until(lambda: nodes["n4"].core.role == messages.ROLE_FOLLOWER, "n4 to become a follower")
        assert all(node.core.voters == VOTERS + ["n4"] for node in nodes.values())

        reply = await request(cfg, leader, messages.add_stock("client-1", "s-2", "A-100", 1))
        assert reply["body"]["status"] == messages.STATUS_OK
        # node.py notices a role change on its next tick and logs it then.
        await wait_until(lambda: any(event["event"] == "role_change" and event["new"] == messages.ROLE_FOLLOWER
                                     for event in read_events(tmp_path, "n4")), "n4's role change in its log")
    finally:
        await stop_nodes(nodes)
    role_changes = [event for event in read_events(tmp_path, "n4") if event["event"] == "role_change"]
    assert [(event["old"], event["new"]) for event in role_changes] == \
        [(None, messages.ROLE_READ_REPLICA), (messages.ROLE_READ_REPLICA, messages.ROLE_FOLLOWER)]


def test_spare_joins_and_becomes_a_voter_through_add_voter(tmp_path: Path) -> None:
    asyncio.run(run_voter_changes(tmp_path))


async def run_leader_failure(tmp_path: Path) -> None:
    cfg = local_cluster()
    nodes = await start_nodes(cfg, tmp_path, VOTERS + ["r1"])
    try:
        old_leader = await wait_for_leader(nodes)
        await request(cfg, old_leader, messages.add_stock("client-1", "s-1", "A-100", 10))
        await wait_for_stock(cfg, "r1", "A-100", 10)

        await nodes.pop(old_leader).stop()
        new_leader = await wait_for_leader(nodes)
        assert new_leader != old_leader

        reply = await request(cfg, new_leader, messages.buy("client-1", "o-1", "A-100", 4))
        assert reply["body"]["status"] == messages.STATUS_OK
        # The new leader does not know r1 until r1 sends JOIN again.
        await wait_for_stock(cfg, "r1", "A-100", 6)
    finally:
        await stop_nodes(nodes)


def test_new_leader_takes_writes_and_the_read_replica_joins_it(tmp_path: Path) -> None:
    asyncio.run(run_leader_failure(tmp_path))


def test_request_whose_index_got_another_leaders_entry_is_redirected(tmp_path: Path) -> None:
    async def scenario() -> None:
        node = make_node(local_cluster(), "n1", tmp_path)
        loop = asyncio.get_running_loop()
        replaced, kept = loop.create_future(), loop.create_future()
        node.pending[1] = (2, replaced)
        node.pending[2] = (3, kept)
        # A later leader (term 3) wrote index 1; index 2 holds the entry proposed in term 3.
        node.apply(messages.log_entry(1, 3, messages.CMD_NOOP))
        node.apply(messages.log_entry(2, 3, messages.CMD_ADD_STOCK, request_id="s-1", sku="A-100", qty=1))
        assert replaced.result() is None
        assert kept.result()["status"] == messages.STATUS_OK
        assert node.pending == {}

    asyncio.run(scenario())


def test_read_replica_sends_join_at_once_then_only_without_a_leader(tmp_path: Path) -> None:
    cfg = local_cluster()
    node = make_node(cfg, "r1", tmp_path)
    assert node.core.role == messages.ROLE_READ_REPLICA
    joins = node.join_messages(0.0)
    assert sorted(dest for dest, _ in joins) == VOTERS
    assert all(msg["type"] == messages.JOIN and msg["body"]["address"] == cfg.address("r1") for _, msg in joins)
    assert node.join_messages(0.3) == []
    assert len(node.join_messages(0.6)) == 3
    # A leader is sending AppendEntries: no JOIN until it has been silent for a timeout.
    node.last_contact = 1.0
    assert node.join_messages(1.5) == []
    assert len(node.join_messages(1.6)) == 3


def test_voters_never_send_join(tmp_path: Path) -> None:
    node = make_node(local_cluster(), "n1", tmp_path)
    assert node.join_messages(0.0) == []
