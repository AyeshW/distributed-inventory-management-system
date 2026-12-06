"""End-to-end test of node.py with StubRaft and a read replica over local TCP.

Every reply is read with messages.decode, so a reply that does not follow the agreed
message format fails the test.
"""

import asyncio
import json
import socket
from pathlib import Path

from gdis import messages
from gdis.config import ClusterConfig, parse_config
from gdis.node import build
from gdis.read_replica import ReadReplica
from gdis.state_machine import StateMachine
from gdis.stub_raft import StubRaft


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def local_cluster() -> ClusterConfig:
    """Voters n1, n2, n3 and read replica r1 on free local ports; only n1 and r1 are started."""
    roles = {"n1": "voter", "n2": "voter", "n3": "voter", "r1": "read_replica"}
    return parse_config({
        "cluster": "test",
        "timing": {"heartbeat_ms": 300, "election_timeout_ms": [1500, 3000], "tick_ms": 50},
        "network": {"inject": False, "one_way_delay_ms": {}, "drop_rate": 0.0},
        "nodes": [
            {"node_id": node_id, "host": "127.0.0.1", "port": free_port(), "region": "eu",
             "initial_role": role, "data_dir": "unused"}
            for node_id, role in roles.items()
        ],
    })


async def request(cfg: ClusterConfig, node_id: str, msg: dict) -> dict:
    node = cfg.node(node_id)
    reader, writer = await asyncio.open_connection(node.host, node.port)
    writer.write(messages.encode(msg))
    await writer.drain()
    line = await asyncio.wait_for(reader.readline(), 5.0)
    writer.close()
    await writer.wait_closed()
    return messages.decode(line)


async def wait_for_stock(cfg: ClusterConfig, node_id: str, sku: str, stock: int) -> dict:
    """Ask node_id for sku until it reports the expected stock, for up to 5 seconds."""
    for _ in range(100):
        reply = await request(cfg, node_id, messages.get("client-1", sku))
        if reply["body"]["stock"] == stock:
            return reply
        await asyncio.sleep(0.05)
    raise AssertionError(f"{node_id} never reported stock {stock} for {sku}: {reply}")


async def run_scenario(tmp_path: Path) -> None:
    cfg = local_cluster()
    leader = build("n1", cfg, str(tmp_path / "n1"), StubRaft, StateMachine(), fsync=False,
                   log_dir=str(tmp_path / "logs"))
    replica = build("r1", cfg, str(tmp_path / "r1"), ReadReplica, StateMachine(), fsync=False,
                    log_dir=str(tmp_path / "logs"))
    await leader.start()
    await replica.start()
    try:
        reply = await request(cfg, "n1", messages.add_stock("client-1", "s-1", "A-100", 10, req_id="r-1"))
        assert reply["type"] == messages.ADD_STOCK_REPLY
        assert reply["req_id"] == "r-1"
        assert reply["body"]["status"] == messages.STATUS_OK
        assert reply["body"]["log_index"] == 1

        reply = await request(cfg, "n1", messages.buy("client-1", "o-1", "A-100", 3, req_id="r-2"))
        assert reply["type"] == messages.BUY_REPLY
        assert reply["req_id"] == "r-2"
        assert reply["body"]["order_id"] == "o-1"
        assert reply["body"]["status"] == messages.STATUS_OK

        reply = await request(cfg, "n1", messages.buy("client-1", "o-2", "A-100", 50))
        assert reply["body"]["status"] == messages.STATUS_OUT_OF_STOCK

        reply = await request(cfg, "n1", messages.get("client-1", "A-100", req_id="r-3"))
        assert reply["req_id"] == "r-3"
        assert reply["body"]["stock"] == 7
        assert reply["body"]["role"] == messages.ROLE_LEADER

        reply = await request(cfg, "n1", messages.get("client-1", "NO-SUCH-SKU"))
        assert reply["body"]["stock"] == 0

        reply = await request(cfg, "n1", messages.status_query("cli", req_id="r-4"))
        assert reply["type"] == messages.STATUS
        assert reply["req_id"] == "r-4"
        assert reply["body"]["node_id"] == "n1"
        assert reply["body"]["term"] == 1
        assert reply["body"]["leader_id"] == "n1"
        assert reply["body"]["commit_index"] == 3

        # The replica joins n1, copies the log and answers GET from its own state.
        reply = await wait_for_stock(cfg, "r1", "A-100", 7)
        assert reply["body"]["role"] == messages.ROLE_READ_REPLICA
        assert reply["body"]["last_applied"] == 3

        reply = await request(cfg, "r1", messages.buy("client-1", "o-3", "A-100", 1, req_id="r-5"))
        assert reply["type"] == messages.REDIRECT
        assert reply["req_id"] == "r-5"
        assert reply["body"] == {"leader_id": "n1", "leader_addr": cfg.address("n1")}
    finally:
        await replica.stop()
        await leader.stop()


def test_stub_leader_and_read_replica_end_to_end(tmp_path: Path) -> None:
    asyncio.run(run_scenario(tmp_path))


def test_reply_has_no_req_id_when_request_has_none(tmp_path: Path) -> None:
    async def scenario() -> None:
        cfg = local_cluster()
        node = build("n1", cfg, str(tmp_path / "n1"), StubRaft, StateMachine(), fsync=False,
                     log_dir=str(tmp_path / "logs"))
        await node.start()
        try:
            reply = await request(cfg, "n1", messages.get("client-1", "A-100"))
            assert "req_id" not in reply
        finally:
            await node.stop()

    asyncio.run(scenario())


BAD_LINES = [
    b"not json\n",
    b'{"type": "GET", "from": "client-1"}\n',
    b'{"type": "BUY", "from": "client-1", "body": {"order_id": "o-1", "sku": "A-100", "qty": "2"}}\n',
    b'{"type": "BUY", "from": "client-1", "body": {"order_id": "o-2", "sku": "A-100", "qty": -5}}\n',
    b'{"type": "ADD_STOCK", "from": "client-1", "body": {"request_id": "s-9", "sku": "A-100", "qty": 0}}\n',
]


async def run_bad_messages(tmp_path: Path) -> None:
    cfg = local_cluster()
    node = build("n1", cfg, str(tmp_path / "n1"), StubRaft, StateMachine(), fsync=False,
                 log_dir=str(tmp_path / "logs"))
    await node.start()
    try:
        await request(cfg, "n1", messages.add_stock("client-1", "s-1", "A-100", 10))
        # The bad lines and a good GET share one connection: the node must skip the bad
        # lines without closing it, and answer the GET.
        address = cfg.node("n1")
        reader, writer = await asyncio.open_connection(address.host, address.port)
        writer.write(b"".join(BAD_LINES) + messages.encode(messages.get("client-1", "A-100")))
        await writer.drain()
        reply = messages.decode(await asyncio.wait_for(reader.readline(), 5.0))
        writer.close()
        await writer.wait_closed()
        assert reply["type"] == messages.GET_REPLY
        assert reply["body"]["stock"] == 10
    finally:
        await node.stop()


def test_bad_messages_are_dropped_and_never_reach_the_log(tmp_path: Path) -> None:
    asyncio.run(run_bad_messages(tmp_path))

    log = (tmp_path / "n1" / "log.jsonl").read_text().splitlines()
    assert [json.loads(line)["cmd"] for line in log] == [messages.CMD_ADD_STOCK]
    events = [json.loads(line) for line in (tmp_path / "logs" / "n1.log").read_text().splitlines()]
    assert sum(event["event"] == "bad_message" for event in events) == len(BAD_LINES)

    # Before validation, the BUY with qty "2" was saved and broke every restart.
    restarted = StateMachine()
    build("n1", local_cluster(), str(tmp_path / "n1"), StubRaft, restarted, fsync=False,
          log_dir=str(tmp_path / "logs"))
    assert restarted.get("A-100") == 10
