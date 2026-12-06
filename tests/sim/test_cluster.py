"""Tests for the simulated cluster, MemoryStorage and the RaftCore skeleton."""

import random
import time
from typing import Any

import pytest

from gdis import messages
from gdis.raft import RaftCore
from tests.sim.cluster import EchoNode, SimCluster, format_record
from tests.sim.memory_storage import MemoryStorage

NODES = ["n1", "n2", "n3"]


def echo_cluster(seed: int = 1, ping_interval: float | None = None) -> SimCluster:
    return SimCluster(NODES, seed,
                      lambda node_id, storage, rng: EchoNode(node_id, NODES, storage, rng, ping_interval))


def ping(seq: int = 1) -> dict[str, Any]:
    return {"type": "PING", "from": "n1", "body": {"seq": seq}}


def received_types(cluster: SimCluster, node_id: str) -> list[str]:
    return [msg["type"] for _, msg in cluster.node(node_id).received]


# SimCluster


def test_message_is_delivered_after_the_link_delay() -> None:
    cluster = echo_cluster()
    cluster.network.set_delay("n1", "n2", 0.030)
    cluster.send("n1", "n2", ping())
    cluster.run_for(0.02, tick=0.01)
    assert cluster.node("n2").received == []
    cluster.run_for(0.02, tick=0.01)
    assert cluster.node("n2").received == [(pytest.approx(0.030), ping())]


def test_messages_arrive_in_time_order() -> None:
    cluster = echo_cluster()
    cluster.network.set_delay("n1", "n3", 0.040)
    cluster.network.set_delay("n2", "n3", 0.010)
    cluster.send("n1", "n3", ping(1))
    cluster.run_for(0.01, tick=0.01)
    cluster.send("n2", "n3", ping(2))
    cluster.run_for(0.1)
    received = cluster.node("n3").received
    assert [msg["body"]["seq"] for _, msg in received] == [2, 1]
    times = [record["t"] for record in cluster.trace if record["event"] == "deliver"]
    assert times == sorted(times)


def test_echo_node_answers_ping_with_pong() -> None:
    cluster = echo_cluster()
    cluster.send("n1", "n2", ping())
    cluster.run_for(0.2)
    assert received_types(cluster, "n1") == ["PONG"]


def test_drop_rate_one_drops_everything() -> None:
    cluster = echo_cluster(ping_interval=0.1)
    cluster.set_drop_rate(1.0)
    cluster.run_for(1.0)
    assert all(not cluster.node(node_id).received for node_id in NODES)
    drops = [record for record in cluster.trace if record["event"] == "drop"]
    assert drops and all(record["reason"] == "drop_rate" for record in drops)


def test_partition_blocks_cross_group_messages_and_heal_restores_them() -> None:
    cluster = echo_cluster()
    cluster.partition({"n1"}, {"n2", "n3"})
    cluster.send("n1", "n2", ping(1))
    cluster.send("n3", "n2", ping(2))
    cluster.run_for(0.2)
    assert [msg["body"]["seq"] for _, msg in cluster.node("n2").received] == [2]

    cluster.heal()
    cluster.send("n1", "n2", ping(3))
    cluster.run_for(0.2)
    assert [msg["body"]["seq"] for _, msg in cluster.node("n2").received] == [2, 3]


def test_unnamed_nodes_form_one_group() -> None:
    cluster = echo_cluster()
    cluster.partition({"n1"})
    cluster.send("n2", "n3", ping(1))
    cluster.send("n1", "n3", ping(2))
    cluster.run_for(0.2)
    assert [msg["body"]["seq"] for _, msg in cluster.node("n3").received] == [1]


def test_partition_drops_messages_already_in_flight() -> None:
    cluster = echo_cluster()
    cluster.network.set_delay("n1", "n2", 0.040)
    cluster.send("n1", "n2", ping())
    cluster.run_for(0.01, tick=0.01)
    cluster.partition({"n1"}, {"n2", "n3"})
    cluster.run_for(0.1)
    assert cluster.node("n2").received == []


def test_crashed_node_receives_nothing_and_its_in_flight_messages_are_dropped() -> None:
    cluster = echo_cluster()
    cluster.network.set_delay("n1", "n2", 0.040)
    cluster.send("n1", "n2", ping(1))
    cluster.run_for(0.01, tick=0.01)
    cluster.crash("n2")
    cluster.send("n3", "n2", ping(2))
    cluster.run_for(0.2)
    assert "n2" not in cluster.nodes
    reasons = [record["reason"] for record in cluster.trace if record["event"] == "drop"]
    assert reasons == ["crash", "down"]

    cluster.restart("n2")
    cluster.send("n3", "n2", ping(3))
    cluster.run_for(0.2)
    assert [msg["body"]["seq"] for _, msg in cluster.node("n2").received] == [3]


def test_restart_keeps_storage_and_makes_a_new_node() -> None:
    seen: list[tuple[str, Any]] = []

    def factory(node_id: str, storage: Any, rng: random.Random) -> EchoNode:
        seen.append((node_id, storage))
        return EchoNode(node_id, NODES, storage, rng)

    cluster = SimCluster(NODES, 1, factory)
    old_node = cluster.node("n1")
    cluster.crash("n1")
    cluster.restart("n1")
    assert cluster.node("n1") is not old_node
    n1_storages = [storage for node_id, storage in seen if node_id == "n1"]
    assert len(n1_storages) == 2 and n1_storages[0] is n1_storages[1] is cluster.storage("n1")


def test_node_events_are_collected_with_time_and_node() -> None:
    cluster = echo_cluster(ping_interval=0.25)
    cluster.run_for(1.0)
    pings = [record for record in cluster.trace if record["event"] == "ping"]
    assert {record["node"] for record in pings} == set(NODES)
    assert all(0 < record["t"] <= 1.0 for record in pings)


def test_same_seed_gives_identical_trace() -> None:
    def run(seed: int) -> list[dict[str, Any]]:
        cluster = echo_cluster(seed, ping_interval=0.1)
        cluster.set_drop_rate(0.2)
        cluster.run_for(2.0)
        cluster.crash("n2")
        cluster.run_for(0.5)
        cluster.restart("n2")
        cluster.run_for(0.5)
        return cluster.trace

    assert run(7) == run(7)
    assert run(7) != run(8)


def test_ten_seconds_with_three_nodes_runs_in_under_one_second() -> None:
    cluster = echo_cluster(ping_interval=0.05)
    started = time.perf_counter()
    cluster.run_for(10.0)
    assert time.perf_counter() - started < 1.0
    assert cluster.now == pytest.approx(10.0)


def test_trace_line_format() -> None:
    record = {"t": 1.23456, "node": "n2", "event": "deliver", "from": "n1", "type": "PING"}
    assert format_record(record) == "   1.235  n2   deliver    from=n1 type=PING"


def test_print_trace_filters_by_event(capsys: pytest.CaptureFixture[str]) -> None:
    cluster = echo_cluster(ping_interval=0.25)
    cluster.run_for(0.5)
    cluster.print_trace("ping")
    lines = capsys.readouterr().out.splitlines()
    assert lines and all(" ping " in line for line in lines)


# MemoryStorage


def entry(index: int, term: int = 1) -> dict[str, Any]:
    return messages.log_entry(index, term, messages.CMD_NOOP)


def test_memory_storage_round_trip_and_call_counts() -> None:
    storage = MemoryStorage()
    assert storage.load() == (0, None, [])
    storage.save_term_vote(3, "n2")
    storage.append([entry(1), entry(2)])
    storage.append([entry(3, 2)])
    assert storage.load() == (3, "n2", [entry(1), entry(2), entry(3, 2)])
    assert storage.calls == {"load": 2, "save_term_vote": 1, "append": 2}
    assert storage.history == ["load", "save_term_vote", "append", "append", "load"]


def test_memory_storage_truncate_from_deletes_that_index_and_later() -> None:
    storage = MemoryStorage()
    storage.append([entry(1), entry(2), entry(3)])
    storage.truncate_from(2)
    assert [e["index"] for e in storage.load()[2]] == [1]
    storage.append([entry(2, 5)])
    assert storage.load()[2] == [entry(1), entry(2, 5)]


def test_memory_storage_rejects_a_gap_in_indexes() -> None:
    storage = MemoryStorage()
    with pytest.raises(ValueError, match="expected index 1, got 2"):
        storage.append([entry(2)])


def test_memory_storage_load_returns_a_copy() -> None:
    storage = MemoryStorage()
    storage.append([entry(1)])
    storage.load()[2][0]["term"] = 99
    assert storage.load()[2][0]["term"] == 1


# RaftCore skeleton


def make_core(storage: MemoryStorage, is_voter: bool = True) -> RaftCore:
    return RaftCore("n1", NODES, storage, lambda entry: None, random.Random(1), is_voter=is_voter)


def test_raft_core_loads_persistent_state_and_starts_volatile_state_empty() -> None:
    storage = MemoryStorage()
    storage.save_term_vote(4, "n2")
    storage.append([entry(1, 1), entry(2, 4)])
    core = make_core(storage)
    assert (core.current_term, core.voted_for) == (4, "n2")
    assert core.last_log_index() == 2 and core.last_log_term() == 4
    assert core.status() == {"node_id": "n1", "role": messages.ROLE_FOLLOWER, "term": 4,
                             "leader_id": None, "commit_index": 0, "last_applied": 0,
                             "voters": NODES}


def test_raft_core_helpers() -> None:
    core = make_core(MemoryStorage())
    assert core.last_log_index() == 0 and core.last_log_term() == 0
    assert core.term_at(0) == 0 and core.term_at(1) is None
    assert core.majority() == 2
    core.voters = ["n1", "n2", "n3", "n4"]
    assert core.majority() == 3


def test_raft_core_read_replica_role() -> None:
    assert make_core(MemoryStorage(), is_voter=False).status()["role"] == messages.ROLE_READ_REPLICA


def test_raft_core_propose_is_not_implemented_yet() -> None:
    core = make_core(MemoryStorage())
    assert core.propose({"cmd": messages.CMD_NOOP}) is None
    assert core.drain_events() == [] and core.drain_applied() == []


def test_raft_cores_run_in_the_sim_cluster() -> None:
    cluster = SimCluster(NODES, 1, lambda node_id, storage, rng:
                         RaftCore(node_id, NODES, storage, lambda entry: None, rng))
    cluster.run_for(5.0)
    roles = sorted(cluster.node(node_id).status()["role"] for node_id in NODES)
    assert roles == [messages.ROLE_FOLLOWER, messages.ROLE_FOLLOWER, messages.ROLE_LEADER]
