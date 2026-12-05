"""Log replication, commit, apply and log repair in RaftCore."""

import random
from typing import Any

import pytest

from gdis import messages
from gdis.raft import RaftCore
from tests.sim.cluster import SimCluster
from tests.sim.memory_storage import MemoryStorage

NODES = ["n1", "n2", "n3"]


class RecordingCluster(SimCluster):
    """SimCluster of RaftCores whose apply_fn records the entries each node applies.

    applied[node_id] is reset when the node restarts, because a restarted node starts with
    a fresh state machine and applies the log again from index 1.
    """

    def __init__(self, seed: int) -> None:
        self.applied: dict[str, list[dict[str, Any]]] = {}
        super().__init__(NODES, seed, self.make_raft)

    def make_raft(self, node_id: str, storage: Any, rng: random.Random) -> RaftCore:
        applied: list[dict[str, Any]] = []
        self.applied[node_id] = applied
        return RaftCore(node_id, NODES, storage, applied.append, rng)

    def leader(self) -> str:
        [leader] = [node_id for node_id, node in self.nodes.items()
                    if node.status()["role"] == messages.ROLE_LEADER]
        return leader

    def log(self, node_id: str) -> list[dict[str, Any]]:
        return self.node(node_id).log


def buy(number: int) -> dict[str, Any]:
    return {"cmd": messages.CMD_BUY, "order_id": f"o-{number}", "sku": "A-100", "qty": 1}


def elected_cluster(seed: int = 1) -> RecordingCluster:
    cluster = RecordingCluster(seed)
    cluster.run_for(5.0)
    return cluster


def propose_many(cluster: RecordingCluster, leader: str, numbers: range) -> list[int]:
    indexes = []
    for number in numbers:
        indexes.append(cluster.propose(leader, buy(number)))
        cluster.run_for(0.01, tick=0.01)
    return indexes


def order_ids(entries: list[dict[str, Any]]) -> list[str]:
    return [entry["order_id"] for entry in entries if entry["cmd"] == messages.CMD_BUY]


# Whole cluster


def test_proposals_are_applied_on_every_node_in_the_same_order_once_each() -> None:
    cluster = elected_cluster()
    leader = cluster.leader()
    indexes = propose_many(cluster, leader, range(20))
    assert indexes == list(range(2, 22))  # index 1 is the leader's NOOP
    cluster.run_for(2.0)
    for node_id in NODES:
        applied = cluster.applied[node_id]
        assert [entry["index"] for entry in applied] == list(range(1, 22))
        assert order_ids(applied) == [f"o-{number}" for number in range(20)]
        assert cluster.node(node_id).status()["last_applied"] == 21


def test_no_commit_without_a_majority_until_a_follower_returns() -> None:
    cluster = elected_cluster()
    leader = cluster.leader()
    followers = [node_id for node_id in NODES if node_id != leader]
    for follower in followers:
        cluster.crash(follower)
    index = cluster.propose(leader, buy(1))
    assert cluster.log(leader)[-1]["index"] == index
    cluster.run_for(5.0)
    assert cluster.node(leader).status()["commit_index"] < index
    assert order_ids(cluster.applied[leader]) == []

    cluster.restart(followers[0])
    cluster.run_for(5.0)
    assert cluster.leader() == leader
    assert cluster.node(leader).status()["commit_index"] >= index
    assert order_ids(cluster.applied[leader]) == ["o-1"]
    assert order_ids(cluster.applied[followers[0]]) == ["o-1"]


def test_committed_entry_survives_a_leader_crash() -> None:
    cluster = elected_cluster()
    old_leader = cluster.leader()
    index = cluster.propose(old_leader, buy(1))
    cluster.run_for(1.0)
    assert cluster.node(old_leader).status()["commit_index"] >= index
    committed = cluster.log(old_leader)[index - 1]

    cluster.crash(old_leader)
    cluster.run_for(5.0)
    new_leader = cluster.leader()
    assert cluster.log(new_leader)[index - 1] == committed
    propose_many(cluster, new_leader, range(2, 5))
    cluster.restart(old_leader)
    cluster.run_for(5.0)
    for node_id in NODES:
        assert order_ids(cluster.applied[node_id]) == ["o-1", "o-2", "o-3", "o-4"]


@pytest.mark.parametrize("seed", range(5))
def test_old_leader_entries_are_repaired_after_heal(seed: int) -> None:
    cluster = elected_cluster(seed)
    old_leader = cluster.leader()
    cluster.run_for(1.0)

    cluster.partition({old_leader})
    propose_many(cluster, old_leader, range(100, 105))
    stale = [entry for entry in cluster.log(old_leader) if entry.get("order_id", "").startswith("o-10")]
    assert len(stale) == 5
    cluster.run_for(5.0)
    new_leader = next(node_id for node_id in NODES if node_id != old_leader
                      and cluster.node(node_id).status()["role"] == messages.ROLE_LEADER)
    propose_many(cluster, new_leader, range(3))
    cluster.run_for(1.0)
    assert cluster.node(new_leader).status()["commit_index"] == cluster.node(new_leader).last_log_index()

    cluster.heal()
    cluster.run_for(5.0)
    logs = [cluster.log(node_id) for node_id in NODES]
    assert logs[0] == logs[1] == logs[2]
    assert all(entry not in logs[0] for entry in stale)
    assert order_ids(logs[0]) == ["o-0", "o-1", "o-2"]
    truncations = [record for record in cluster.trace
                   if record["event"] == "log_truncated" and record["node"] == old_leader]
    assert truncations
    # The 5 entries never committed anywhere, so no node ever applied them.
    for node_id in NODES:
        assert order_ids(cluster.applied[node_id]) == ["o-0", "o-1", "o-2"]


def test_follower_crashed_during_proposals_catches_up() -> None:
    cluster = elected_cluster()
    leader = cluster.leader()
    follower = next(node_id for node_id in NODES if node_id != leader)
    propose_many(cluster, leader, range(20))
    cluster.crash(follower)
    propose_many(cluster, leader, range(20, 50))
    cluster.restart(follower)
    cluster.run_for(5.0)
    assert cluster.applied[follower] == cluster.applied[leader]
    assert order_ids(cluster.applied[follower]) == [f"o-{number}" for number in range(50)]


def test_far_behind_follower_catches_up_in_batches() -> None:
    cluster = elected_cluster()
    leader = cluster.leader()
    follower = next(node_id for node_id in NODES if node_id != leader)
    cluster.crash(follower)
    propose_many(cluster, leader, range(250))
    cluster.restart(follower)
    cluster.run_for(5.0)
    assert cluster.applied[follower] == cluster.applied[leader]
    # Entries stored by one AppendEntries share a trace time; no batch is over 100.
    batches: dict[float, int] = {}
    for record in cluster.trace:
        if record["event"] == "appended" and record["node"] == follower:
            batches[record["t"]] = batches.get(record["t"], 0) + 1
    assert max(batches.values()) == 100


# Single core


def core_with_log(entries: list[tuple[int, str]] | None = None, storage: MemoryStorage | None = None,
                  current_term: int = 1) -> tuple[RaftCore, MemoryStorage, list[dict[str, Any]]]:
    """A follower n1 whose log holds entries given as (term, cmd), and the list it applies into."""
    storage = storage or MemoryStorage()
    storage.save_term_vote(current_term, None)
    storage.append([messages.log_entry(index, term, cmd)
                    for index, (term, cmd) in enumerate(entries or [], start=1)])
    applied: list[dict[str, Any]] = []
    core = RaftCore("n1", NODES, storage, applied.append, random.Random(1))
    return core, storage, applied


def noop(index: int, term: int) -> dict[str, Any]:
    return messages.log_entry(index, term, messages.CMD_NOOP)


def append_entries(term: int, prev_index: int, prev_term: int, entries: list[dict[str, Any]],
                   leader_commit: int = 0) -> dict[str, Any]:
    return messages.append_entries("n2", term, "n2", prev_index, prev_term, entries, leader_commit)


def only_reply(outgoing: list) -> dict[str, Any]:
    [(dest, reply)] = outgoing
    assert dest == "n2" and reply["type"] == messages.APPEND_REPLY
    return reply["body"]


def test_same_append_entries_twice_leaves_the_log_unchanged() -> None:
    core, storage, _ = core_with_log()
    msg = append_entries(1, 0, 0, [noop(1, 1), noop(2, 1), noop(3, 1)])
    first = only_reply(core.on_message(msg, 1.0))
    log_after_first = [dict(entry) for entry in core.log]
    second = only_reply(core.on_message(msg, 1.1))
    assert first == second == {"success": True, "match_index": 3,
                               "role": messages.ROLE_FOLLOWER, "last_applied": 0}
    assert core.log == log_after_first and storage.entries == log_after_first
    assert storage.calls["append"] == 2  # once by core_with_log, once by the first message
    assert storage.calls["truncate_from"] == 0


def test_late_shorter_append_entries_keeps_the_entries_after_it() -> None:
    core, storage, _ = core_with_log()
    core.on_message(append_entries(1, 0, 0, [noop(1, 1), noop(2, 1), noop(3, 1)]), 1.0)
    # An older message from the same leader, delayed in the network, arrives after the newer one.
    reply = only_reply(core.on_message(append_entries(1, 0, 0, [noop(1, 1)]), 1.1))
    assert reply["success"] is True and reply["match_index"] == 1
    assert [entry["index"] for entry in core.log] == [1, 2, 3]
    assert storage.calls["truncate_from"] == 0


def test_entries_are_saved_before_success_is_returned() -> None:
    core, storage, _ = core_with_log()
    storage.history.clear()
    reply = only_reply(core.on_message(append_entries(1, 0, 0, [noop(1, 1)]), 1.0))
    assert reply["success"] is True
    assert storage.history == ["append"]
    assert storage.entries == [noop(1, 1)]


class CrashOnAppend(MemoryStorage):
    """Storage that fails when entries are appended, as if the node crashed while writing."""

    def append(self, entries: list[dict[str, Any]]) -> None:
        if entries:
            raise OSError("simulated crash")


def test_no_success_reply_when_saving_entries_fails() -> None:
    core, _, _ = core_with_log(storage=CrashOnAppend())
    with pytest.raises(OSError):
        core.on_message(append_entries(1, 0, 0, [noop(1, 1)]), 1.0)


def test_mismatch_is_refused_with_our_last_index_below_prev() -> None:
    core, _, _ = core_with_log([(1, messages.CMD_NOOP), (1, messages.CMD_NOOP)])
    # prev_log_index past our log: we tell the leader where our log ends.
    assert only_reply(core.on_message(append_entries(2, 5, 2, []), 1.0))["match_index"] == 2
    # Our entry 2 has term 1, the leader expects term 2: entry 2 cannot be trusted.
    reply = only_reply(core.on_message(append_entries(2, 2, 2, []), 1.1))
    assert reply == {"success": False, "match_index": 1, "role": messages.ROLE_FOLLOWER, "last_applied": 0}
    events = [event for event in core.drain_events() if event["event"] == "append_rejected"]
    assert events[-1] == {"event": "append_rejected", "term": 2, "prev_log_index": 2, "last_index": 2}


def test_conflicting_entries_are_truncated_and_replaced() -> None:
    core, storage, _ = core_with_log([(1, messages.CMD_NOOP)] * 4)
    reply = only_reply(core.on_message(append_entries(2, 1, 1, [noop(2, 1), noop(3, 2)]), 1.0))
    assert reply["success"] is True and reply["match_index"] == 3
    assert [entry["term"] for entry in core.log] == [1, 1, 2]
    assert storage.entries == core.log
    assert {"event": "log_truncated", "term": 2, "from_index": 3} in core.drain_events()


def test_follower_commits_only_up_to_the_last_new_entry_and_applies_in_order() -> None:
    core, _, applied = core_with_log([(1, messages.CMD_NOOP)] * 3)
    # The leader has committed 5, but this message only vouches for entries up to 2.
    core.on_message(append_entries(1, 1, 1, [noop(2, 1)], leader_commit=5), 1.0)
    assert core.status()["commit_index"] == 2
    assert [entry["index"] for entry in applied] == [1, 2]
    core.on_message(append_entries(1, 3, 1, [], leader_commit=5), 1.1)
    assert core.status()["commit_index"] == 3 and [entry["index"] for entry in applied] == [1, 2, 3]
    assert [entry["index"] for entry, _ in core.drain_applied()] == [1, 2, 3]


def test_failed_apply_does_not_count_as_applied_and_is_retried() -> None:
    storage = MemoryStorage()
    storage.save_term_vote(1, None)
    storage.append([noop(1, 1), noop(2, 1), noop(3, 1)])
    applied: list[int] = []
    fail_on = {2}

    def apply_fn(entry: dict[str, Any]) -> None:
        if entry["index"] in fail_on:
            raise RuntimeError("simulated apply failure")
        applied.append(entry["index"])

    core = RaftCore("n1", NODES, storage, apply_fn, random.Random(1))
    with pytest.raises(RuntimeError):
        core.on_message(append_entries(1, 3, 1, [], leader_commit=3), 1.0)
    assert core.status()["commit_index"] == 3 and core.status()["last_applied"] == 1
    assert applied == [1]

    # Apply runs again when the commit index next moves, starting from the failed entry.
    fail_on.clear()
    core.on_message(append_entries(1, 3, 1, [noop(4, 1)], leader_commit=4), 1.1)
    assert core.status()["last_applied"] == 4
    assert applied == [1, 2, 3, 4]
    assert [event["index"] for event in core.drain_events() if event["event"] == "applied"] == [1, 2, 3, 4]


def make_leader(core: RaftCore) -> list:
    """Make core n1 win an election: time out, then get n2's vote."""
    core.on_tick(0.0)
    core.on_tick(10.0)
    return core.on_message(messages.vote_reply("n2", core.current_term, True), 10.1)


def append_reply(sender: str, term: int, success: bool, match_index: int) -> dict[str, Any]:
    return messages.append_reply(sender, term, success, match_index, messages.ROLE_FOLLOWER, 0)


def test_new_leader_appends_a_noop_in_its_term() -> None:
    core, storage, _ = core_with_log([(1, messages.CMD_NOOP)])
    make_leader(core)
    assert core.status()["role"] == messages.ROLE_LEADER
    assert core.log[-1] == noop(2, 2) and storage.entries[-1] == noop(2, 2)


def test_entries_of_an_earlier_term_commit_only_with_one_of_the_current_term() -> None:
    core, _, applied = core_with_log([(1, messages.CMD_NOOP)])
    make_leader(core)  # term 2, NOOP at index 2
    # n2 has index 1 (term 1): with n1 that is a majority, but entry 1 is from term 1.
    core.on_message(append_reply("n2", 2, True, 1), 10.2)
    assert core.status()["commit_index"] == 0 and applied == []
    # n2 now has the term-2 NOOP: it commits, and entry 1 with it.
    core.on_message(append_reply("n2", 2, True, 2), 10.3)
    assert core.status()["commit_index"] == 2
    assert [entry["index"] for entry in applied] == [1, 2]


def test_failed_append_reply_jumps_back_and_resends_at_once() -> None:
    core, _, _ = core_with_log([(1, messages.CMD_NOOP)] * 5)
    make_leader(core)  # next_index for n2 and n3 is 6; NOOP at 6
    outgoing = core.on_message(append_reply("n3", 2, False, 2), 10.2)
    assert core.next_index["n3"] == 3
    [(dest, msg)] = outgoing
    assert dest == "n3" and msg["body"]["prev_log_index"] == 2
    assert [entry["index"] for entry in msg["body"]["entries"]] == [3, 4, 5, 6]


def test_late_success_reply_does_not_move_match_index_back() -> None:
    core, _, _ = core_with_log()
    make_leader(core)
    core.on_message(append_reply("n2", 2, True, 1), 10.2)
    core.on_message(append_reply("n2", 2, True, 0), 10.3)
    assert core.match_index["n2"] == 1 and core.next_index["n2"] == 2


def test_propose_saves_the_entry_and_queues_append_entries() -> None:
    core, storage, _ = core_with_log()
    make_leader(core)
    index = core.propose(buy(7))
    assert index == 2
    assert storage.entries[-1] == messages.log_entry(2, 2, messages.CMD_BUY, order_id="o-7",
                                                      sku="A-100", qty=1)
    outgoing = core.drain_outgoing()
    assert sorted(dest for dest, _ in outgoing) == ["n2", "n3"]
    assert all(msg["body"]["entries"][-1]["order_id"] == "o-7" for _, msg in outgoing)
    assert core.drain_outgoing() == []


def test_undrained_messages_go_out_with_the_next_tick() -> None:
    core, _, _ = core_with_log()
    make_leader(core)
    core.propose(buy(7))
    outgoing = core.on_tick(10.15)
    assert sorted(dest for dest, _ in outgoing) == ["n2", "n3"]


def test_propose_on_a_follower_returns_none() -> None:
    core, storage, _ = core_with_log()
    assert core.propose(buy(1)) is None
    assert storage.entries == []


def test_propose_rejects_an_invalid_command() -> None:
    core, storage, _ = core_with_log()
    make_leader(core)
    with pytest.raises(ValueError, match="unknown log entry command 'ADD_VOTER'"):
        core.propose({"cmd": "ADD_VOTER", "node_id": "n4", "address": "x:1"})
    assert [entry["cmd"] for entry in storage.entries] == [messages.CMD_NOOP]
