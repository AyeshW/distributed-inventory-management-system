"""Leader election in RaftCore, tested on a simulated cluster and on single cores."""

import random
from typing import Any

import pytest

from gdis import messages
from gdis.raft import RaftCore
from tests.sim.cluster import SimCluster
from tests.sim.memory_storage import MemoryStorage

NODES = ["n1", "n2", "n3"]


def make_raft(node_id: str, storage: Any, rng: random.Random) -> RaftCore:
    return RaftCore(node_id, NODES, storage, lambda entry: None, rng)


def raft_cluster(seed: int) -> SimCluster:
    return SimCluster(NODES, seed, make_raft)


def live_leaders(cluster: SimCluster) -> list[str]:
    return [node_id for node_id, node in cluster.nodes.items()
            if node.status()["role"] == messages.ROLE_LEADER]


def events(cluster: SimCluster, event: str, since: float = 0.0) -> list[dict[str, Any]]:
    return [record for record in cluster.trace if record["event"] == event and record["t"] >= since]


def single_core(storage: MemoryStorage | None = None, node_id: str = "n1", **options: Any) -> RaftCore:
    return RaftCore(node_id, NODES, storage or MemoryStorage(), lambda entry: None,
                    random.Random(1), **options)


def entry(index: int, term: int) -> dict[str, Any]:
    return messages.log_entry(index, term, messages.CMD_NOOP)


# Whole cluster


def test_a_leader_is_elected_within_5_seconds_for_50_seeds() -> None:
    for seed in range(50):
        cluster = raft_cluster(seed)
        cluster.run_for(5.0)
        assert len(live_leaders(cluster)) == 1, f"seed {seed}"
        assert events(cluster, "became_leader")[0]["t"] <= 5.0, f"seed {seed}"


def test_leader_stays_leader_without_failures() -> None:
    cluster = raft_cluster(3)
    cluster.run_for(5.0)
    leader = live_leaders(cluster)
    cluster.run_for(30.0)
    assert live_leaders(cluster) == leader
    assert events(cluster, "became_candidate", since=5.0) == []


def chaos_run(seed: int, seconds: float) -> SimCluster:
    """Run with a 5% drop rate and random crashes, restarts, partitions and heals."""
    cluster = raft_cluster(seed)
    chaos = random.Random(seed + 1000)
    cluster.set_drop_rate(0.05)
    for _ in range(int(seconds / 0.5)):
        cluster.run_for(0.5)
        choice = chaos.random()
        live = sorted(cluster.nodes)
        down = sorted(set(NODES) - set(live))
        if choice < 0.10 and live:
            cluster.crash(chaos.choice(live))
        elif choice < 0.30 and down:
            cluster.restart(chaos.choice(down))
        elif choice < 0.35:
            cluster.partition({chaos.choice(NODES)})
        elif choice < 0.45:
            cluster.heal()
    return cluster


def test_election_safety_with_crashes_restarts_and_partitions() -> None:
    for seed in range(50):
        cluster = chaos_run(seed, 30.0)
        leader_of_term: dict[int, str] = {}
        for record in events(cluster, "became_leader"):
            first = leader_of_term.setdefault(record["term"], record["node"])
            assert first == record["node"], f"seed {seed}: two leaders in term {record['term']}"
        assert len(leader_of_term) >= 2, f"seed {seed}: chaos never changed the leader"


def test_crashed_leader_is_replaced_within_5_seconds() -> None:
    for seed in range(10):
        cluster = raft_cluster(seed)
        cluster.run_for(5.0)
        [old_leader] = live_leaders(cluster)
        old_term = cluster.node(old_leader).status()["term"]
        cluster.crash(old_leader)
        crashed_at = cluster.now
        cluster.run_for(5.0)
        [new_leader] = live_leaders(cluster)
        assert new_leader != old_leader
        assert cluster.node(new_leader).status()["term"] > old_term
        assert events(cluster, "became_leader", since=crashed_at)[0]["t"] - crashed_at <= 5.0


def test_isolated_node_never_leads_and_the_cluster_settles_after_heal() -> None:
    for seed in range(10):
        cluster = raft_cluster(seed)
        cluster.run_for(5.0)
        [leader] = live_leaders(cluster)
        isolated = next(node_id for node_id in NODES if node_id != leader)
        leader_term = cluster.node(leader).status()["term"]

        cluster.partition({isolated})
        cluster.run_for(10.0)
        assert all(record["node"] != isolated for record in events(cluster, "became_leader"))
        assert live_leaders(cluster) == [leader]
        isolated_term = cluster.node(isolated).status()["term"]
        assert isolated_term > leader_term

        cluster.heal()
        healed_at = cluster.now
        cluster.run_for(10.0)
        statuses = [cluster.node(node_id).status() for node_id in NODES]
        assert len(live_leaders(cluster)) == 1, f"seed {seed}"
        assert len({(status["term"], status["leader_id"]) for status in statuses}) == 1
        assert statuses[0]["term"] >= isolated_term
        # The old leader's term was behind the isolated node's, so it had to step down.
        assert any(record["node"] == leader for record in events(cluster, "stepped_down", since=healed_at))


# Single core


def request_vote(candidate: str, term: int, last_log_index: int = 0, last_log_term: int = 0) -> dict:
    return messages.request_vote(candidate, term, candidate, last_log_index, last_log_term)


def granted(outgoing: list) -> bool:
    [(_, reply)] = outgoing
    assert reply["type"] == messages.VOTE_REPLY
    return reply["body"]["granted"]


def test_vote_survives_a_restart() -> None:
    storage = MemoryStorage()
    assert granted(single_core(storage).on_message(request_vote("n2", 5), 1.0))
    restarted = single_core(storage)
    assert granted(restarted.on_message(request_vote("n3", 5), 2.0)) is False
    assert restarted.drain_events() == [
        {"event": "vote_denied", "term": 5, "candidate": "n3", "reason": "already_voted"}]


def test_candidate_with_a_shorter_log_is_refused() -> None:
    storage = MemoryStorage()
    storage.append([entry(1, 1), entry(2, 1)])
    core = single_core(storage)
    assert granted(core.on_message(request_vote("n2", 2, last_log_index=1, last_log_term=1), 1.0)) is False
    assert core.drain_events()[-1]["reason"] == "log_behind"


def test_candidate_with_a_newer_last_term_wins_even_with_a_shorter_log() -> None:
    storage = MemoryStorage()
    storage.append([entry(1, 1), entry(2, 1)])
    assert granted(single_core(storage).on_message(
        request_vote("n2", 3, last_log_index=1, last_log_term=2), 1.0))


def test_vote_is_saved_before_the_reply_is_returned() -> None:
    storage = MemoryStorage()
    core = single_core(storage)
    outgoing = core.on_message(request_vote("n2", 5), 1.0)
    assert granted(outgoing)
    # load, then the new term, then the vote: both were on "disk" when the reply came back.
    assert storage.history == ["load", "save_term_vote", "save_term_vote"]
    assert (storage.term, storage.voted_for) == (5, "n2")


class CrashOnVoteSave(MemoryStorage):
    """Storage that fails when a vote is saved, as if the node crashed while writing it."""

    def save_term_vote(self, term: int, voted_for: str | None) -> None:
        if voted_for is not None:
            raise OSError("simulated crash")
        super().save_term_vote(term, voted_for)


def test_no_vote_reply_when_saving_the_vote_fails() -> None:
    core = single_core(CrashOnVoteSave())
    with pytest.raises(OSError):
        core.on_message(request_vote("n2", 5), 1.0)


def test_candidate_saves_its_term_and_vote_before_sending_request_vote() -> None:
    storage = MemoryStorage()
    core = single_core(storage)
    core.on_tick(0.0)
    outgoing = core.on_tick(10.0)
    assert sorted(dest for dest, _ in outgoing) == ["n2", "n3"]
    assert all(msg["type"] == messages.REQUEST_VOTE and msg["term"] == 1 for _, msg in outgoing)
    assert (storage.term, storage.voted_for) == (1, "n1")


def test_majority_of_votes_makes_a_leader_that_sends_heartbeats() -> None:
    core = single_core()
    core.on_tick(0.0)
    core.on_tick(10.0)
    outgoing = core.on_message(messages.vote_reply("n2", 1, True), 10.1)
    assert core.status()["role"] == messages.ROLE_LEADER
    assert core.next_index == {"n2": 1, "n3": 1} and core.match_index == {"n2": 0, "n3": 0}
    assert sorted(dest for dest, _ in outgoing) == ["n2", "n3"]
    # The first AppendEntries carries the new leader's NOOP.
    assert all(msg["type"] == messages.APPEND_ENTRIES
               and [e["cmd"] for e in msg["body"]["entries"]] == [messages.CMD_NOOP]
               for _, msg in outgoing)
    assert core.on_tick(10.2) == []
    assert len(core.on_tick(10.1 + core.heartbeat_s)) == 2


def test_vote_reply_from_an_old_term_is_ignored() -> None:
    core = single_core()
    core.on_tick(0.0)
    core.on_tick(10.0)
    core.on_tick(20.0)
    core.on_message(messages.vote_reply("n2", 1, True), 20.1)
    assert core.status()["role"] == messages.ROLE_CANDIDATE


def test_higher_term_makes_a_leader_step_down() -> None:
    core = single_core()
    core.on_tick(0.0)
    core.on_tick(10.0)
    core.on_message(messages.vote_reply("n2", 1, True), 10.1)
    core.drain_events()
    core.on_message(messages.append_reply("n3", 4, False, 0, messages.ROLE_FOLLOWER, 0), 10.2)
    assert core.status()["role"] == messages.ROLE_FOLLOWER and core.status()["term"] == 4
    assert core.drain_events() == [{"event": "stepped_down", "term": 4, "old_role": messages.ROLE_LEADER}]
    assert core.voted_for is None


def test_append_entries_from_an_old_term_is_refused_with_our_term() -> None:
    storage = MemoryStorage()
    storage.save_term_vote(3, None)
    core = single_core(storage)
    [(dest, reply)] = core.on_message(messages.append_entries("n2", 2, "n2", 0, 0, [], 0), 1.0)
    assert dest == "n2"
    assert reply["type"] == messages.APPEND_REPLY
    assert reply["term"] == 3 and reply["body"]["success"] is False


def test_append_entries_turns_a_candidate_into_a_follower() -> None:
    core = single_core()
    core.on_tick(0.0)
    core.on_tick(10.0)
    [(_, reply)] = core.on_message(messages.append_entries("n2", 1, "n2", 0, 0, [], 0), 10.1)
    assert reply["body"]["success"] is True
    assert core.status()["role"] == messages.ROLE_FOLLOWER and core.status()["leader_id"] == "n2"


def test_read_replica_never_votes_or_starts_an_election() -> None:
    core = single_core(is_voter=False)
    assert granted(core.on_message(request_vote("n2", 1), 1.0)) is False
    assert core.status()["role"] == messages.ROLE_READ_REPLICA
    core.on_tick(2.0)
    assert core.on_tick(100.0) == []


def test_node_outside_the_voter_list_never_starts_an_election() -> None:
    core = single_core(node_id="n4")
    core.on_tick(0.0)
    assert core.on_tick(100.0) == []
    assert granted(core.on_message(request_vote("n2", 1), 100.0)) is False
