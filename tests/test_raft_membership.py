"""Read replicas, single-server voter changes and restarts with a changed voter list in RaftCore."""

import random
from typing import Any

import pytest

from gdis import messages
from gdis.raft import NOT_LEADER, RaftCore
from tests.sim.memory_storage import MemoryStorage
from tests.sim.raft_cluster import RaftCluster, add_stock, address

VOTERS = ["n1", "n2", "n3"]
ALL_NODES = ["n1", "n2", "n3", "n4", "n5"]
OK = messages.STATUS_OK


def cluster_with_read_replicas(seed: int = 1) -> RaftCluster:
    """n1-n3 voters elect a leader under load; n4 and n5 join it as read replicas and catch up."""
    cluster = RaftCluster(ALL_NODES, VOTERS, seed)
    cluster.run_under_load(5.0)
    leader = cluster.leader()
    assert cluster.call(leader, "add_read_replica", "n4") and cluster.call(leader, "add_read_replica", "n5")
    cluster.run_under_load(1.0)
    return cluster


def add_voter(cluster: RaftCluster, node_id: str) -> int:
    """Add node_id as a voter under load and wait until the CONFIG entry has committed."""
    status, index = cluster.call(cluster.leader(), "request_add_voter", node_id, address(node_id))
    assert status == OK
    cluster.run_under_load(1.0)
    assert cluster.node(cluster.leader()).commit_index >= index
    return index


def cluster_with_four_voters(seed: int = 1) -> RaftCluster:
    cluster = cluster_with_read_replicas(seed)
    add_voter(cluster, "n4")
    return cluster


def voters_everywhere(cluster: RaftCluster) -> set[tuple[str, ...]]:
    return {tuple(node.voters) for node in cluster.nodes.values()}


def events(cluster: RaftCluster, event: str, node_id: str | None = None,
           since: float = 0.0) -> list[dict[str, Any]]:
    return [record for record in cluster.trace if record["event"] == event and record["t"] >= since
            and (node_id is None or record["node"] == node_id)]


def request_ids(entries: list[dict[str, Any]]) -> list[str]:
    return [entry["request_id"] for entry in entries if entry["cmd"] == messages.CMD_ADD_STOCK]


def newest_config_voters(node: RaftCore) -> list[str]:
    configs = [entry for entry in node.log if entry["cmd"] == messages.CMD_CONFIG]
    return [voter["node_id"] for voter in configs[-1]["voters"]] if configs else VOTERS


def config_indexes_by_scan(node: RaftCore) -> list[int]:
    return [entry["index"] for entry in node.log if entry["cmd"] == messages.CMD_CONFIG]


def keeps_committing(commit_indexes: list[int]) -> bool:
    """True if the leader's commit index never fell and rose by at least 5 entries in the run."""
    return commit_indexes == sorted(commit_indexes) and commit_indexes[-1] - commit_indexes[0] >= 5


# Read replicas


def test_commits_continue_with_one_voter_down() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    cluster.crash(next(voter for voter in VOTERS if voter != leader))
    assert keeps_committing(cluster.run_under_load(3.0))


def test_nothing_commits_with_two_voters_down_even_with_both_read_replicas_up() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    for voter in VOTERS:
        if voter != leader:
            cluster.crash(voter)
    commit_before = cluster.node(leader).commit_index
    commit_indexes = cluster.run_under_load(3.0)
    assert set(commit_indexes) == {commit_before}
    # The read replicas do hold the new entries; they just do not count.
    last_index = cluster.node(leader).last_log_index()
    assert cluster.node(leader).match_index["n4"] == cluster.node(leader).match_index["n5"] == last_index
    assert last_index > commit_before + 20


def test_read_replicas_apply_every_committed_entry_in_the_voters_order() -> None:
    cluster = cluster_with_read_replicas()
    cluster.run_under_load(3.0)
    cluster.run_for(1.0)
    reference = cluster.applied[cluster.leader()]
    assert len(reference) == cluster.node(cluster.leader()).commit_index
    for node_id in ALL_NODES:
        assert cluster.applied[node_id] == reference, node_id
    assert request_ids(reference) == cluster.proposed


def test_read_replicas_never_become_candidates_even_when_the_leader_fails() -> None:
    cluster = cluster_with_read_replicas()
    cluster.crash(cluster.leader())
    cluster.run_under_load(10.0)
    assert cluster.leader() in VOTERS
    assert events(cluster, "became_candidate", "n4") == events(cluster, "became_candidate", "n5") == []
    assert cluster.node("n4").role == cluster.node("n5").role == messages.ROLE_READ_REPLICA


def test_read_replica_answers_request_vote_with_granted_false() -> None:
    core = RaftCore("n4", VOTERS, MemoryStorage(), lambda entry: None, random.Random(1), is_voter=False)
    [(_, reply)] = core.on_message(messages.request_vote("n1", 7, "n1", 0, 0), 1.0)
    assert reply["body"]["granted"] is False
    assert core.role == messages.ROLE_READ_REPLICA and core.current_term == 7
    core.on_tick(2.0)
    assert core.on_tick(100.0) == []


def test_add_read_replica_is_leader_only_and_idempotent() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.node(cluster.leader())
    follower = next(cluster.node(voter) for voter in VOTERS if voter != leader.node_id)
    assert follower.add_read_replica("n4") is False
    match_before = leader.match_index["n4"]
    assert leader.add_read_replica("n4") is True
    assert leader.match_index["n4"] == match_before
    # A read replica is replicated to but never counted.
    assert leader.majority() == 2 and leader.voters == VOTERS


def test_leader_forgets_its_read_replicas_when_it_steps_down() -> None:
    cluster = cluster_with_read_replicas()
    old_leader = cluster.leader()
    cluster.partition({old_leader})
    cluster.run_for(10.0)
    cluster.heal()
    cluster.run_for(1.0)
    assert cluster.node(old_leader).role == messages.ROLE_FOLLOWER
    assert cluster.node(old_leader).next_index == {}
    assert "n4" not in cluster.node(cluster.leader()).next_index


# Adding voters


def test_add_two_voters_one_at_a_time_under_load() -> None:
    cluster = cluster_with_read_replicas()
    for node_id, voters in (("n4", VOTERS + ["n4"]), ("n5", VOTERS + ["n4", "n5"])):
        status, index = cluster.call(cluster.leader(), "request_add_voter", node_id, address(node_id))
        assert status == OK
        commit_indexes = cluster.run_under_load(2.0)
        assert keeps_committing(commit_indexes) and commit_indexes[-1] > index
        assert voters_everywhere(cluster) == {tuple(voters)}
        assert {node.majority() for node in cluster.nodes.values()} == {3}
        assert cluster.node(node_id).role == messages.ROLE_FOLLOWER

    cluster.run_for(1.0)
    reference = cluster.applied[cluster.leader()]
    for node_id in ALL_NODES:
        assert cluster.applied[node_id] == reference, node_id
    assert request_ids(reference) == cluster.proposed
    assert len(set(cluster.proposed)) == len(cluster.proposed) >= 60


def test_add_voter_for_a_lagging_read_replica_is_not_caught_up() -> None:
    cluster = RaftCluster(ALL_NODES, VOTERS, 1)
    cluster.run_under_load(5.0)
    leader = cluster.leader()
    assert cluster.node(leader).last_log_index() > 11
    cluster.call(leader, "add_read_replica", "n4")
    assert cluster.call(leader, "request_add_voter", "n4", address("n4")) == (messages.STATUS_NOT_CAUGHT_UP, None)
    # n5 is not a read replica of this leader at all.
    assert cluster.call(leader, "request_add_voter", "n5", address("n5")) == (messages.STATUS_NOT_CAUGHT_UP, None)
    cluster.run_under_load(1.0)
    assert cluster.call(leader, "request_add_voter", "n4", address("n4"))[0] == OK


def test_second_change_before_the_first_commits_is_refused() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    assert cluster.call(leader, "request_add_voter", "n4", address("n4"))[0] == OK
    assert cluster.call(leader, "request_add_voter", "n5", address("n5")) == \
        (messages.STATUS_CHANGE_IN_PROGRESS, None)
    assert cluster.call(leader, "request_remove_voter", "n2") == (messages.STATUS_CHANGE_IN_PROGRESS, None)
    cluster.run_under_load(1.0)
    assert cluster.call(leader, "request_add_voter", "n5", address("n5"))[0] == OK


def test_new_leader_refuses_changes_until_its_noop_commits() -> None:
    core = RaftCore("n1", VOTERS, MemoryStorage(), lambda entry: None, random.Random(1))
    core.on_tick(0.0)
    core.on_tick(10.0)
    core.on_message(messages.vote_reply("n2", 1, True), 10.1)
    assert core.role == messages.ROLE_LEADER and core.commit_index == 0
    assert core.add_read_replica("n4")
    assert core.request_add_voter("n4", address("n4")) == (messages.STATUS_CHANGE_IN_PROGRESS, None)
    core.on_message(messages.append_reply("n2", 1, True, 1, messages.ROLE_FOLLOWER, 0), 10.2)
    assert core.commit_index == 1
    assert core.request_add_voter("n4", address("n4")) == (OK, 2)
    assert core.voters == ["n1", "n2", "n3", "n4"]
    assert core.log[-1]["voters"][-1] == {"node_id": "n4", "address": address("n4")}


def test_add_voter_for_a_voter_is_already_voter() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    for voter in VOTERS:
        assert cluster.call(leader, "request_add_voter", voter, address(voter)) == \
            (messages.STATUS_ALREADY_VOTER, None)


def test_voter_changes_at_a_follower_are_not_leader() -> None:
    cluster = cluster_with_read_replicas()
    follower = next(voter for voter in VOTERS if voter != cluster.leader())
    assert cluster.call(follower, "request_add_voter", "n4", address("n4")) == (NOT_LEADER, None)
    assert cluster.call(follower, "request_remove_voter", "n2") == (NOT_LEADER, None)


def test_config_cannot_be_proposed_as_a_client_command() -> None:
    cluster = cluster_with_read_replicas()
    with pytest.raises(ValueError):
        cluster.propose(cluster.leader(), {"cmd": messages.CMD_CONFIG, "voters": []})


# Removing voters


def test_removed_follower_becomes_a_read_replica_and_keeps_applying() -> None:
    cluster = cluster_with_four_voters()
    leader = cluster.leader()
    removed = next(voter for voter in VOTERS if voter != leader)
    status, index = cluster.call(leader, "request_remove_voter", removed)
    assert status == OK
    removed_at = cluster.now
    cluster.run_under_load(10.0)
    remaining = [voter for voter in VOTERS + ["n4"] if voter != removed]
    assert voters_everywhere(cluster) == {tuple(remaining)}
    assert cluster.node(removed).role == messages.ROLE_READ_REPLICA
    assert events(cluster, "became_candidate", removed, since=removed_at) == []
    assert removed in cluster.node(leader).next_index
    cluster.run_for(1.0)
    assert cluster.applied[removed] == cluster.applied[leader]
    assert cluster.node(removed).last_applied > index + 50


def test_removed_leader_steps_down_after_the_config_commits() -> None:
    cluster = cluster_with_four_voters()
    old_leader = cluster.leader()
    status, index = cluster.call(old_leader, "request_remove_voter", old_leader)
    assert status == OK
    # Until the entry commits, the old leader leads without counting itself.
    assert cluster.node(old_leader).role == messages.ROLE_LEADER
    assert old_leader not in cluster.node(old_leader).voters
    cluster.run_under_load(5.0)
    [step_down] = events(cluster, "stepped_down", old_leader)
    assert step_down["reason"] == "removed"
    assert cluster.node(old_leader).role == messages.ROLE_READ_REPLICA
    assert cluster.node(old_leader).commit_index >= index

    new_leader = cluster.leader()
    assert new_leader is not None and new_leader != old_leader
    assert keeps_committing(cluster.run_under_load(3.0))
    assert events(cluster, "became_candidate", old_leader, since=step_down["t"]) == []


def test_removing_below_three_voters_is_too_few_voters() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    for voter in VOTERS:
        assert cluster.call(leader, "request_remove_voter", voter) == (messages.STATUS_TOO_FEW_VOTERS, None)


def test_removing_a_node_that_is_not_a_voter_changes_nothing() -> None:
    cluster = cluster_with_read_replicas()
    leader = cluster.leader()
    last_index = cluster.node(leader).last_log_index()
    assert cluster.call(leader, "request_remove_voter", "n4") == (OK, None)
    assert cluster.node(leader).last_log_index() == last_index


# Failures during a change


def crash_during_add_voter(seed: int, crash_after: float) -> RaftCluster:
    """Ask the leader to add n4, crash it crash_after seconds later, restart it 8 s after that."""
    cluster = cluster_with_read_replicas(seed)
    old_leader = cluster.leader()
    status, _ = cluster.call(old_leader, "request_add_voter", "n4", address("n4"))
    assert status == OK
    if crash_after:
        cluster.run_for(crash_after, tick=0.01)
    cluster.crash(old_leader)
    cluster.run_under_load(8.0)
    cluster.restart(old_leader)
    cluster.run_under_load(8.0)
    return cluster


@pytest.mark.parametrize("seed", range(30))
@pytest.mark.parametrize("crash_after", [0.0, 0.02, 0.04])
def test_leader_crash_with_an_uncommitted_config_entry(seed: int, crash_after: float) -> None:
    # Depending on timing, the new leader keeps the CONFIG entry or drops it; seed 6 with
    # crash_after 0.04 is a run where n4 got the entry and the new leader dropped it.
    cluster = crash_during_add_voter(seed, crash_after)
    for node in cluster.nodes.values():
        assert node.voters == newest_config_voters(node), node.node_id
        assert node.config_indexes == config_indexes_by_scan(node), node.node_id
    assert keeps_committing(cluster.run_under_load(3.0))


def test_crash_during_add_voter_runs_cover_both_outcomes() -> None:
    kept = {"n4" in cluster.node(cluster.leader()).voters
            for cluster in (crash_during_add_voter(seed, 0.02) for seed in range(10))}
    assert kept == {True, False}


def test_request_vote_from_outside_the_voter_list_does_not_change_the_term() -> None:
    core = RaftCore("n1", VOTERS, MemoryStorage(), lambda entry: None, random.Random(1))
    [(dest, reply)] = core.on_message(messages.request_vote("n4", 9, "n4", 50, 9), 1.0)
    assert dest == "n4" and reply["body"]["granted"] is False
    assert core.current_term == 0
    assert core.drain_events() == [
        {"event": "vote_denied", "term": 0, "candidate": "n4", "reason": "not_in_voters"}]


def test_truncated_config_entry_restores_the_previous_voters() -> None:
    storage = MemoryStorage()
    storage.save_term_vote(1, None)
    four = [{"node_id": node_id, "address": address(node_id)} for node_id in VOTERS + ["n4"]]
    storage.append([messages.log_entry(1, 1, messages.CMD_NOOP),
                    messages.log_entry(2, 1, messages.CMD_CONFIG, voters=four)])
    core = RaftCore("n4", VOTERS, storage, lambda entry: None, random.Random(1), is_voter=False)
    assert core.voters == VOTERS + ["n4"] and core.role == messages.ROLE_FOLLOWER
    core.drain_events()

    new_entry = messages.log_entry(2, 2, messages.CMD_NOOP)
    core.on_message(messages.append_entries("n2", 2, "n2", 1, 1, [new_entry], 0), 1.0)
    assert core.voters == VOTERS and core.role == messages.ROLE_READ_REPLICA
    assert {"event": "config_recomputed", "term": 2, "voters": VOTERS, "reason": "truncate"} in core.drain_events()
    assert core.config_indexes == []


def config_entry(index: int, term: int, voters: list[str]) -> dict[str, Any]:
    return messages.log_entry(index, term, messages.CMD_CONFIG,
                              voters=[{"node_id": voter, "address": address(voter)} for voter in voters])


def test_config_indexes_match_a_full_scan_after_random_appends_and_truncations() -> None:
    rng = random.Random(7)
    voter_lists = [VOTERS, VOTERS + ["n4"], ["n2", "n3", "n4"], VOTERS + ["n4", "n5"]]
    core = RaftCore("n1", VOTERS, MemoryStorage(), lambda entry: None, random.Random(1))
    truncations = removed_configs = 0
    for term in range(1, 301):
        # A leader of this term whose log shares a random prefix with ours, then has new entries.
        keep = rng.randint(max(0, core.last_log_index() - 5), core.last_log_index())
        new_entries = [config_entry(index, term, rng.choice(voter_lists)) if rng.random() < 0.4
                       else messages.log_entry(index, term, messages.CMD_NOOP)
                       for index in range(keep + 1, keep + 1 + rng.randint(1, 4))]
        truncations += keep < core.last_log_index()
        removed_configs += sum(1 for index in core.config_indexes if index > keep)
        core.on_message(messages.append_entries("n9", term, "n9", keep, core.term_at(keep),
                                                new_entries, 0), float(term))
        assert core.config_indexes == config_indexes_by_scan(core), term
        assert core.voters == newest_config_voters(core), term
    assert truncations > 100 and removed_configs > 50


class CountingLog(list):
    """A list that counts how many of its entries are read."""

    reads = 0

    def __getitem__(self, key: Any) -> Any:
        result = super().__getitem__(key)
        CountingLog.reads += len(result) if isinstance(key, slice) else 1
        return result

    def __iter__(self) -> Any:
        for entry in super().__iter__():
            CountingLog.reads += 1
            yield entry

    def __reversed__(self) -> Any:
        for entry in super().__reversed__():
            CountingLog.reads += 1
            yield entry


@pytest.mark.parametrize("with_config", [False, True])
def test_finding_the_newest_config_entry_does_not_read_the_log(with_config: bool) -> None:
    storage = MemoryStorage()
    storage.save_term_vote(1, None)
    entries = [messages.log_entry(index, 1, messages.CMD_NOOP) for index in range(1, 2001)]
    if with_config:
        entries[4] = config_entry(5, 1, VOTERS + ["n4"])
    storage.append(entries)
    core = RaftCore("n1", VOTERS, storage, lambda entry: None, random.Random(1))
    core.log = CountingLog(core.log)
    CountingLog.reads = 0

    config = core.newest_config_entry()
    assert (config is not None) == with_config
    assert CountingLog.reads == (1 if with_config else 0)

    # A follower append of one entry reads no more than that one entry's neighbours.
    CountingLog.reads = 0
    core.on_message(messages.append_entries("n2", 1, "n2", 2000, 1,
                                            [messages.log_entry(2001, 1, messages.CMD_NOOP)], 0), 1.0)
    assert CountingLog.reads <= 3


# Restarts


def test_added_spare_restarts_as_a_follower() -> None:
    cluster = cluster_with_four_voters()
    cluster.crash("n4")
    cluster.run_under_load(2.0)
    cluster.restart("n4", is_voter=False)
    assert cluster.node("n4").role == messages.ROLE_FOLLOWER
    assert cluster.node("n4").voters == VOTERS + ["n4"]
    assert keeps_committing(cluster.run_under_load(3.0))
    assert cluster.node("n4").commit_index > 0


def test_whole_cluster_restart_keeps_five_voters_and_the_applied_sequence() -> None:
    cluster = cluster_with_four_voters()
    add_voter(cluster, "n5")
    cluster.run_for(1.0)
    before = {node_id: list(cluster.applied[node_id]) for node_id in ALL_NODES}
    assert all(applied == before["n1"] for applied in before.values())

    for node_id in ALL_NODES:
        cluster.crash(node_id)
    for node_id in ALL_NODES:
        cluster.restart(node_id, is_voter=node_id in VOTERS)
    assert voters_everywhere(cluster) == {tuple(ALL_NODES)}
    cluster.run_for(10.0)
    assert cluster.leader() is not None
    for node_id in ALL_NODES:
        applied = cluster.applied[node_id]
        assert applied[:len(before[node_id])] == before[node_id], node_id
        # After the old entries only the new leader's NOOP follows.
        assert [entry["cmd"] for entry in applied[len(before[node_id]):]] == [messages.CMD_NOOP]


def test_removed_voter_restarts_as_a_read_replica() -> None:
    cluster = cluster_with_four_voters()
    status, _ = cluster.call(cluster.leader(), "request_remove_voter", "n3")
    assert status == OK
    cluster.run_under_load(3.0)
    assert cluster.node("n3").role == messages.ROLE_READ_REPLICA
    cluster.crash("n3")
    cluster.restart("n3", is_voter=True)
    restarted_at = cluster.now
    assert cluster.node("n3").role == messages.ROLE_READ_REPLICA
    cluster.run_under_load(10.0)
    assert cluster.node("n3").role == messages.ROLE_READ_REPLICA
    assert events(cluster, "became_candidate", "n3", since=restarted_at) == []


def test_add_stock_helper_is_a_valid_command() -> None:
    messages.validate_entry(messages.log_entry(1, 1, **add_stock("r-1")))
