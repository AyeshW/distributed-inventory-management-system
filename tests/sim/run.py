"""Run a simulated scenario and print its trace: python -m tests.sim.run <scenario> --seed <n>."""

import argparse
import random
from typing import Any, Callable

from gdis import messages
from gdis.raft import RaftCore
from tests.sim.cluster import EchoNode, SimCluster

VOTERS = ["n1", "n2", "n3"]
ELECTION_EVENTS = {"became_candidate", "vote_granted", "vote_denied", "became_leader",
                   "stepped_down", "crash", "restart"}
REPAIR_EVENTS = {"stepped_down", "became_leader", "append_rejected", "log_truncated"}


def echo_scenario(seed: int) -> SimCluster:
    """Three EchoNodes ping each other every 0.25 s for 1 s."""
    node_ids = ["n1", "n2", "n3"]
    cluster = SimCluster(node_ids, seed,
                         lambda node_id, storage, rng: EchoNode(node_id, node_ids, storage, rng,
                                                                ping_interval=0.25))
    cluster.run_for(1.0)
    return cluster


def raft_cluster(seed: int) -> SimCluster:
    def make_raft(node_id: str, storage: Any, rng: random.Random) -> RaftCore:
        return RaftCore(node_id, VOTERS, storage, lambda entry: None, rng)
    return SimCluster(VOTERS, seed, make_raft)


def leader_of(cluster: SimCluster) -> str:
    return next(node_id for node_id, node in cluster.nodes.items()
                if node.status()["role"] == messages.ROLE_LEADER)


def buy(number: int) -> dict[str, Any]:
    return {"cmd": messages.CMD_BUY, "order_id": f"o-{number}", "sku": "A-100", "qty": 1}


def print_logs(cluster: SimCluster, title: str) -> None:
    """Print every live node's log: index, term, cmd, and whether it is committed and applied."""
    print(f"== {title} (t={cluster.now:.3f})")
    for node_id in cluster.node_ids:
        if node_id not in cluster.nodes:
            print(f"{node_id}: crashed")
            continue
        core = cluster.node(node_id)
        print(f"{node_id}: {core.role}, term {core.current_term}, "
              f"commit_index {core.commit_index}, last_applied {core.last_applied}")
        print("  index  term  cmd        id      committed  applied")
        for entry in core.log:
            index = entry["index"]
            entry_id = entry.get("order_id") or entry.get("request_id") or "-"
            print(f"  {index:5}  {entry['term']:4}  {entry['cmd']:<9}  {entry_id:<6}  "
                  f"{'yes' if index <= core.commit_index else 'no':<9}  "
                  f"{'yes' if index <= core.last_applied else 'no'}")
    print()


def replicate_scenario(seed: int) -> SimCluster:
    """Elect a leader and propose 5 BUY commands; show the logs right away and once settled."""
    cluster = raft_cluster(seed)
    cluster.run_for(5.0)
    leader = leader_of(cluster)
    for number in range(1, 6):
        cluster.propose(leader, buy(number))
    cluster.run_for(0.05, tick=0.01)
    print_logs(cluster, "50 ms after 5 proposals: followers learn the commit index with the next message")
    cluster.run_for(1.0)
    print_logs(cluster, "1 s later")
    return cluster


def repair_scenario(seed: int) -> SimCluster:
    """Cut the leader off, let it append 5 entries that cannot commit, elect a new leader, heal."""
    cluster = raft_cluster(seed)
    cluster.run_for(5.0)
    old_leader = leader_of(cluster)
    print_logs(cluster, f"before the partition: {old_leader} is leader")

    cluster.partition({old_leader})
    for number in range(100, 105):
        cluster.propose(old_leader, buy(number))
        cluster.run_for(0.01, tick=0.01)
    cluster.run_for(5.0)
    new_leader = next(node_id for node_id, node in cluster.nodes.items()
                      if node_id != old_leader and node.role == messages.ROLE_LEADER)
    for number in range(1, 4):
        cluster.propose(new_leader, buy(number))
        cluster.run_for(0.01, tick=0.01)
    cluster.run_for(1.0)
    print_logs(cluster, f"before heal: {old_leader} alone, {new_leader} leads the majority")

    healed_at = cluster.now
    cluster.heal()
    cluster.run_for(5.0)
    print_logs(cluster, "after heal")
    print("== repair events after heal")
    cluster.print_trace(lambda record: record["t"] >= healed_at and record["event"] in REPAIR_EVENTS)
    return cluster


def election_scenario(seed: int) -> SimCluster:
    """Three voters elect a leader; 5 s."""
    cluster = raft_cluster(seed)
    cluster.run_for(5.0)
    return cluster


def leader_crash_scenario(seed: int) -> SimCluster:
    """Elect a leader, crash it, let the others elect a new one, then restart the old leader."""
    cluster = raft_cluster(seed)
    cluster.run_for(5.0)
    leader = next(node_id for node_id, node in cluster.nodes.items()
                  if node.status()["role"] == messages.ROLE_LEADER)
    cluster.crash(leader)
    cluster.run_for(5.0)
    cluster.restart(leader)
    cluster.run_for(5.0)
    return cluster


SCENARIOS: dict[str, Callable[[int], SimCluster]] = {
    "echo": echo_scenario,
    "election": election_scenario,
    "leader-crash": leader_crash_scenario,
    "replicate": replicate_scenario,
    "repair": repair_scenario,
}

# Which trace records each scenario prints when --event is not given: None prints all of
# them, and a scenario missing here prints its own output instead of the trace.
TRACE_FILTERS: dict[str, Callable[[dict[str, Any]], bool] | None] = {
    "echo": None,
    "election": lambda record: record["event"] in ELECTION_EVENTS,
    "leader-crash": lambda record: record["event"] in ELECTION_EVENTS,
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--event", help="print only records of this event, for example deliver")
    args = parser.parse_args(argv)
    cluster = SCENARIOS[args.scenario](args.seed)
    if args.event:
        cluster.print_trace(args.event)
    elif args.scenario in TRACE_FILTERS:
        cluster.print_trace(TRACE_FILTERS[args.scenario])


if __name__ == "__main__":
    main()
