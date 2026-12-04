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
}

# Scenarios that print only some events unless --event is given.
DEFAULT_FILTERS: dict[str, Callable[[dict[str, Any]], bool]] = {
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
    cluster.print_trace(args.event or DEFAULT_FILTERS.get(args.scenario))


if __name__ == "__main__":
    main()
