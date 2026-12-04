"""Run a simulated scenario and print its trace: python -m tests.sim.run <scenario> --seed <n>."""

import argparse
from typing import Callable

from tests.sim.cluster import EchoNode, SimCluster


def echo_scenario(seed: int) -> SimCluster:
    """Three EchoNodes ping each other every 0.25 s for 1 s."""
    node_ids = ["n1", "n2", "n3"]
    cluster = SimCluster(node_ids, seed,
                         lambda node_id, storage, rng: EchoNode(node_id, node_ids, storage, rng,
                                                                ping_interval=0.25))
    cluster.run_for(1.0)
    return cluster


SCENARIOS: dict[str, Callable[[int], SimCluster]] = {
    "echo": echo_scenario,
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--event", help="print only records of this event, for example deliver")
    args = parser.parse_args(argv)
    cluster = SCENARIOS[args.scenario](args.seed)
    cluster.print_trace(args.event)


if __name__ == "__main__":
    main()
