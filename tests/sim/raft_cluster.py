"""A SimCluster of RaftCores with bootstrap voters, spare nodes and a client load, for membership tests."""

import random
from typing import Any

from gdis import messages
from gdis.raft import RaftCore
from tests.sim.cluster import SimCluster


def address(node_id: str) -> str:
    return f"127.0.0.1:{7000 + int(node_id[1:])}"


def add_stock(request_id: str) -> dict[str, Any]:
    return {"cmd": messages.CMD_ADD_STOCK, "request_id": request_id, "sku": "A-100", "qty": 1}


class RaftCluster(SimCluster):
    """RaftCores on a SimCluster. Nodes outside the bootstrap voters start with is_voter=False,
    like the spares in the config file.

    applied[node_id] is the list of entries the node applied since it last started.
    proposed lists the request_ids of the ADD_STOCK commands a leader accepted.
    """

    def __init__(self, node_ids: list[str], bootstrap_voters: list[str], seed: int) -> None:
        self.bootstrap_voters = list(bootstrap_voters)
        self.is_voter = {node_id: node_id in bootstrap_voters for node_id in node_ids}
        self.applied: dict[str, list[dict[str, Any]]] = {}
        self.proposed: list[str] = []
        self.requests_made = 0
        super().__init__(node_ids, seed, self.make_raft)

    def make_raft(self, node_id: str, storage: Any, rng: random.Random) -> RaftCore:
        applied: list[dict[str, Any]] = []
        self.applied[node_id] = applied
        return RaftCore(node_id, self.bootstrap_voters, storage, applied.append, rng,
                        is_voter=self.is_voter[node_id],
                        addresses={voter: address(voter) for voter in self.bootstrap_voters})

    def restart(self, node_id: str, is_voter: bool | None = None) -> None:
        """Restart node_id, optionally with another is_voter flag, as its config entry would give."""
        if is_voter is not None:
            self.is_voter[node_id] = is_voter
        super().restart(node_id)

    def leader(self) -> str | None:
        """The live leader with the highest term, or None while there is none."""
        leaders = [node for node in self.nodes.values() if node.role == messages.ROLE_LEADER]
        if not leaders:
            return None
        return max(leaders, key=lambda node: node.current_term).node_id

    def run_under_load(self, seconds: float) -> list[int]:
        """Propose a new ADD_STOCK at the leader every 0.1 s.

        Returns the commit index of the leader after each 0.1 s (0 while there is no leader).
        """
        commit_indexes = []
        for _ in range(round(seconds / 0.1)):
            leader = self.leader()
            if leader is not None:
                self.requests_made += 1
                request_id = f"r-{self.requests_made}"
                if self.propose(leader, add_stock(request_id)) is not None:
                    self.proposed.append(request_id)
            self.run_for(0.1)
            leader = self.leader()
            commit_indexes.append(self.node(leader).commit_index if leader else 0)
        return commit_indexes
