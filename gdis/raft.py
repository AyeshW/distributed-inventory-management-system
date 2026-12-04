"""RaftCore: leader election, log replication, commit and voter changes for one node.

RaftCore has no sockets, clocks or threads. Messages and the current time go in, messages
to send come out as (dest_id, msg) pairs.
"""

import random
from typing import Any, Callable

from . import messages

Message = dict[str, Any]
Outgoing = list[tuple[str, Message]]


class RaftCore:
    """The Raft state and rules of one node."""

    def __init__(
        self,
        node_id: str,
        voters: list[str],
        storage: Any,
        apply_fn: Callable[[dict[str, Any]], Any],
        rng: random.Random,
        heartbeat_s: float = 0.3,
        election_timeout_s: tuple[float, float] = (1.5, 3.0),
        is_voter: bool = True,
    ) -> None:
        self.node_id = node_id
        self.voters = list(voters)
        self.storage = storage
        self.apply_fn = apply_fn
        self.rng = rng
        self.heartbeat_s = heartbeat_s
        self.election_timeout_s = election_timeout_s
        self.is_voter = is_voter

        # Persistent state, read back from storage after a restart.
        self.current_term, self.voted_for, self.log = storage.load()

        # Volatile state: a restarted node starts from nothing and is brought up to date
        # by the leader's commit index.
        self.role = messages.ROLE_FOLLOWER if is_voter else messages.ROLE_READ_REPLICA
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.election_deadline: float | None = None
        self.heartbeat_deadline: float | None = None
        self.votes_received: set[str] = set()

        self.events: list[dict[str, Any]] = []
        self.applied: list[tuple[dict[str, Any], Any]] = []

    # Log helpers

    def last_log_index(self) -> int:
        return len(self.log)

    def last_log_term(self) -> int:
        return self.term_at(self.last_log_index())

    def term_at(self, index: int) -> int | None:
        """Term of the entry at index; 0 for index 0 ("before the log"), None if there is no such entry."""
        if index == 0:
            return 0
        if 1 <= index <= len(self.log):
            return self.log[index - 1]["term"]
        return None

    def majority(self) -> int:
        return len(self.voters) // 2 + 1

    # Public API

    def on_message(self, msg: Message, now: float) -> Outgoing:
        """Handle one message from another node; return the messages to send."""
        return []

    def on_tick(self, now: float) -> Outgoing:
        """Check timers (election timeout, heartbeat); return the messages to send."""
        return []

    def propose(self, command: dict[str, Any]) -> int | None:
        """Append a client command if this node is leader; return its log index, or None if not leader."""
        return None

    def status(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "voters": list(self.voters),
        }

    def drain_events(self) -> list[dict[str, Any]]:
        """Return and clear the events recorded since the last call, for the event log or the sim trace."""
        events, self.events = self.events, []
        return events

    def drain_applied(self) -> list[tuple[dict[str, Any], Any]]:
        """Return and clear the (entry, apply result) pairs applied since the last call."""
        applied, self.applied = self.applied, []
        return applied
