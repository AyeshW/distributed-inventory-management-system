"""In-memory storage with the same interface as gdis/storage.py, for simulated Raft tests."""

import copy
from collections import Counter
from typing import Any


class MemoryStorage:
    """Keeps term, vote and log in memory; survives a simulated crash because the cluster keeps it."""

    def __init__(self) -> None:
        self.term = 0
        self.voted_for: str | None = None
        self.entries: list[dict[str, Any]] = []
        self.calls: Counter[str] = Counter()
        self.history: list[str] = []

    def load(self) -> tuple[int, str | None, list[dict[str, Any]]]:
        """Return (term, voted_for, entries), as the node would read them after a restart."""
        self.calls["load"] += 1
        self.history.append("load")
        # Copies, so a node cannot change "disk" contents without calling append or truncate_from.
        return self.term, self.voted_for, copy.deepcopy(self.entries)

    def save_term_vote(self, term: int, voted_for: str | None) -> None:
        self.calls["save_term_vote"] += 1
        self.history.append("save_term_vote")
        self.term, self.voted_for = term, voted_for

    def append(self, entries: list[dict[str, Any]]) -> None:
        """Append entries; their indexes must continue the log without a gap."""
        self.calls["append"] += 1
        self.history.append("append")
        for entry in entries:
            expected = len(self.entries) + 1
            if entry["index"] != expected:
                raise ValueError(f"append: expected index {expected}, got {entry['index']}")
            self.entries.append(copy.deepcopy(entry))

    def truncate_from(self, index: int) -> None:
        """Delete every entry with an index of at least index."""
        self.calls["truncate_from"] += 1
        self.history.append("truncate_from")
        self.entries = [entry for entry in self.entries if entry["index"] < index]
