"""RaftCore: leader election, log replication, commit and voter changes for one node.

RaftCore has no sockets, clocks or threads. Messages and the current time go in, messages
to send come out as (dest_id, msg) pairs.
"""

import random
from typing import Any, Callable

from . import messages

Message = dict[str, Any]
Outgoing = list[tuple[str, Message]]

# Most entries in one AppendEntries, so a follower that is far behind gets the log in batches.
MAX_ENTRIES_PER_MESSAGE = 100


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
        # Messages created outside on_message and on_tick. See drain_outgoing.
        self.outbox: Outgoing = []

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

    def can_vote(self) -> bool:
        """Only voters take part in elections; read replicas and spares never do."""
        return self.is_voter and self.node_id in self.voters

    def other_voters(self) -> list[str]:
        return [voter for voter in self.voters if voter != self.node_id]

    def record(self, event: str, **details: Any) -> None:
        self.events.append({"event": event, "term": self.current_term, **details})

    # Public API

    def on_message(self, msg: Message, now: float) -> Outgoing:
        """Handle one message from another node; return the messages to send."""
        return self.drain_outgoing() + self.dispatch(msg, now)

    def on_tick(self, now: float) -> Outgoing:
        """Check timers (election timeout, heartbeat); return the messages to send."""
        return self.drain_outgoing() + self.check_timers(now)

    def dispatch(self, msg: Message, now: float) -> Outgoing:
        if "term" not in msg:
            return []
        if msg["term"] > self.current_term:
            self.adopt_higher_term(msg["term"], now)
        msg_type = msg["type"]
        if msg_type == messages.REQUEST_VOTE:
            return self.handle_request_vote(msg, now)
        if msg_type == messages.VOTE_REPLY:
            return self.handle_vote_reply(msg, now)
        if msg_type == messages.APPEND_ENTRIES:
            return self.handle_append_entries(msg, now)
        if msg_type == messages.APPEND_REPLY:
            return self.handle_append_reply(msg)
        return []

    def check_timers(self, now: float) -> Outgoing:
        if self.role == messages.ROLE_LEADER:
            if now >= self.heartbeat_deadline:
                return self.send_heartbeats(now)
            return []
        if not self.can_vote():
            return []
        if self.election_deadline is None:
            self.reset_election_deadline(now)
            return []
        # No leader has been heard from for a whole election timeout, so it may have
        # failed: try to become leader in a new term.
        if now >= self.election_deadline:
            return self.start_election(now)
        return []

    # Election

    def reset_election_deadline(self, now: float) -> None:
        # A random timeout makes it unlikely that two voters start an election at the same time.
        self.election_deadline = now + self.rng.uniform(*self.election_timeout_s)

    def adopt_higher_term(self, term: int, now: float) -> None:
        """A message from a newer term: move to that term and stop leading or campaigning."""
        old_role = self.role
        self.current_term = term
        self.voted_for = None
        self.leader_id = None
        if self.role != messages.ROLE_READ_REPLICA:
            self.role = messages.ROLE_FOLLOWER
        # Saved before handling the message, so after a crash this node never goes back to
        # an older term or votes again in this one.
        self.storage.save_term_vote(self.current_term, self.voted_for)
        # Someone has a newer term, so this node's leadership or candidacy is over.
        if old_role in (messages.ROLE_LEADER, messages.ROLE_CANDIDATE):
            self.record("stepped_down", old_role=old_role)
        if old_role == messages.ROLE_LEADER:
            # The deadline is stale while leading; without a fresh one the old leader would
            # start an election straight away and disturb the new leader.
            self.reset_election_deadline(now)

    def start_election(self, now: float) -> Outgoing:
        self.current_term += 1
        self.role = messages.ROLE_CANDIDATE
        self.voted_for = self.node_id
        self.leader_id = None
        # The new term and our own vote are saved before any RequestVote is sent, so a
        # restart cannot vote for someone else in this term.
        self.storage.save_term_vote(self.current_term, self.voted_for)
        self.votes_received = {self.node_id}
        self.reset_election_deadline(now)
        self.record("became_candidate")
        if len(self.votes_received) >= self.majority():
            return self.become_leader(now)
        request = messages.request_vote(self.node_id, self.current_term, self.node_id,
                                        self.last_log_index(), self.last_log_term())
        return [(voter, request) for voter in self.other_voters()]

    def candidate_log_is_up_to_date(self, last_log_term: int, last_log_index: int) -> bool:
        # A voter only helps a candidate whose log holds everything the voter has: then a
        # committed entry, which is on a majority, is always on the new leader too.
        if last_log_term != self.last_log_term():
            return last_log_term > self.last_log_term()
        return last_log_index >= self.last_log_index()

    def handle_request_vote(self, msg: Message, now: float) -> Outgoing:
        body = msg["body"]
        candidate = body["candidate_id"]
        if not self.can_vote():
            return self.deny_vote(msg, "not_a_voter")
        if msg["term"] < self.current_term:
            return self.deny_vote(msg, "stale_term")
        if self.voted_for not in (None, candidate):
            return self.deny_vote(msg, "already_voted")
        if not self.candidate_log_is_up_to_date(body["last_log_term"], body["last_log_index"]):
            return self.deny_vote(msg, "log_behind")
        self.voted_for = candidate
        # The vote is saved before the reply leaves: a node that crashed after replying but
        # before saving could vote again in this term and allow two leaders.
        self.storage.save_term_vote(self.current_term, self.voted_for)
        self.reset_election_deadline(now)
        self.record("vote_granted", candidate=candidate)
        return [(msg["from"], messages.vote_reply(self.node_id, self.current_term, True))]

    def deny_vote(self, msg: Message, reason: str) -> Outgoing:
        self.record("vote_denied", candidate=msg["body"]["candidate_id"], reason=reason)
        return [(msg["from"], messages.vote_reply(self.node_id, self.current_term, False))]

    def handle_vote_reply(self, msg: Message, now: float) -> Outgoing:
        if self.role != messages.ROLE_CANDIDATE or msg["term"] != self.current_term:
            return []
        if not msg["body"]["granted"] or msg["from"] not in self.voters:
            return []
        self.votes_received.add(msg["from"])
        if len(self.votes_received) >= self.majority():
            return self.become_leader(now)
        return []

    def become_leader(self, now: float) -> Outgoing:
        self.role = messages.ROLE_LEADER
        self.leader_id = self.node_id
        self.next_index = {voter: self.last_log_index() + 1 for voter in self.other_voters()}
        self.match_index = {voter: 0 for voter in self.other_voters()}
        self.record("became_leader")
        # The NOOP commits the entries left by ealier leaders without waiting for a client command.
        self.append_to_own_log(messages.CMD_NOOP, {})
        self.advance_commit_index()
        return self.send_heartbeats(now)

    # Replication (leader side)

    def append_to_own_log(self, cmd: str, fields: dict[str, Any]) -> dict[str, Any]:
        """Leader: add a new entry in the current term to its own log."""
        entry = messages.log_entry(self.last_log_index() + 1, self.current_term, cmd, **fields)
        # An invalid entry would be refused by every follower and stop replication for good.
        messages.validate_entry(entry)
        # Saved before it is sent, so the leader never asks others to store something it
        # could itself lose in a crash.
        self.storage.append([entry])
        self.log.append(entry)
        self.record("appended", index=entry["index"], entry_term=entry["term"], cmd=cmd)
        return entry

    def append_entries_for(self, peer: str) -> Message:
        """AppendEntries for peer: the entries from its next_index on, after the entry it should already have."""
        prev_log_index = self.next_index[peer] - 1
        entries = self.log[prev_log_index:prev_log_index + MAX_ENTRIES_PER_MESSAGE]
        return messages.append_entries(self.node_id, self.current_term, self.node_id,
                                       prev_log_index, self.term_at(prev_log_index), entries,
                                       self.commit_index)

    def replicate_to_all(self) -> Outgoing:
        # Every message carries whatever the peer is still missing, so a heartbeat also
        # retries entries that were lost on the way.
        return [(peer, self.append_entries_for(peer)) for peer in self.next_index]

    def send_heartbeats(self, now: float) -> Outgoing:
        self.heartbeat_deadline = now + self.heartbeat_s
        return self.replicate_to_all()

    def handle_append_reply(self, msg: Message) -> Outgoing:
        if self.role != messages.ROLE_LEADER or msg["term"] != self.current_term:
            return []
        peer, body = msg["from"], msg["body"]
        if peer not in self.next_index:
            return []
        if body["success"]:
            # max: a late reply to an older message must not move match_index backwards.
            self.match_index[peer] = max(self.match_index[peer], body["match_index"])
            self.next_index[peer] = self.match_index[peer] + 1
            self.advance_commit_index()
            return []
        # The follower's log does not contain our entry at prev_log_index. Its reply says
        # how far its log reaches, so jump back there instead of one entry per round trip.
        self.next_index[peer] = max(1, min(self.next_index[peer] - 1, body["match_index"] + 1))
        return [(peer, self.append_entries_for(peer))]

    def advance_commit_index(self) -> None:
        """Leader: commit the newest entry of the current term that a majority of voters holds."""
        for index in range(self.last_log_index(), self.commit_index, -1):
            # Only an entry of the current term is committed by counting replicas. An older
            # entry on a majority can still be overwritten by a later leader. It commits 
            # together with the current-term entry after it.
            if self.term_at(index) != self.current_term:
                return
            holders = sum(1 for voter in self.other_voters() if self.match_index.get(voter, 0) >= index)
            if self.node_id in self.voters:
                holders += 1
            if holders >= self.majority():
                self.set_commit_index(index)
                return

    # Replication (follower side)

    def handle_append_entries(self, msg: Message, now: float) -> Outgoing:
        if msg["term"] < self.current_term:
            # The refusal carries our newer term, so the stale leader steps down.
            return [(msg["from"], self.append_reply(False, 0))]
        if self.role in (messages.ROLE_CANDIDATE, messages.ROLE_LEADER):
            old_role = self.role
            self.role = messages.ROLE_FOLLOWER
            self.record("stepped_down", old_role=old_role)
        body = msg["body"]
        self.leader_id = body["leader_id"]
        self.reset_election_deadline(now)

        prev_log_index = body["prev_log_index"]
        # Accept entries only right after an entry that matches the leader's. If two logs
        # agree at one index and term, they agree on everything before it, so a match here
        # means our whole log up to prev_log_index equals the leader's.
        if prev_log_index > self.last_log_index() or self.term_at(prev_log_index) != body["prev_log_term"]:
            self.record("append_rejected", prev_log_index=prev_log_index, last_index=self.last_log_index())
            return [(msg["from"], self.append_reply(False, min(self.last_log_index(), prev_log_index - 1)))]

        self.truncate_conflicting_entries(body["entries"])
        self.append_missing_entries(body["entries"])
        last_new_index = prev_log_index + len(body["entries"])
        # Entries after last_new_index have not been checked against the leader's log, so
        # they cannot be marked committed yet.
        self.set_commit_index(max(self.commit_index, min(body["leader_commit"], last_new_index)))
        return [(msg["from"], self.append_reply(True, last_new_index))]

    def truncate_conflicting_entries(self, entries: list[dict[str, Any]]) -> None:
        """Follower: delete our log from the first entry whose term differs from the leader's."""
        for entry in entries:
            existing_term = self.term_at(entry["index"])
            if existing_term is not None and existing_term != entry["term"]:
                # Our entry here came from a leader whose entries never committed; the new
                # leader's log wins, so drop ours from this index on.
                self.storage.truncate_from(entry["index"])
                del self.log[entry["index"] - 1:]
                self.record("log_truncated", from_index=entry["index"])
                return

    def append_missing_entries(self, entries: list[dict[str, Any]]) -> None:
        """Follower: save and append the leader's entries that are past the end of our log."""
        # After truncate_conflicting_entries, every entry up to our last index matches ours.
        new_entries = [dict(entry) for entry in entries if entry["index"] > self.last_log_index()]
        if new_entries:
            # Saved before the success reply: the leader counts this reply toward a
            # majority, so the entries must survive a crash of this node.
            self.storage.append(new_entries)
            self.log.extend(new_entries)
            for entry in new_entries:
                self.record("appended", index=entry["index"], entry_term=entry["term"], cmd=entry["cmd"])

    def append_reply(self, success: bool, match_index: int) -> Message:
        return messages.append_reply(self.node_id, self.current_term, success, match_index,
                                     self.role, self.last_applied)

    # Commit and apply (every node)

    def set_commit_index(self, index: int) -> None:
        if index <= self.commit_index:
            return
        self.commit_index = index
        self.record("committed", commit_index=index)
        self.apply_committed()

    def apply_committed(self) -> None:
        # One entry at a time, in log order, each exactly once: every node then goes
        # through the same states and ends with the same inventory.
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            result = self.apply_fn(entry)
            self.applied.append((entry, result))
            self.record("applied", index=entry["index"], cmd=entry["cmd"])

    # Client commands, status and output for node.py

    def propose(self, command: dict[str, Any]) -> int | None:
        """Append a client command if this node is leader; return its log index, or None if not leader.

        command is {"cmd": ..., **fields}. The AppendEntries it causes wait in drain_outgoing.
        """
        if self.role != messages.ROLE_LEADER:
            return None
        fields = {key: value for key, value in command.items() if key != "cmd"}
        entry = self.append_to_own_log(command["cmd"], fields)
        self.outbox.extend(self.replicate_to_all())
        self.advance_commit_index()
        return entry["index"]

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

    def drain_outgoing(self) -> Outgoing:
        """Return and clear messages created by propose; call it right after propose to send them at once.

        Anything not drained here goes out with the next on_tick or on_message result.
        """
        outgoing, self.outbox = self.outbox, []
        return outgoing

    def drain_applied(self) -> list[tuple[dict[str, Any], Any]]:
        """Return and clear the (entry, apply result) pairs applied since the last call."""
        applied, self.applied = self.applied, []
        return applied
