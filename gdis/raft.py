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
# A read replica becomes a voter only when it is at most this many entries behind the leader.
CATCH_UP_LIMIT = 10
MIN_VOTERS = 3
NOT_LEADER = "NOT_LEADER"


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
        addresses: dict[str, str] | None = None,
    ) -> None:
        """voters and addresses are the bootstrap voters from the config file; a CONFIG entry
        in the log replaces them. is_voter only matters while the log has no CONFIG entry."""
        self.node_id = node_id
        self.bootstrap_voters = list(voters)
        self.bootstrap_addresses = dict(addresses or {})
        self.storage = storage
        self.apply_fn = apply_fn
        self.rng = rng
        self.heartbeat_s = heartbeat_s
        self.election_timeout_s = election_timeout_s
        self.is_voter = is_voter

        # Persistent state, read back from storage after a restart.
        self.current_term, self.voted_for, self.log = storage.load()

        # Volatile state: a restarted node starts from nothing and is brought up to date
        # by the leader's commit index. The role is a first guess that recompute_voters
        # below corrects from the log.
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

        # The voter list comes from the log, so a restarted node knows it without asking anyone.
        self.voters = list(self.bootstrap_voters)
        self.addresses = dict(self.bootstrap_addresses)
        self.config_index = 0
        # Indexes of the CONFIG entries in the log, oldest first. Kept up to date on every
        # append and truncation, so finding the newest CONFIG entry needs no scan of the log.
        self.config_indexes = [entry["index"] for entry in self.log if entry["cmd"] == messages.CMD_CONFIG]
        self.recompute_voters("load")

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
        """True if this node is in its voter list; read replicas and spares never vote."""
        if self.config_index == 0:
            return self.is_voter and self.node_id in self.voters
        return self.node_id in self.voters

    def other_voters(self) -> list[str]:
        return [voter for voter in self.voters if voter != self.node_id]

    def record(self, event: str, **details: Any) -> None:
        self.events.append({"event": event, "term": self.current_term, **details})

    # Public API

    def on_message(self, msg: Message, now: float) -> Outgoing:
        """Handle one message from another node; return the messages to send."""
        outgoing = self.dispatch(msg, now)
        return self.drain_outgoing() + outgoing

    def on_tick(self, now: float) -> Outgoing:
        """Check timers (election timeout, heartbeat); return the messages to send."""
        outgoing = self.check_timers(now)
        return self.drain_outgoing() + outgoing

    def dispatch(self, msg: Message, now: float) -> Outgoing:
        if "term" not in msg:
            return []
        msg_type = msg["type"]
        if msg_type == messages.REQUEST_VOTE and msg["body"]["candidate_id"] not in self.voters:
            # A node outside our voter list, for example one whose CONFIG entry was dropped by a
            # new leader, would otherwise push up our term and depose the leader at every timeout.
            return self.deny_vote(msg, "not_in_voters")
        if msg["term"] > self.current_term:
            self.adopt_higher_term(msg["term"], now)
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
            self.stop_leading()
            # The deadline is stale while leading; without a fresh one the old leader would
            # start an election straight away and disturb the new leader.
            self.reset_election_deadline(now)
        # A leader that removed itself is no longer a voter, so it becomes a read replica.
        self.follow_voter_list()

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
        # Read replicas are not in the log, so a new leader starts without them and learns
        # them again from JOIN.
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
        self.add_to_log([entry])
        return entry

    def append_entries_for(self, peer: str) -> Message:
        """AppendEntries for peer: the entries from its next_index on, after the entry it should already have."""
        prev_log_index = self.next_index[peer] - 1
        entries = self.log[prev_log_index:prev_log_index + MAX_ENTRIES_PER_MESSAGE]
        return messages.append_entries(self.node_id, self.current_term, self.node_id,
                                       prev_log_index, self.term_at(prev_log_index), entries,
                                       self.commit_index)

    def replicate_to_all(self) -> Outgoing:
        # next_index holds the other voters and the known read replicas. Every message
        # carries whatever the peer is still missing, so a heartbeat also retries entries
        # that were lost on the way.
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
            if old_role == messages.ROLE_LEADER:
                self.stop_leading()
            self.follow_voter_list()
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
                self.remove_from_log(entry["index"])
                return

    def append_missing_entries(self, entries: list[dict[str, Any]]) -> None:
        """Follower: save and append the leader's entries that are past the end of our log."""
        # After truncate_conflicting_entries, every entry up to our last index matches ours.
        new_entries = [dict(entry) for entry in entries if entry["index"] > self.last_log_index()]
        if new_entries:
            # Saved before the success reply: the leader counts this reply toward a
            # majority, so the entries must survive a crash of this node.
            self.storage.append(new_entries)
            self.add_to_log(new_entries)

    # Changes to the in-memory log (leader and follower)

    def add_to_log(self, entries: list[dict[str, Any]]) -> None:
        """Append entries, already saved to storage, to the in-memory log and follow any CONFIG among them."""
        for entry in entries:
            self.log.append(entry)
            self.record("appended", index=entry["index"], entry_term=entry["term"], cmd=entry["cmd"])
            if entry["cmd"] == messages.CMD_CONFIG:
                self.config_indexes.append(entry["index"])
                self.record("config_appended", index=entry["index"], voters=voter_ids(entry))
        self.recompute_voters("append")

    def remove_from_log(self, index: int) -> None:
        """Delete the entries from index on, already deleted in storage, from the in-memory log."""
        del self.log[index - 1:]
        # Only uncommitted entries are ever cut, so this removes at most the one uncommitted
        # CONFIG entry, and the voters go back to the CONFIG entry before it.
        while self.config_indexes and self.config_indexes[-1] >= index:
            self.config_indexes.pop()
        self.record("log_truncated", from_index=index)
        self.recompute_voters("truncate")

    def append_reply(self, success: bool, match_index: int) -> Message:
        return messages.append_reply(self.node_id, self.current_term, success, match_index,
                                     self.role, self.last_applied)

    # Commit and apply (every node)

    def set_commit_index(self, index: int) -> None:
        if index <= self.commit_index:
            return
        newly_committed = self.log[self.commit_index:index]
        self.commit_index = index
        self.record("committed", commit_index=index)
        for entry in newly_committed:
            if entry["cmd"] == messages.CMD_CONFIG:
                self.record("config_committed", voters=voter_ids(entry))
        self.apply_committed()
        if self.role == messages.ROLE_LEADER and self.node_id not in self.voters \
                and self.config_index <= self.commit_index:
            self.leave_after_removal()

    def apply_committed(self) -> None:
        # One entry at a time, in log order, each exactly once: every node then goes
        # through the same states and ends with the same inventory.
        while self.last_applied < self.commit_index:
            entry = self.log[self.last_applied]
            result = self.apply_fn(entry)
            self.last_applied += 1
            self.applied.append((entry, result))
            self.record("applied", index=entry["index"], cmd=entry["cmd"])

    # Read replicas and voter changes

    def recompute_voters(self, reason: str) -> None:
        """Set voters and addresses from the newest CONFIG entry in the log, then fit the role to them."""
        config = self.newest_config_entry()
        if config is None:
            voters, addresses, config_index = list(self.bootstrap_voters), dict(self.bootstrap_addresses), 0
        else:
            voters = voter_ids(config)
            addresses = {voter["node_id"]: voter["address"] for voter in config["voters"]}
            config_index = config["index"]
        if voters != self.voters:
            self.record("config_recomputed", voters=voters, reason=reason)
        self.voters, self.addresses, self.config_index = voters, addresses, config_index
        self.follow_voter_list()

    def newest_config_entry(self) -> dict[str, Any] | None:
        # A node follows the newest CONFIG entry in its log as soon as it has it, committed
        # or not. With single-server changes the old and new majorities always share a node,
        # so two leaders, one under each list, cannot both win the same term.
        if not self.config_indexes:
            return None
        return self.log[self.config_indexes[-1] - 1]

    def follow_voter_list(self) -> None:
        """Become a follower when added to the voters and a read replica when removed."""
        old_role = self.role
        if self.role == messages.ROLE_READ_REPLICA and self.can_vote():
            self.role = messages.ROLE_FOLLOWER
            # The next tick starts the election timer from that moment.
            self.election_deadline = None
        elif self.role in (messages.ROLE_FOLLOWER, messages.ROLE_CANDIDATE) and not self.can_vote():
            self.role = messages.ROLE_READ_REPLICA
            self.votes_received = set()
        if self.role != old_role:
            self.record("role_change", old_role=old_role, new_role=self.role)

    def stop_leading(self) -> None:
        # Read replicas are kept in memory only; the next leader learns them from JOIN.
        self.next_index = {}
        self.match_index = {}

    def add_read_replica(self, node_id: str) -> bool:
        """Leader: start sending AppendEntries to node_id. Returns False if this node is not leader."""
        if self.role != messages.ROLE_LEADER or node_id == self.node_id:
            return False
        if node_id in self.next_index:
            return True
        # A read replica gets the log like a follower, but is never asked for a vote and never
        # counted toward a majority: advance_commit_index only looks at voters.
        self.next_index[node_id] = self.last_log_index() + 1
        self.match_index[node_id] = 0
        self.record("read_replica_added", replica=node_id)
        self.outbox.append((node_id, self.append_entries_for(node_id)))
        return True

    def request_add_voter(self, node_id: str, address: str) -> tuple[str, int | None]:
        """Leader: append a CONFIG entry that adds node_id. Returns (status, index of the entry or None)."""
        refusal = self.change_refusal()
        if refusal is not None:
            return refusal, None
        if node_id in self.voters:
            return messages.STATUS_ALREADY_VOTER, None
        if not self.is_caught_up(node_id):
            return messages.STATUS_NOT_CAUGHT_UP, None
        # The new voter is already a read replica, so it keeps its next_index and match_index
        # and counts toward the majority as soon as the CONFIG entry is in the leader's log.
        addresses = {**self.addresses, node_id: address}
        return messages.STATUS_OK, self.append_config(self.voters + [node_id], addresses)

    def request_remove_voter(self, node_id: str) -> tuple[str, int | None]:
        """Leader: append a CONFIG entry that removes node_id. Returns (status, index of the entry or None).

        Removing a node that is not a voter changes nothing and returns ("OK", None).
        """
        refusal = self.change_refusal()
        if refusal is not None:
            return refusal, None
        if node_id not in self.voters:
            return messages.STATUS_OK, None
        if len(self.voters) - 1 < MIN_VOTERS:
            return messages.STATUS_TOO_FEW_VOTERS, None
        # The removed node stays in next_index, so it keeps getting the log as a read replica.
        # If it removes this leader, the leader keeps leading until the entry commits.
        voters = [voter for voter in self.voters if voter != node_id]
        return messages.STATUS_OK, self.append_config(voters, self.addresses)

    def change_refusal(self) -> str | None:
        """The reason a voter change cannot start now, or None if it can."""
        if self.role != messages.ROLE_LEADER:
            return NOT_LEADER
        # One change at a time: a second CONFIG entry while the first is uncommitted could
        # give an old and a new majority that share no node. A new leader also waits until
        # its NOOP commits: before that, a CONFIG entry of an earlier leader that is missing
        # from this log could still commit, and the two changes would overlap.
        if self.config_index > self.commit_index or self.term_at(self.commit_index) != self.current_term:
            return messages.STATUS_CHANGE_IN_PROGRESS
        return None

    def is_caught_up(self, node_id: str) -> bool:
        # A voter far behind would hold back every commit that needs its vote, so a new
        # voter must first catch up as a read replica.
        return node_id in self.match_index and \
            self.match_index[node_id] >= self.last_log_index() - CATCH_UP_LIMIT

    def append_config(self, voters: list[str], addresses: dict[str, str]) -> int:
        entry_voters = [{"node_id": voter, "address": addresses.get(voter, "")} for voter in voters]
        return self.append_and_replicate(messages.CMD_CONFIG, {"voters": entry_voters})

    def leave_after_removal(self) -> None:
        """Leader removed by a committed CONFIG entry: become a read replica and stop sending heartbeats."""
        # One last round tells the remaining voters that the CONFIG entry committed.
        self.outbox.extend(self.replicate_to_all())
        self.role = messages.ROLE_READ_REPLICA
        self.leader_id = None
        self.stop_leading()
        self.record("stepped_down", old_role=messages.ROLE_LEADER, reason="removed")

    # Client commands, status and output for node.py

    def propose(self, command: dict[str, Any]) -> int | None:
        """Append a client command if this node is leader; return its log index, or None if not leader.

        command is {"cmd": ..., **fields}. The AppendEntries it causes wait in drain_outgoing.
        """
        if self.role != messages.ROLE_LEADER:
            return None
        if command["cmd"] == messages.CMD_CONFIG:
            raise ValueError("voter changes go through request_add_voter and request_remove_voter")
        fields = {key: value for key, value in command.items() if key != "cmd"}
        return self.append_and_replicate(command["cmd"], fields)

    def append_and_replicate(self, cmd: str, fields: dict[str, Any]) -> int:
        """Leader: append an entry, queue AppendEntries for every peer, and commit it if possible."""
        entry = self.append_to_own_log(cmd, fields)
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


def voter_ids(config_entry: dict[str, Any]) -> list[str]:
    """The node ids in a CONFIG entry, in order."""
    return [voter["node_id"] for voter in config_entry["voters"]]
