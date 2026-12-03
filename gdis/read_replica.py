from . import messages


class ReadReplica:
    def __init__(self, node_id, voters, storage, apply_fn, rng=None):
        self.id, self.voters, self.storage, self.apply_fn = node_id, list(voters), storage, apply_fn
        self.term, _, self.log = storage.load()
        self.commit, self.leader_id = 0, None
        self.last_contact, self.last_join = -1e9, -1e9

    def status(self):
        return {"role": "read_replica", "term": self.term, "leader_id": self.leader_id,
                "commit_index": self.commit, "last_applied": self.commit, "voters": self.voters}

    def propose(self, command):
        return None

    def _join(self):
        # The replica does not know its own address yet; the leader finds peers in the config.
        return messages.join(self.id, self.term, self.id, "", len(self.log))

    def on_message(self, msg, now):
        t, b = msg["type"], msg["body"]
        if t == "AppendEntries":
            return self._append(msg, now)
        if t == "JOIN_ACK":
            self.leader_id, self.last_contact = b["leader_id"], now
        elif t == "REDIRECT" and b.get("leader_id"):
            self.leader_id = b["leader_id"]
            self.last_join = now
            return [(self.leader_id, self._join())]
        return []

    def _append(self, msg, now):
        src, b = msg["from"], msg["body"]
        ents, prev = b["entries"], b["prev_log_index"]

        def reply(ok, match):
            return [(src, messages.append_reply(self.id, self.term, ok, match,
                                                messages.ROLE_READ_REPLICA, self.commit))]

        if msg["term"] < self.term:
            return reply(False, 0)
        if msg["term"] > self.term:
            self.term = msg["term"]
            self.storage.save_term_vote(self.term, None)
        self.leader_id, self.last_contact = b["leader_id"], now
        if not (prev == 0 or (prev <= len(self.log) and self.log[prev - 1]["term"] == b["prev_log_term"])):
            return reply(False, 0)
        new = []
        for e in ents:
            i = e["index"]
            if i <= len(self.log):
                if self.log[i - 1]["term"] == e["term"]:
                    continue
                self.storage.truncate_from(i)  # Removing conflicting entries
                del self.log[i - 1:]
            new.append(e)
            self.log.append(e)
        if new:
            self.storage.append(new)
        last_new = prev + len(ents)
        target = min(b["leader_commit"], last_new)
        while self.commit < target:
            self.commit += 1
            self.apply_fn(self.log[self.commit - 1])
        return reply(True, last_new)

    def on_tick(self, now):
        if now - self.last_contact < 3.0 or now - self.last_join < 2.0:
            return []
        self.last_join = now
        targets = [self.leader_id] if self.leader_id else [v for v in self.voters if v != self.id]
        return [(t, self._join()) for t in targets]