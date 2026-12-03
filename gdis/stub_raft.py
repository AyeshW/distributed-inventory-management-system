from .messages import make


class StubRaft:
    def __init__(self, node_id, voters, storage, apply_fn, rng=None):
        self.id, self.storage, self.apply_fn = node_id, storage, apply_fn
        term, _, self.log = storage.load()
        self.term = max(term, 1)
        self.replicas, self.last_hb = {}, 0.0
        for e in self.log:  # Replaying the log
            apply_fn(e)
        self.commit = len(self.log)

    def status(self):
        return {"role": "leader", "term": self.term, "leader_id": self.id, "commit_index": self.commit,
                "last_applied": self.commit, "voters": [self.id]}

    def propose(self, command):
        e = {"index": len(self.log) + 1, "term": self.term, **command}
        self.storage.append([e])
        self.log.append(e)
        self.commit = e["index"]
        self.apply_fn(e)
        return e["index"]

    def on_message(self, msg, now):
        t, b, src = msg["type"], msg["body"], msg["from"]
        if t == "JOIN":
            self.replicas[src] = min(b.get("last_log_index", 0), len(self.log)) + 1
            return [(src, make("JOIN_ACK", self.id, self.term, leader_id=self.id, commit_index=self.commit))]
        if t == "AppendReply" and src in self.replicas:
            self.replicas[src] = b["match_index"] + 1 if b["success"] else max(1, self.replicas[src] - 1)
        return []

    def on_tick(self, now):
        out, hb = [], now - self.last_hb >= 0.3
        for r, nxt in self.replicas.items():
            ents = self.log[nxt - 1:nxt - 1 + 50]
            if ents or hb:
                prev = nxt - 1
                pterm = self.log[prev - 1]["term"] if prev >= 1 else 0
                out.append((r, make("AppendEntries", self.id, self.term, leader_id=self.id, prev_log_index=prev,
                                    prev_log_term=pterm, entries=ents, leader_commit=self.commit)))
        if hb:
            self.last_hb = now
        return out