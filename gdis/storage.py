import json, os


class Storage:
    def __init__(self, directory, fsync=True):
        os.makedirs(directory, exist_ok=True)
        self.state_path = os.path.join(directory, "state.json")
        self.log_path = os.path.join(directory, "log.jsonl")
        self.fsync = fsync
        self._log = open(self.log_path, "a")

    def _sync(self, f):
        f.flush()
        if self.fsync:
            os.fsync(f.fileno())

    def _replace(self, path, text):
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            f.write(text)
            self._sync(f)
        os.replace(tmp, path)

    def _rewrite(self, entries):
        self._log.close()
        self._replace(self.log_path, "".join(json.dumps(e) + "\n" for e in entries))
        self._log = open(self.log_path, "a")

    def _read_log(self):
        entries, clean = [], True
        with open(self.log_path) as f:
            raw = f.read()
        for line in raw.split("\n"):
            if not line:
                continue
            try:
                entries.append(json.loads(line))
            except ValueError:
                clean = False
                break
        return entries, clean and (raw == "" or raw.endswith("\n"))

    def load(self):
        term, voted = 0, None
        if os.path.exists(self.state_path):
            with open(self.state_path) as f:
                s = json.load(f)
            term, voted = s["term"], s["voted_for"]
        entries, clean = self._read_log()
        if not clean:
            self._rewrite(entries)  # Dropping the torn last line
        return term, voted, entries

    def save_term_vote(self, term, voted_for):
        self._replace(self.state_path, json.dumps({"term": term, "voted_for": voted_for}))

    def append(self, entries):
        for e in entries:
            self._log.write(json.dumps(e) + "\n")
        self._sync(self._log)

    def truncate_from(self, index):
        entries, _ = self._read_log()
        self._rewrite([e for e in entries if e["index"] < index])