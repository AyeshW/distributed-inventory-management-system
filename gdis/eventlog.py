import json, os, time


class EventLog:
    def __init__(self, node_id, directory="logs", status_fn=None):
        os.makedirs(directory, exist_ok=True)
        self.f = open(os.path.join(directory, f"{node_id}.log"), "a", buffering=1)
        self.node_id, self.status_fn = node_id, status_fn

    def log(self, event, **detail):
        st = self.status_fn() if self.status_fn else {}
        rec = {"t": time.time(), "node": self.node_id, "term": st.get("term", 0),
               "index": st.get("last_applied", 0), "event": event, **detail}
        self.f.write(json.dumps(rec) + "\n")