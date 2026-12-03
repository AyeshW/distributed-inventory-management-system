import json


def load_config(path):
    with open(path) as f:
        return json.load(f)


def addr(cfg, node_id):
    n = cfg["nodes"].get(node_id)
    return f"{n['host']}:{n['port']}" if n else None