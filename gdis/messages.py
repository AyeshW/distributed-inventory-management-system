def make(type_, src, term=0, **body):
    return {"type": type_, "from": src, "term": term, "body": body}


def valid(msg):
    return isinstance(msg, dict) and "type" in msg and "from" in msg and isinstance(msg.get("body", {}), dict)