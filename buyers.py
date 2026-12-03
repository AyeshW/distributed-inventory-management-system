import socket, json, threading


def buy(i, out):
    s = socket.create_connection(("127.0.0.1", 7001))
    msg = {"type": "BUY", "from": "c", "term": 0, "body": {"order_id": f"o{i}", "sku": "X", "qty": 1}}
    s.sendall((json.dumps(msg) + "\n").encode())
    out.append(json.loads(s.makefile().readline())["body"]["status"])


out = []
threads = [threading.Thread(target=buy, args=(i, out)) for i in range(12)]
for t in threads:
    t.start()
for t in threads:
    t.join()
print(out.count("OK"), "OK,", out.count("OUT_OF_STOCK"), "OUT_OF_STOCK")