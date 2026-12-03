import argparse, asyncio, random, time
from .config import addr, load_config
from .eventlog import EventLog
from .messages import make
from .storage import Storage
from .transport import Transport

REPLY = {"BUY": "BUY_REPLY", "CANCEL": "CANCEL_REPLY", "ADD_STOCK": "ADD_STOCK_REPLY",
         "ADD_VOTER": "CONFIG_REPLY", "REMOVE_VOTER": "CONFIG_REPLY"}


class Node:
    def __init__(self, node_id, cfg, sm, log_dir="logs"):
        self.id, self.cfg, self.sm = node_id, cfg, sm
        self.core, self.role = None, None
        self.ev = EventLog(node_id, log_dir, lambda: self.core.status() if self.core else {})
        self.transport = Transport(node_id, cfg, self.ev)
        self.pending, self.results, self.peers, self.tasks = {}, {}, {}, []

    def apply(self, entry):
        res = self.sm.apply(entry)
        self.results[entry["index"]] = res
        while len(self.results) > 1000:
            self.results.pop(next(iter(self.results)))
        fut = self.pending.pop(entry["index"], None)
        if fut and not fut.done():
            fut.set_result(res)
        self.ev.log("apply", entry_index=entry["index"], cmd=entry.get("cmd"))
        return res

    async def route(self, outs):
        for dest, msg in outs:
            await self.transport.send(dest, msg)

    async def redirect(self, reply):
        lid = self.core.status().get("leader_id")
        await reply(make("REDIRECT", self.id, leader_id=lid, leader_addr=addr(self.cfg, lid)))

    async def handle(self, msg, reply):
        t, b = msg["type"], msg.get("body", {})
        if t in REPLY:
            await self.write(msg, reply)
        elif t == "GET":
            st = self.core.status()
            await reply(make("GET_REPLY", self.id, sku=b["sku"], stock=self.sm.get(b["sku"]),
                             last_applied=st["last_applied"], role=st["role"]))
        elif t == "STATUS_QUERY":
            await reply(make("STATUS", self.id, **self.core.status()))
        elif t == "STATUS":
            self.peers[msg["from"]] = b
        else:
            await self.route(self.core.on_message(msg, time.monotonic()))

    async def write(self, msg, reply):
        if self.core.status()["role"] != "leader":
            return await self.redirect(reply)
        idx = self.core.propose({"cmd": msg["type"], **msg["body"]})
        if idx is None:
            return await self.redirect(reply)
        fut = asyncio.get_running_loop().create_future()
        if idx in self.results:
            fut.set_result(self.results[idx])
        else:
            self.pending[idx] = fut
        try:
            res = await asyncio.wait_for(fut, 5.0)
        except asyncio.TimeoutError:
            self.pending.pop(idx, None)
            return
        await reply(make(REPLY[msg["type"]], self.id, log_index=idx, **res))

    async def ticker(self):
        n = 0
        while True:
            await asyncio.sleep(0.05)
            await self.route(self.core.on_tick(time.monotonic()))
            st = self.core.status()
            if st["role"] != self.role:
                self.ev.log("role_change", old=self.role, new=st["role"])
                self.role = st["role"]
            n += 1
            if n % 20 == 0:
                peers = [v for v in self.cfg["voters"] if v != self.id]
                await self.route([(p, make("STATUS", self.id, **st)) for p in peers])

    async def start(self):
        await self.transport.start(self.handle)
        self.tasks.append(asyncio.create_task(self.ticker()))
        self.ev.log("started")

    async def stop(self):
        for t in self.tasks:
            t.cancel()
        await self.transport.stop()


def build(node_id, cfg, state_dir, core_cls, sm, fsync=True, log_dir="logs"):
    node = Node(node_id, cfg, sm, log_dir)
    node.core = core_cls(node_id, cfg["voters"], Storage(state_dir, fsync), node.apply, random.Random())
    return node


async def main():
    p = argparse.ArgumentParser()
    p.add_argument("--id", required=True)
    p.add_argument("--config", required=True)
    p.add_argument("--state-dir")
    p.add_argument("--stub-raft", action="store_true")
    p.add_argument("--read-replica", action="store_true")
    p.add_argument("--join", action="store_true")
    p.add_argument("--no-fsync", action="store_true")
    a = p.parse_args()
    cfg = load_config(a.config)
    from .state_machine import StateMachine
    if a.read_replica or a.join:
        from .read_replica import ReadReplica as core_cls
    elif a.stub_raft:
        from .stub_raft import StubRaft as core_cls
    else:
        from .raft import RaftCore as core_cls
    node = build(a.id, cfg, a.state_dir or f"data/{a.id}", core_cls, StateMachine(), not a.no_fsync)
    await node.start()
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())