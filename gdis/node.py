import argparse, asyncio, random, time
from . import messages
from .config import ROLE_VOTER, load_config
from .eventlog import EventLog
from .raft import NOT_LEADER, RaftCore
from .storage import Storage
from .transport import Transport

WRITE_TYPES = {messages.BUY, messages.CANCEL, messages.ADD_STOCK, messages.ADD_VOTER, messages.REMOVE_VOTER}


class Node:
    def __init__(self, node_id, cfg, sm, log_dir="logs"):
        self.id, self.cfg, self.sm = node_id, cfg, sm
        self.voter_ids = [v["node_id"] for v in cfg.bootstrap_voters()]
        self.core, self.role = None, None
        self.ev = EventLog(node_id, log_dir, lambda: self.core.status() if self.core else {})
        self.transport = Transport(node_id, cfg, self.ev)
        self.pending, self.results, self.peers, self.tasks = {}, {}, {}, []
        # A RaftCore read replica sends JOIN when no leader has contacted it for this long.
        self.join_after = cfg.timing.election_timeout_ms[1] / 1000
        self.last_contact, self.last_join = -1e9, -1e9

    def is_raft(self):
        # RaftCore queues messages and events and handles voter changes; StubRaft and ReadReplica do not.
        return isinstance(self.core, RaftCore)

    def apply(self, entry):
        res = self.sm.apply(entry)
        self.results[entry["index"]] = (entry["term"], res)
        while len(self.results) > 1000:
            self.results.pop(next(iter(self.results)))
        pend = self.pending.pop(entry["index"], None)
        if pend and not pend[1].done():
            term, fut = pend
            # None if a later leader put another entry at this index: the request was not applied.
            fut.set_result(res if entry["term"] == term else None)
        self.ev.log("apply", entry_index=entry["index"], cmd=entry.get("cmd"))
        return res

    async def route(self, outs):
        for dest, msg in outs:
            await self.transport.send(dest, msg)

    def log_core_events(self):
        if not self.is_raft():
            return
        for event in self.core.drain_events():
            name = event.pop("event")
            # node.py logs "apply" and "role_change" itself, so the core's copies are skipped.
            if name in ("applied", "role_change"):
                continue
            # The event log's "index" is last_applied; the entry an event is about goes in entry_index.
            if "index" in event:
                event["entry_index"] = event.pop("index")
            self.ev.log(name, role=self.core.role, **event)

    def address_of(self, node_id):
        try:
            return self.cfg.address(node_id)
        except KeyError:
            # A voter added later may only be known from its CONFIG entry.
            return self.core.addresses.get(node_id, "") if self.is_raft() else ""

    async def redirect(self, msg, reply):
        lid = self.core.status().get("leader_id") or ""
        await reply(messages.redirect(self.id, lid, self.address_of(lid) if lid else "",
                                      req_id=msg.get("req_id")))

    def status_message(self, st, req_id=None):
        msg = messages.status(
            self.id,
            self.id,
            st["role"],
            st.get("term", 0),
            st["leader_id"] or "",
            st["commit_index"],
            st["last_applied"],
            req_id=req_id,
        )

        msg["body"]["state_hash"] = self.sm.state_hash()
        msg["body"]["voters"] = st.get("voters", [])

        return msg

    def client_reply(self, msg, idx, res):
        t, b, rid = msg["type"], msg["body"], msg.get("req_id")
        if t == messages.BUY:
            return messages.buy_reply(self.id, b["order_id"], res["status"], res.get("duplicate", False), idx,
                                      req_id=rid)
        if t == messages.CANCEL:
            return messages.cancel_reply(self.id, b["order_id"], res["status"], req_id=rid)
        if t == messages.ADD_STOCK:
            return messages.add_stock_reply(self.id, b["request_id"], res["status"],
                                            res.get("duplicate", False), idx, req_id=rid)
        return messages.config_reply(self.id, res["status"], self.voter_list(), req_id=rid)

    def voter_list(self):
        return [{"node_id": v, "address": self.address_of(v)} for v in self.core.status()["voters"]]

    async def handle(self, msg, reply):
        t, b = msg["type"], msg.get("body", {})
        if t in WRITE_TYPES:
            await self.write(msg, reply)
        elif t == "GET":
            st = self.core.status()
            stock = self.sm.get(b["sku"])
            await reply(messages.get_reply(self.id, b["sku"], stock if stock is not None else 0,
                                           st["last_applied"], st["role"], req_id=msg.get("req_id")))
        elif t == "STATUS_QUERY":
            await reply(self.status_message(self.core.status(), msg.get("req_id")))
        elif t == "STATUS":
            self.peers[msg["from"]] = b
        elif t == messages.JOIN and self.is_raft():
            await self.join(msg)
        else:
            now = time.monotonic()
            if t in (messages.APPEND_ENTRIES, messages.JOIN_ACK):
                self.last_contact = now
            await self.route(self.core.on_message(msg, now))
            self.log_core_events()

    async def write(self, msg, reply):
        if self.core.status()["role"] != "leader":
            return await self.redirect(msg, reply)
        if msg["type"] in (messages.ADD_VOTER, messages.REMOVE_VOTER) and self.is_raft():
            status, idx = self.change_voters(msg)
            if status == NOT_LEADER:
                return await self.redirect(msg, reply)
            if idx is None:
                # Refused, or nothing to change: the answer does not depend on the log.
                return await reply(messages.config_reply(self.id, status, self.voter_list(),
                                                         req_id=msg.get("req_id")))
        else:
            idx = self.core.propose({"cmd": msg["type"], **msg["body"]})
        if idx is None:
            return await self.redirect(msg, reply)
        term = self.core.status()["term"]
        fut = asyncio.get_running_loop().create_future()
        if idx in self.results:
            applied_term, res = self.results[idx]
            fut.set_result(res if applied_term == term else None)
        else:
            self.pending[idx] = (term, fut)
        if self.is_raft():
            # Send the new entry now instead of waiting for the next heartbeat.
            await self.route(self.core.drain_outgoing())
            self.log_core_events()
        try:
            res = await asyncio.wait_for(fut, 5.0)
        except asyncio.TimeoutError:
            self.pending.pop(idx, None)
            return
        if res is None:
            # The client retries at the new leader with the same id, which is safe.
            return await self.redirect(msg, reply)
        await reply(self.client_reply(msg, idx, res))

    def change_voters(self, msg):
        b = msg["body"]
        if msg["type"] == messages.ADD_VOTER:
            return self.core.request_add_voter(b["node_id"], b["address"])
        return self.core.request_remove_voter(b["node_id"])

    async def join(self, msg):
        rid = msg["body"]["node_id"]
        if rid not in {n.node_id for n in self.cfg.nodes}:
            # The transport can only reach nodes in the config file.
            self.ev.log("join_ignored", replica=rid)
            return
        if self.core.add_read_replica(rid):
            st = self.core.status()
            out = [(rid, messages.join_ack(self.id, st["term"], self.id, st["commit_index"]))]
        else:
            lid = self.core.leader_id or ""
            out = [(rid, messages.redirect(self.id, lid, self.address_of(lid) if lid else ""))]
        await self.route(out + self.core.drain_outgoing())
        self.log_core_events()

    def join_messages(self, now):
        """JOIN to every voter when a RaftCore read replica has not heard from a leader for a while."""
        if not self.is_raft() or self.core.role != messages.ROLE_READ_REPLICA:
            return []
        if now - self.last_contact < self.join_after or now - self.last_join < self.join_after:
            return []
        self.last_join = now
        st = self.core.status()
        join = messages.join(self.id, st["term"], self.id, self.cfg.address(self.id), self.core.last_log_index())
        return [(v, join) for v in st["voters"] if v != self.id]

    async def ticker(self):
        n = 0
        while True:
            await asyncio.sleep(self.cfg.timing.tick_ms / 1000)
            now = time.monotonic()
            await self.route(self.core.on_tick(now) + self.join_messages(now))
            self.log_core_events()
            st = self.core.status()
            if st["role"] != self.role:
                self.ev.log("role_change", old=self.role, new=st["role"])
                self.role = st["role"]
            n += 1
            if n % 20 == 0:
                peers = [v for v in self.voter_ids if v != self.id]
                await self.route([(p, self.status_message(st)) for p in peers])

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
    storage = Storage(state_dir, fsync)
    if core_cls is RaftCore:
        t = cfg.timing
        node.core = RaftCore(node_id, node.voter_ids, storage, node.apply, random.Random(),
                             heartbeat_s=t.heartbeat_ms / 1000,
                             election_timeout_s=(t.election_timeout_ms[0] / 1000, t.election_timeout_ms[1] / 1000),
                             # Spares and read replicas start as read replicas; the log decides after that.
                             is_voter=cfg.node(node_id).initial_role == ROLE_VOTER,
                             addresses={v["node_id"]: v["address"] for v in cfg.bootstrap_voters()})
    else:
        node.core = core_cls(node_id, node.voter_ids, storage, node.apply, random.Random())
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
        core_cls = RaftCore
    node = build(a.id, cfg, a.state_dir or cfg.node(a.id).data_dir, core_cls, StateMachine(), not a.no_fsync)
    await node.start()
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())