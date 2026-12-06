"""Simulated cluster with a fake clock, for testing Raft without sockets, threads or sleeping.

Nodes are plain objects with on_message(msg, now) and on_tick(now), each returning a list of
(dest_id, msg) pairs. SimCluster advances the clock, delivers messages in time order and keeps
a trace of everything that happened. Every random choice comes from the seed.
"""

import heapq
import random
from typing import Any, Callable, Iterable

from tests.sim.memory_storage import MemoryStorage

Message = dict[str, Any]
Outgoing = list[tuple[str, Message]]
NodeFactory = Callable[[str, Any, random.Random], Any]


class SimNetwork:
    """Messages in flight, with per-link delay, a drop rate, partitions and down nodes."""

    def __init__(self, rng: random.Random, delay_range: tuple[float, float] = (0.010, 0.050)) -> None:
        self.rng = rng
        self.delay_range = delay_range
        self.delays: dict[tuple[str, str], float] = {}
        self.drop_rate = 0.0
        self.groups: list[set[str]] = []
        self.down: set[str] = set()
        self.in_flight: list[tuple[float, int, str, str, Message]] = []
        self.sent = 0

    def delay(self, src: str, dest: str) -> float:
        """One-way delay of the link src -> dest, chosen once so each link stays first-in first-out."""
        if (src, dest) not in self.delays:
            self.delays[(src, dest)] = self.rng.uniform(*self.delay_range)
        return self.delays[(src, dest)]

    def set_delay(self, src: str, dest: str, seconds: float) -> None:
        self.delays[(src, dest)] = seconds

    def set_drop_rate(self, rate: float) -> None:
        self.drop_rate = rate

    def partition(self, *groups: Iterable[str]) -> None:
        """Split the network; nodes not named in any group form one more group together."""
        self.groups = [set(group) for group in groups]

    def heal(self) -> None:
        self.groups = []

    def _group_of(self, node_id: str) -> int:
        for number, group in enumerate(self.groups):
            if node_id in group:
                return number
        return -1

    def connected(self, a: str, b: str) -> bool:
        return self._group_of(a) == self._group_of(b)

    def send(self, src: str, dest: str, msg: Message, now: float) -> str | None:
        """Put msg in flight; return the reason if it is dropped instead."""
        if src in self.down or dest in self.down:
            return "down"
        if not self.connected(src, dest):
            return "partition"
        # Draw only when drops are on, so turning them on does not change the link delays.
        if self.drop_rate > 0 and self.rng.random() < self.drop_rate:
            return "drop_rate"
        self.sent += 1
        heapq.heappush(self.in_flight, (now + self.delay(src, dest), self.sent, src, dest, msg))
        return None

    def next_delivery_time(self) -> float | None:
        return self.in_flight[0][0] if self.in_flight else None

    def pop(self) -> tuple[float, str, str, Message]:
        deliver_at, _, src, dest, msg = heapq.heappop(self.in_flight)
        return deliver_at, src, dest, msg

    def remove_involving(self, node_id: str) -> list[tuple[float, str, str, Message]]:
        """Take every in-flight message from or to node_id out of the network and return them."""
        removed = [item for item in self.in_flight if node_id in (item[2], item[3])]
        self.in_flight = [item for item in self.in_flight if node_id not in (item[2], item[3])]
        heapq.heapify(self.in_flight)
        return [(deliver_at, src, dest, msg) for deliver_at, _, src, dest, msg in removed]


class SimCluster:
    """A set of nodes on a SimNetwork, driven by a fake clock."""

    def __init__(self, node_ids: list[str], seed: int, factory: NodeFactory,
                 storage_factory: Callable[[], Any] = MemoryStorage) -> None:
        self.node_ids = list(node_ids)
        self.factory = factory
        self.rng = random.Random(seed)
        self.network = SimNetwork(random.Random(self.rng.getrandbits(64)))
        self.now = 0.0
        self.trace: list[dict[str, Any]] = []
        self.storages = {node_id: storage_factory() for node_id in self.node_ids}
        self.nodes: dict[str, Any] = {}
        for node_id in self.node_ids:
            self._start(node_id)

    def _start(self, node_id: str) -> None:
        # Each start gets fresh randomness from the cluster seed, so a restarted node does not
        # repeat its earlier timeouts, and the whole run stays reproducible.
        rng = random.Random(self.rng.getrandbits(64))
        self.nodes[node_id] = self.factory(node_id, self.storages[node_id], rng)
        self._collect_events(node_id)

    def node(self, node_id: str) -> Any:
        """The live node object for node_id (KeyError if it is crashed)."""
        return self.nodes[node_id]

    def storage(self, node_id: str) -> Any:
        return self.storages[node_id]

    def record(self, node_id: str, event: str, **details: Any) -> None:
        self.trace.append({"t": self.now, "node": node_id, "event": event, **details})

    def _collect_events(self, node_id: str) -> None:
        drain = getattr(self.nodes[node_id], "drain_events", None)
        if drain is not None:
            for event in drain():
                self.record(node_id, **event)

    def _route(self, src: str, outgoing: Outgoing) -> None:
        for dest, msg in outgoing:
            self.send(src, dest, msg)

    def send(self, src: str, dest: str, msg: Message) -> None:
        """Put a message on the network as if src sent it now."""
        if dest not in self.storages:
            reason: str | None = "unknown_node"
        else:
            reason = self.network.send(src, dest, msg, self.now)
        if reason is not None:
            self.record(dest, "drop", **_message_details(src, msg), reason=reason)

    def call(self, node_id: str, method: str, *args: Any) -> Any:
        """Call a method of node_id from outside, as node.py does for a client request, and
        send the messages it queued at once."""
        node = self.nodes[node_id]
        result = getattr(node, method)(*args)
        self._collect_events(node_id)
        drain = getattr(node, "drain_outgoing", None)
        if drain is not None:
            self._route(node_id, drain())
        return result

    def propose(self, node_id: str, command: Message) -> int | None:
        """Ask node_id to propose command and send its AppendEntries at once, as node.py should."""
        return self.call(node_id, "propose", command)

    def _deliver_until(self, until: float) -> None:
        while True:
            deliver_at = self.network.next_delivery_time()
            if deliver_at is None or deliver_at > until:
                return
            deliver_at, src, dest, msg = self.network.pop()
            self.now = deliver_at
            if not self.network.connected(src, dest):
                self.record(dest, "drop", **_message_details(src, msg), reason="partition")
                continue
            self.record(dest, "deliver", **_message_details(src, msg))
            outgoing = self.nodes[dest].on_message(msg, self.now)
            self._collect_events(dest)
            self._route(dest, outgoing)

    def run_for(self, seconds: float, tick: float = 0.05) -> None:
        """Advance the clock by seconds: tick every live node every tick, deliver messages when due."""
        start = self.now
        # The small epsilon keeps 1.0 / 0.05 from rounding down to 19 ticks.
        for step in range(1, int(seconds / tick + 1e-9) + 1):
            tick_time = start + step * tick
            self._deliver_until(tick_time)
            self.now = tick_time
            for node_id in self.node_ids:
                if node_id in self.nodes:
                    outgoing = self.nodes[node_id].on_tick(self.now)
                    self._collect_events(node_id)
                    self._route(node_id, outgoing)
        self._deliver_until(start + seconds)
        self.now = start + seconds

    def crash(self, node_id: str) -> None:
        """Stop node_id: drop its in-flight messages and discard the object, but keep its storage."""
        del self.nodes[node_id]
        self.network.down.add(node_id)
        self.record(node_id, "crash")
        for _, src, dest, msg in self.network.remove_involving(node_id):
            self.record(dest, "drop", **_message_details(src, msg), reason="crash")

    def restart(self, node_id: str) -> None:
        """Start node_id again from its storage, as a process restart would."""
        self.network.down.discard(node_id)
        self.record(node_id, "restart")
        self._start(node_id)

    def partition(self, *groups: Iterable[str]) -> None:
        self.network.partition(*groups)
        self.record("-", "partition", groups=[sorted(group) for group in self.network.groups])

    def heal(self) -> None:
        self.network.heal()
        self.record("-", "heal")

    def set_drop_rate(self, rate: float) -> None:
        self.network.set_drop_rate(rate)
        self.record("-", "drop_rate", rate=rate)

    def print_trace(self, filter: Callable[[dict[str, Any]], bool] | str | None = None) -> None:
        """Print one line per trace record; filter is an event name or a predicate on the record."""
        for record in self.trace:
            if isinstance(filter, str) and record["event"] != filter:
                continue
            if callable(filter) and not filter(record):
                continue
            print(format_record(record))


def _message_details(src: str, msg: Message) -> dict[str, Any]:
    details = {"from": src, "type": msg.get("type")}
    if "term" in msg:
        details["term"] = msg["term"]
    return details


def format_record(record: dict[str, Any]) -> str:
    """One trace line: time in seconds, node, event, then the details as key=value."""
    details = " ".join(f"{key}={value}" for key, value in record.items()
                       if key not in ("t", "node", "event"))
    return f"{record['t']:8.3f}  {record['node']:<4} {record['event']:<10} {details}".rstrip()


class EchoNode:
    """Minimal node for testing the harness: answers PING with PONG and can ping its peers."""

    def __init__(self, node_id: str, peers: list[str], storage: Any, rng: random.Random,
                 ping_interval: float | None = None) -> None:
        self.node_id, self.peers, self.storage = node_id, list(peers), storage
        self.ping_interval = ping_interval
        self.next_ping = rng.uniform(0, ping_interval) if ping_interval else None
        self.seq = 0
        self.received: list[tuple[float, Message]] = []
        self.events: list[dict[str, Any]] = []

    def on_message(self, msg: Message, now: float) -> Outgoing:
        self.received.append((now, msg))
        if msg["type"] == "PING":
            return [(msg["from"], {"type": "PONG", "from": self.node_id, "body": msg["body"]})]
        return []

    def on_tick(self, now: float) -> Outgoing:
        if self.next_ping is None or now < self.next_ping:
            return []
        self.next_ping += self.ping_interval
        self.seq += 1
        self.events.append({"event": "ping", "seq": self.seq})
        ping = {"type": "PING", "from": self.node_id, "body": {"seq": self.seq}}
        return [(peer, ping) for peer in self.peers if peer != self.node_id]

    def drain_events(self) -> list[dict[str, Any]]:
        events, self.events = self.events, []
        return events
