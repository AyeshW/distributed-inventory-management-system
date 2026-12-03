import asyncio, json, random


class Transport:
    def __init__(self, node_id, cfg, eventlog=None):
        self.id, self.cfg, self.ev = node_id, cfg, eventlog
        self.queues, self.tasks, self.server, self.conns = {}, [], None, set()

    def _link(self, dest):
        l = self.cfg.get("links", {}).get(f"{self.id}->{dest}", {})
        return (l.get("delay_ms", self.cfg.get("delay_ms", 0)) / 1000,
                l.get("drop_rate", self.cfg.get("drop_rate", 0.0)))

    async def start(self, on_message):
        self.on_message = on_message
        me = self.cfg["nodes"][self.id]
        self.server = await asyncio.start_server(self._serve, me.get("bind", "0.0.0.0"), me["port"])

    async def stop(self):
        for t in self.tasks:
            t.cancel()
        if self.server:
            self.server.close()
        for w in list(self.conns):
            w.close()

    async def _serve(self, reader, writer):
        self.conns.add(writer)

        async def reply(m):
            writer.write((json.dumps(m) + "\n").encode())
            await writer.drain()
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue
                await self.on_message(msg, reply)
        except ConnectionError:
            pass
        finally:
            self.conns.discard(writer)
            writer.close()

    async def send(self, dest, msg):
        delay, drop = self._link(dest)
        if random.random() < drop:
            if self.ev:
                self.ev.log("drop", dest=dest, type=msg["type"])
            return
        q = self.queues.get(dest)
        if q is None:
            q = self.queues[dest] = asyncio.Queue()
            self.tasks.append(asyncio.create_task(self._peer_loop(dest, q)))
        q.put_nowait((msg, delay))

    async def _peer_loop(self, dest, q):
        writer = None
        while True:
            msg, delay = await q.get()
            if delay:
                await asyncio.sleep(delay)
            try:
                if writer is None:
                    a = self.cfg["nodes"][dest]
                    _, writer = await asyncio.wait_for(asyncio.open_connection(a["host"], a["port"]), 1.0)
                writer.write((json.dumps(msg) + "\n").encode())
                await writer.drain()
            except (OSError, asyncio.TimeoutError):
                if writer:
                    writer.close()
                writer = None
                while not q.empty():  # Discarding backlog, Raft tolerates loss
                    q.get_nowait()