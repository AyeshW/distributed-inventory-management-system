import asyncio, random

from . import messages


class Transport:
    def __init__(self, node_id, cfg, eventlog=None):
        self.id, self.cfg, self.ev = node_id, cfg, eventlog
        self.queues, self.tasks, self.server, self.conns = {}, [], None, set()

    def _link(self, dest):
        delay = self.cfg.delay_ms(self.id, dest) / 1000
        drop = self.cfg.network.drop_rate if self.cfg.network.inject else 0.0
        return delay, drop

    async def start(self, on_message):
        self.on_message = on_message
        me = self.cfg.node(self.id)
        self.server = await asyncio.start_server(self._serve, "0.0.0.0", me.port)

    async def stop(self):
        for t in self.tasks:
            t.cancel()
        if self.server:
            self.server.close()
        for w in list(self.conns):
            w.close()

    def _log(self, event, **detail):
        if self.ev:
            self.ev.log(event, **detail)

    def _encode(self, msg, dest):
        try:
            return messages.encode(msg)
        except ValueError as error:
            self._log("bad_message", direction="out", dest=dest, error=str(error))
            return None

    async def _serve(self, reader, writer):
        self.conns.add(writer)

        async def reply(m):
            data = self._encode(m, "client")
            if data is not None:
                writer.write(data)
                await writer.drain()
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    msg = messages.decode(line)
                except ValueError as error:
                    self._log("bad_message", direction="in", error=str(error))
                    continue
                await self.on_message(msg, reply)
        except ConnectionError:
            pass
        finally:
            self.conns.discard(writer)
            writer.close()

    async def send(self, dest, msg):
        data = self._encode(msg, dest)
        if data is None:
            return
        delay, drop = self._link(dest)
        if random.random() < drop:
            self._log("drop", dest=dest, type=msg["type"])
            return
        q = self.queues.get(dest)
        if q is None:
            q = self.queues[dest] = asyncio.Queue()
            self.tasks.append(asyncio.create_task(self._peer_loop(dest, q)))
        q.put_nowait((data, delay))

    async def _peer_loop(self, dest, q):
        writer = None
        while True:
            data, delay = await q.get()
            if delay:
                await asyncio.sleep(delay)
            try:
                if writer is None:
                    peer = self.cfg.node(dest)
                    _, writer = await asyncio.wait_for(asyncio.open_connection(peer.host, peer.port), 1.0)
                writer.write(data)
                await writer.drain()
            except (OSError, asyncio.TimeoutError):
                if writer:
                    writer.close()
                writer = None
                while not q.empty():  # Discarding backlog, Raft tolerates loss
                    q.get_nowait()