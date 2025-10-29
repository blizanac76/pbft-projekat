"""
klijent salje zahtev replikama i ceka f+1 isti odgovor ako ne stigne na vreme, ponovo salje svim replikama uz jedinstven timestamp
"""

from __future__ import annotations

import asyncio
import collections
from typing import Any, Dict, List, Optional, Tuple

from .messages import Request, Reply
from .network import Network


class Client:

    def __init__(self, client_id: str, network: Network, total_replicas: int, f: int) -> None:
        self.client_id = client_id
        self.network = network
        self.total = total_replicas
        self.f = f
        self.queue: asyncio.Queue = self.network.register(client_id)
        self.timestamp: int = 0
        self._pending: Dict[int, asyncio.Future] = {}

    async def send_request(self, operation: Any, primary_id: int, timeout: float = 5.0) -> Any:
        """
        klijent salje zahtev primarnoj repliki, ako nema odgovora u roku, salje svima i ceka f+1 ista odgovora
        """
        self.timestamp += 1
        ts = self.timestamp
        req = Request(client_id=self.client_id, timestamp=ts, operation=operation)
       
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending[ts] = fut

        async def collect_replies() -> None:
            replies: Dict[Any, int] = collections.Counter()
            while True:
                try:
                    msg = await self.queue.get()
                except asyncio.CancelledError:
                    break
                if isinstance(msg, Reply) and msg.timestamp == ts:
                    replies[msg.result] += 1
                    if replies[msg.result] >= self.f + 1:
                        if not fut.done():
                            fut.set_result(msg.result)
                        break
        reply_task = asyncio.create_task(collect_replies())
        try:
            await self.network.send(primary_id, req)
            #ceka odgovor do zadatog roka koristeci asyncio.wait da izbegne timeout gresku
            done, pending = await asyncio.wait({fut}, timeout=timeout)
            if fut in done:
                if fut.cancelled():
                    raise asyncio.CancelledError
                return fut.result()
            # Timeout expired: salje request svima
            await self.network.broadcast(self.client_id, req)
            #ceka rezultat bez limita i prenosi otkazivanje samo ako rezultat nije vec gotov
            try:
                result = await fut
                return result
            except asyncio.CancelledError:
                if fut.done() and not fut.cancelled():
                    return fut.result()
                raise
        finally:#ocisti zadatak koji skuplja odgovore
            reply_task.cancel()
            try:
                await reply_task
            except asyncio.CancelledError:
                pass
            self._pending.pop(ts, None)
