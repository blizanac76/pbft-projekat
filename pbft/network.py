"""
jednostavna asinhrona mreza za pbft replike; svaka replika se registruje i prima poruke preko asyncio reda, podrzava slanje jednoj ili svim replikama i moze da simulira kasnjenje poruka; ne modeluje stvarne greske mreze kao duplikate ili gubitke
"""

from __future__ import annotations

import asyncio
import random
from typing import Any, Dict, List, Optional, Callable, Coroutine, Tuple

from .messages import Message


class Network:
    """jednostavna mreza za slanje poruka replikama i klijentima; cuva mapu idjeva ka asyncio redovima i salje poruke sa opcionalnim kasnjenjem ili kopije svim replikama

    """

    def __init__(self,
                 delay_fn: Optional[Callable[[], float]] = None,
                 *,
                 loss_rate: float = 0.0,
                 duplicate_rate: float = 0.0,
                 event_callback: Optional[Callable[[float, Any, Any, str, str], None]] = None) -> None:
        
        self.queues: Dict[int, asyncio.Queue] = {}
        self.delay_fn: Optional[Callable[[], float]] = delay_fn
        self.loss_rate: float = loss_rate
        self.duplicate_rate: float = duplicate_rate
        self.event_callback: Optional[Callable[[float, Any, Any, str, str], None]] = event_callback

    def register(self, node_id: int) -> asyncio.Queue:
        if node_id in self.queues:
            raise ValueError(f"Node {node_id} already registered")
        q: asyncio.Queue = asyncio.Queue()
        self.queues[node_id] = q
        return q

    async def send(self, dest_id: int, message: Message) -> None:
        if dest_id not in self.queues:
            raise ValueError(f"Destination {dest_id} not registered")
        if self.event_callback is not None:
            sender_id: Any = None
            try:
                if hasattr(message, "replica_id") and getattr(message, "replica_id") is not None:
                    sender_id = getattr(message, "replica_id")
                elif hasattr(message, "primary_id") and getattr(message, "primary_id") is not None:
                    sender_id = getattr(message, "primary_id")
                elif hasattr(message, "client_id") and getattr(message, "client_id") is not None:
                    sender_id = getattr(message, "client_id")
            except Exception:
                sender_id = None
            description: str = ""
            try:
                if hasattr(message, "operation") and message.operation:
                    description = str(message.operation)
            except Exception:
                description = ""
            try:
                msg_type: str = message.msg_type
            except Exception:
                msg_type = type(message).__name__
            ts = 0.0
            try:
                import time as _time
                ts = _time.time()
            except Exception:
                ts = 0.0
            try:
                self.event_callback(ts, sender_id, dest_id, msg_type, description)
            except Exception:
                pass
        delay = self.delay_fn() if self.delay_fn is not None else 0.0
        if delay > 0:
            await asyncio.sleep(delay)
        if self.loss_rate > 0.0 and random.random() < self.loss_rate:
            return
        await self.queues[dest_id].put(message)
        if self.duplicate_rate > 0.0 and random.random() < self.duplicate_rate:
            await self.queues[dest_id].put(message)

    async def broadcast(self, source_id: int, message: Message) -> None:
        tasks: List[Coroutine[Any, Any, None]] = []
        for dest_id in self.queues.keys():
            tasks.append(self.send(dest_id, message))
        await asyncio.gather(*tasks)