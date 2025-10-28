"""
A simple asynchronous network abstraction for PBFT replicas.  Each replica
registers itself with a network and receives messages via an asyncio queue.
The network supports unicast and broadcast delivery and can simulate
arbitrary message delays.  This component is designed to decouple the
replicas from the underlying transport; it does not attempt to model
realistic network faults such as message reordering, duplication or loss,
though such behaviour could be added in the future.
"""

from __future__ import annotations

import asyncio
import random
from typing import Any, Dict, List, Optional, Callable, Coroutine, Tuple

from .messages import Message


class Network:
    """A simple message delivery network for replicas and clients.

    The network holds a mapping from node identifiers to asyncio queues.
    Sending a message enqueues it on the destination queue after an optional
    delay.  Broadcasting sends a copy of the message to each replica.

    Attributes:
        delay_fn: Optional function returning an awaitable for message delay.
    """

    def __init__(self,
                 delay_fn: Optional[Callable[[], float]] = None,
                 *,
                 loss_rate: float = 0.0,
                 duplicate_rate: float = 0.0,
                 event_callback: Optional[Callable[[float, Any, Any, str, str], None]] = None) -> None:
        """Create a new network.

        Args:
            delay_fn: Optional function returning a delay in seconds.  If None
                messages are delivered without delay.  A non-zero delay slows
                down message delivery and can be used to visualise traffic.
            loss_rate: Probability in [0,1] that a message is dropped.
            duplicate_rate: Probability in [0,1] that a message is delivered
                twice.
            event_callback: Optional callback invoked when a message is sent.
                The callback receives a timestamp, a best-effort sender id,
                the destination id, the message type string, and a brief
                description.  It is invoked before any simulated delay so
                observers can track events in real time.  If None, no
                callbacks are invoked.

        Note:
            The event callback is advisory; exceptions raised in the
            callback are ignored so that network behaviour is unaffected.
        """
        # Mapping from node_id to asyncio.Queue of incoming messages.
        self.queues: Dict[int, asyncio.Queue] = {}
        # Optional function that returns a delay (in seconds) before delivering
        # a message.  If None, messages are delivered immediately.
        self.delay_fn: Optional[Callable[[], float]] = delay_fn
        # Probability that a message is dropped.  Defaults to 0 (no loss).
        self.loss_rate: float = loss_rate
        # Probability that a message is duplicated.  Duplicates are
        # delivered in addition to the original message.  Defaults to 0.
        self.duplicate_rate: float = duplicate_rate
        # Optional callback for visualisation or logging of network events.
        self.event_callback: Optional[Callable[[float, Any, Any, str, str], None]] = event_callback

    def register(self, node_id: int) -> asyncio.Queue:
        """Register a node with the network and return its message queue."""
        if node_id in self.queues:
            raise ValueError(f"Node {node_id} already registered")
        q: asyncio.Queue = asyncio.Queue()
        self.queues[node_id] = q
        return q

    async def send(self, dest_id: int, message: Message) -> None:
        """Send a message to a single destination replica.  The message
        delivery may be delayed if a delay function is provided."""
        if dest_id not in self.queues:
            raise ValueError(f"Destination {dest_id} not registered")
        # Invoke the event callback before any delay to indicate a send.
        # Derive the sender id from fields on the message; not all
        # message types provide the same identifiers.  We check common
        # attributes used in PBFT messages (replica_id, primary_id,
        # client_id).  If no identifier is found, the sender is set to
        # None.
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
                # Ignore errors when inspecting attributes
                sender_id = None
            # Compose a human-readable description if the message carries an operation
            description: str = ""
            try:
                if hasattr(message, "operation") and message.operation:
                    description = str(message.operation)
            except Exception:
                description = ""
            # Determine message type name
            try:
                msg_type: str = message.msg_type
            except Exception:
                msg_type = type(message).__name__
            # Obtain current time for the event
            ts = 0.0
            try:
                import time as _time
                ts = _time.time()
            except Exception:
                ts = 0.0
            # Dispatch event to callback; ignore any exceptions
            try:
                self.event_callback(ts, sender_id, dest_id, msg_type, description)
            except Exception:
                pass
        # Simulate network delay
        delay = self.delay_fn() if self.delay_fn is not None else 0.0
        if delay > 0:
            await asyncio.sleep(delay)
        # Simulate message loss
        if self.loss_rate > 0.0 and random.random() < self.loss_rate:
            return
        # Deliver the message
        await self.queues[dest_id].put(message)
        # Optionally duplicate the message
        if self.duplicate_rate > 0.0 and random.random() < self.duplicate_rate:
            await self.queues[dest_id].put(message)

    async def broadcast(self, source_id: int, message: Message) -> None:
        """Broadcast a message to all registered replicas except possibly
        the sender.  Broadcast semantics do not include the sender by default
        in PBFT because a replica knows it sent the message; however, for
        uniformity we always enqueue the message at the sender as well.
        """
        tasks: List[Coroutine[Any, Any, None]] = []
        for dest_id in self.queues.keys():
            # Always deliver the message to each node's queue.  Replicas
            # filter messages based on the sender id and type.
            # Copy the message by reference; messages are immutable dataclasses.
            tasks.append(self.send(dest_id, message))
        await asyncio.gather(*tasks)