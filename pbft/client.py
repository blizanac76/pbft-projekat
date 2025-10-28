"""
Client implementation for the PBFT protocol.  Clients issue requests to
replicas and wait for f+1 matching replies before returning the result to
the caller.  If no reply is received within a timeout, the client resends
the request to all replicas, which may trigger a view change.

Each client maintains a monotonically increasing timestamp to uniquely
identify its requests.  The client uses an asyncio queue to receive
replies from replicas via the network.
"""

from __future__ import annotations

import asyncio
import collections
from typing import Any, Dict, List, Optional, Tuple

from .messages import Request, Reply
from .network import Network


class Client:
    """A PBFT client that sends requests and waits for replies."""

    def __init__(self, client_id: str, network: Network, total_replicas: int, f: int) -> None:
        self.client_id = client_id
        self.network = network
        self.total = total_replicas
        self.f = f
        self.queue: asyncio.Queue = self.network.register(client_id)
        self.timestamp: int = 0
        # Awaited requests keyed by timestamp -> Future
        self._pending: Dict[int, asyncio.Future] = {}

    async def send_request(self, operation: Any, primary_id: int, timeout: float = 5.0) -> Any:
        """
        Send a request to the PBFT service and wait for a response.

        The client sends the request to the current primary.  If a reply
        is not received within ``timeout`` seconds (from f+1 replicas),
        the client resends the same request to **all** replicas.  This
        second broadcast allows backups to become aware of the request
        and to initiate a view change should the primary be faulty.  The
        client then waits indefinitely for f+1 matching replies.

        Args:
            operation: The operation to perform on the service (e.g.
                ("set", key, value)).
            primary_id: Identifier of the replica that is currently the
                primary.  This may change across views; the client uses
                this id only for the initial send.
            timeout: Timeout in seconds to wait for a reply before
                resending the request to all replicas.

        Returns:
            The result of the operation once f+1 matching replies have
            been received.
        """
        # Issue unique timestamp for this request
        self.timestamp += 1
        ts = self.timestamp
        req = Request(client_id=self.client_id, timestamp=ts, operation=operation)
        # Prepare future to hold the result
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending[ts] = fut
        # Start a task to collect replies
        async def collect_replies() -> None:
            replies: Dict[Any, int] = collections.Counter()
            while True:
                try:
                    msg = await self.queue.get()
                except asyncio.CancelledError:
                    break
                if isinstance(msg, Reply) and msg.timestamp == ts:
                    replies[msg.result] += 1
                    # When f+1 replicas agree, resolve the future
                    if replies[msg.result] >= self.f + 1:
                        if not fut.done():
                            fut.set_result(msg.result)
                        break
        reply_task = asyncio.create_task(collect_replies())
        try:
            # First attempt: send only to the primary
            await self.network.send(primary_id, req)
            # Wait for a reply up to the specified timeout using asyncio.wait.
            # This avoids ``asyncio.wait_for`` propagating cancellation of the
            # future as a TimeoutError.
            done, pending = await asyncio.wait({fut}, timeout=timeout)
            if fut in done:
                # If the future completed within the timeout, return its result.
                if fut.cancelled():
                    raise asyncio.CancelledError
                return fut.result()
            # Timeout expired: resend the request to all replicas.
            await self.network.broadcast(self.client_id, req)
            # Wait indefinitely for the result.  If this await is cancelled
            # by an outer timeout, propagate the cancellation unless the
            # future has already completed successfully.
            try:
                result = await fut
                return result
            except asyncio.CancelledError:
                if fut.done() and not fut.cancelled():
                    return fut.result()
                raise
        finally:
            # Clean up reply collection task
            reply_task.cancel()
            try:
                await reply_task
            except asyncio.CancelledError:
                pass
            self._pending.pop(ts, None)
