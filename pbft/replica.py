"""
Implements a simplified Practical Byzantine Fault Tolerant (PBFT) replica.  A
PBFT replica runs a deterministic state machine and coordinates with other
replicas to agree on the order of client requests even in the presence of
Byzantine faults.  The implementation follows the algorithm described in
Castro and Liskov's 1999 paper but simplifies certain aspects (e.g.
cryptographic signatures) for pedagogical purposes.

Key properties of the algorithm implemented here:

* **Safety**: at most one value is chosen for each sequence number, and
  replicas agree on that value across views.
* **Liveness**: assuming fewer than `f` faulty replicas out of `3f+1` total,
  requests from non‑faulty clients will eventually be processed.

This implementation supports view changes to replace a faulty primary and
periodic checkpoints to prune the log.  The network delivers messages via
asyncio and this module uses asyncio tasks to process messages concurrently.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Set

from .messages import (
    Message,
    Request,
    PrePrepare,
    Prepare,
    Commit,
    Reply,
    Checkpoint,
    ViewChange,
    NewView,
    digest_request,
)
from .network import Network


class Replica:
    """Represents a single PBFT replica.

    The replica maintains its own copy of the service state and participates
    in the PBFT protocol by processing messages from clients and other
    replicas.  To use a replica, register its queue with a :class:`Network`
    and start its message processing loop by calling ``start()``.  The
    simulation is cooperative; the event loop must be running for the
    replica to function correctly.
    """

    # Number of operations after which a checkpoint is taken.
    CHECKPOINT_INTERVAL: int = 10
    # Size of the log window; watermarks span [low_watermark, high_watermark].
    LOG_WINDOW: int = 100
    # Timeout (in seconds) used to suspect the primary and trigger a view change.
    REQUEST_TIMEOUT: float = 0.5

    def __init__(self, replica_id: int, total_replicas: int, network: Network, client_ids: Optional[List[str]] = None) -> None:
        self.id = replica_id
        self.total = total_replicas
        self.f = (self.total - 1) // 3
        assert self.total >= 3 * self.f + 1, "Total replicas must be at least 3f+1"
        self.network = network
        # Message queue for incoming messages
        self.queue: asyncio.Queue = self.network.register(self.id)
        # Set of client identifiers; used to route replies to the correct client queues
        self.client_ids: Set[str] = set(client_ids or [])

        # PBFT state
        self.view: int = 0  # current view
        self.seq_no: int = 0  # sequence number assigned by the primary
        self.low_watermark: int = 0
        self.high_watermark: int = self.LOG_WINDOW
        self.last_executed: int = 0  # last sequence number executed
        # Application state: a simple dictionary mapping keys to values
        self.state: Dict[str, Any] = {}
        # Stable checkpoint: tuple (seq_no, state_digest)
        self.stable_checkpoint: Tuple[int, str] = (0, self._digest_state())
        # Mapping from sequence number to log entry
        self.log: Dict[int, "Replica.LogEntry"] = {}
        # Checkpoint acks: (seq_no, digest) -> set(replica_id)
        self.checkpoint_acks: Dict[Tuple[int, str], Set[int]] = {}

        # Last reply sent to each client to enforce at‑most once semantics
        self.last_reply: Dict[str, int] = {}

        # Mapping of request digests to assigned sequence numbers on the primary.
        # Used to avoid assigning multiple sequence numbers to the same
        # client request when the client resends the request (either because
        # of retries or as part of a view change).  Only the primary
        # consults this mapping.
        self.assigned_requests: Dict[str, int] = {}

        # Buffer of client requests that have been forwarded to the primary but
        # not yet assigned a sequence number.  Mapping from request digest
        # to the Request object.  This allows the new primary to repropose
        # pending requests after a view change, ensuring liveness when the
        # old primary was faulty and failed to order them.
        self.pending_client_requests: Dict[str, Request] = {}

        # Timeout and view change
        self.pending_requests: Dict[str, float] = {}  # digest -> time when first seen
        self.view_change_task: Optional[asyncio.Task] = None
        self.view_change_in_progress: bool = False
        self.received_view_changes: Dict[int, List[ViewChange]] = {}  # new_view -> list of view change messages

        # Background tasks
        self._tasks: List[asyncio.Task] = []
        self._running: bool = False

    @property
    def primary_id(self) -> int:
        return self.view % self.total

    def _digest_state(self) -> str:
        """Compute a digest of the current state for checkpointing."""
        state_json = json.dumps(self.state, sort_keys=True).encode("utf-8")
        return hashlib.sha256(state_json).hexdigest()

    @dataclass
    class LogEntry:
        seq_no: int
        view: int
        digest: str
        request: Optional[Request]
        pre_prepare: Optional[PrePrepare] = None
        prepares: Set[int] = field(default_factory=set)  # replica ids
        commits: Set[int] = field(default_factory=set)  # replica ids
        prepared: bool = False
        committed: bool = False
        executed: bool = False

    async def start(self) -> None:
        """Start processing messages.  Spawns the main processing task and
        schedule a periodic timeout check task."""
        if self._running:
            return
        self._running = True
        # Launch the main message processing loop
        self._tasks.append(asyncio.create_task(self._process_messages()))
        # Launch a task to monitor pending requests and trigger view changes
        self._tasks.append(asyncio.create_task(self._timeout_monitor()))

    async def stop(self) -> None:
        """Stop the replica and cancel background tasks."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        self._tasks.clear()

    async def _process_messages(self) -> None:
        """Main loop: process incoming messages until stopped."""
        while self._running:
            try:
                msg: Message = await self.queue.get()
            except asyncio.CancelledError:
                break
            await self._handle_message(msg)

    async def _timeout_monitor(self) -> None:
        """Monitor pending requests and trigger view change on timeout."""
        try:
            while self._running:
                await asyncio.sleep(0.1)
                now = asyncio.get_event_loop().time()
                # Check pending requests for which we haven't prepared/committed in time
                for digest, start_time in list(self.pending_requests.items()):
                    if now - start_time > self.REQUEST_TIMEOUT and not self.view_change_in_progress:
                        # Suspect primary; initiate view change
                        await self._initiate_view_change()
                        break
        except asyncio.CancelledError:
            pass

    async def _handle_message(self, msg: Message) -> None:
        """Dispatch incoming messages to the appropriate handler based on type."""
        # Verify MAC signature on the message.  If verification fails, ignore
        # the message.  In a full implementation we might log or alert
        # about authentication failures.
        try:
            if hasattr(msg, "verify") and not msg.verify():
                return
        except Exception:
            # Malformed message; ignore
            return
        if isinstance(msg, Request):
            await self._handle_request(msg)
        elif isinstance(msg, PrePrepare):
            await self._handle_pre_prepare(msg)
        elif isinstance(msg, Prepare):
            await self._handle_prepare(msg)
        elif isinstance(msg, Commit):
            await self._handle_commit(msg)
        elif isinstance(msg, Checkpoint):
            await self._handle_checkpoint(msg)
        elif isinstance(msg, ViewChange):
            await self._handle_view_change(msg)
        elif isinstance(msg, NewView):
            await self._handle_new_view(msg)
        else:
            # Unknown message types are ignored
            pass

    # ---------------------------------------------------------------------
    # Message Handlers
    # ---------------------------------------------------------------------

    async def _handle_request(self, msg: Request) -> None:
        """Handle a client request.  Only the primary assigns a sequence number
        and multicasts a PRE-PREPARE message.  Backups that receive a
        request directly from the client will forward it to the primary.
        """
        # Discard duplicate requests (client uses increasing timestamp)
        if self.last_reply.get(msg.client_id, -1) >= msg.timestamp:
            return

        digest = msg.digest()
        # Record the time we first saw this request for timeout detection
        if digest not in self.pending_requests:
            self.pending_requests[digest] = asyncio.get_event_loop().time()

        if self.id != self.primary_id:
            # Backup forwards the request to the primary and records it in
            # ``pending_client_requests`` so that it can be reproposed in a
            # future view if the primary fails.  Do not overwrite existing
            # buffered requests with the same digest (client retries).
            d = digest
            if d not in self.pending_client_requests:
                self.pending_client_requests[d] = msg
            await self.network.send(self.primary_id, msg)
            return
        # Primary: assign next sequence number within watermarks
        # Avoid assigning multiple sequence numbers to the same client request.
        # If we have already assigned a sequence number to this digest, do not
        # create a new pre-prepare; instead, do nothing and rely on the
        # existing pre-prepare already in the log.
        if digest in self.assigned_requests:
            return
        self.seq_no += 1
        seq = self.seq_no
        # Ensure sequence number within watermarks
        if seq < self.low_watermark or seq > self.high_watermark:
            # Sequence number outside window; ignore for simplicity
            return
        # Record the assignment
        self.assigned_requests[digest] = seq
        # Remove from pending buffer (if present)
        self.pending_client_requests.pop(digest, None)
        # Build PRE-PREPARE
        pre_prepare = PrePrepare(
            view=self.view,
            seq_no=seq,
            digest=digest,
            request=msg,
            primary_id=self.id,
        )
        # Add log entry locally
        entry = self.LogEntry(seq_no=seq, view=self.view, digest=digest, request=msg)
        entry.pre_prepare = pre_prepare
        # Primary counts as sending its own PREPARE
        entry.prepares.add(self.id)
        self.log[seq] = entry
        # Broadcast the pre-prepare to all replicas (including ourselves)
        await self.network.broadcast(self.id, pre_prepare)
        # Primary broadcasts PREPARE as well
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        await self.network.broadcast(self.id, prepare)

    async def _handle_pre_prepare(self, msg: PrePrepare) -> None:
        """Handle a PRE-PREPARE message from the primary.  Validate and,
        if accepted, record it and send a PREPARE message to all replicas.
        """
        # Only accept messages for the current view
        if msg.view != self.view:
            return
        # Only accept from the primary
        if msg.primary_id != self.primary_id:
            return
        seq = msg.seq_no
        digest = msg.digest
        # Verify the embedded request's signature as well; reject if invalid
        if hasattr(msg.request, "verify") and not msg.request.verify():
            return
        # Check sequence number within watermarks
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        # Verify digest matches request
        if digest != msg.request.digest():
            return
        # If we already have a log entry for this sequence
        entry = self.log.get(seq)
        if entry:
            # If digest differs, ignore (cannot accept conflicting pre-prepares)
            if entry.digest != digest:
                return
            # If already recorded pre-prepare, ignore duplicate
            if entry.pre_prepare is not None:
                return
            # Otherwise fill in pre_prepare
            entry.pre_prepare = msg
            entry.request = msg.request
        else:
            # Create new log entry
            entry = self.LogEntry(seq_no=seq, view=msg.view, digest=digest, request=msg.request)
            entry.pre_prepare = msg
            self.log[seq] = entry
        # Accept and record the time we saw this request digest
        d = digest
        if d not in self.pending_requests:
            self.pending_requests[d] = asyncio.get_event_loop().time()
        # Send prepare to all
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        # Add our own prepare
        entry.prepares.add(self.id)
        await self.network.broadcast(self.id, prepare)

        # Update our highest sequence number known so that we can execute
        # committed requests even if we are not the primary.  Without this
        # update backups would keep ``self.seq_no`` at 0 and never execute
        # committed requests.
        if seq > self.seq_no:
            self.seq_no = seq

    async def _handle_prepare(self, msg: Prepare) -> None:
        """Handle a PREPARE message from another replica."""
        # Ensure view matches
        if msg.view != self.view:
            return
        seq = msg.seq_no
        digest = msg.digest
        # Sequence outside watermarks: ignore
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        # Retrieve or create log entry
        entry = self.log.get(seq)
        if entry is None:
            # Without pre-prepare we cannot validate digest; ignore
            return
        # Check digest matches pre-prepare
        if entry.digest != digest:
            return
        # Record this prepare from the replica id
        entry.prepares.add(msg.replica_id)
        # Check if prepared condition met and not yet flagged
        if not entry.prepared and len(entry.prepares) >= 2 * self.f:
            entry.prepared = True
            # Broadcast commit
            commit = Commit(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
            # Add our own commit
            entry.commits.add(self.id)
            await self.network.broadcast(self.id, commit)

    async def _handle_commit(self, msg: Commit) -> None:
        """Handle a COMMIT message from another replica.  When 2f+1 commits
        are received, mark the request as committed and execute it in order.
        """
        if msg.view != self.view:
            return
        seq = msg.seq_no
        digest = msg.digest
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        entry = self.log.get(seq)
        if entry is None:
            return
        if entry.digest != digest:
            return
        entry.commits.add(msg.replica_id)
        # Commit-local: commit when we have 2f+1 commits (including ours)
        if not entry.committed and len(entry.commits) >= 2 * self.f + 1:
            entry.committed = True
            # Remove pending request timer
            self.pending_requests.pop(entry.digest, None)
            # Update highest known sequence number to enable execution
            if seq > self.seq_no:
                self.seq_no = seq
            # Try to execute committed entries in order
            await self._execute_committed()
            # Remove from pending buffer
            self.pending_client_requests.pop(entry.digest, None)

    async def _execute_committed(self) -> None:
        """Execute committed operations in sequence order as far as possible."""
        # Iterate from last_executed+1 upwards while entries are committed and not executed
        seq = self.last_executed + 1
        while seq <= self.seq_no:
            entry = self.log.get(seq)
            if entry is None or not entry.committed or entry.executed:
                break
            # Ensure entry.request is present
            if not entry.request:
                break
            # Execute
            result = self._execute_operation(entry.request.operation)
            entry.executed = True
            self.last_executed = seq
            # Send reply to client
            reply = Reply(
                view=self.view,
                timestamp=entry.request.timestamp,
                client_id=entry.request.client_id,
                replica_id=self.id,
                result=result,
            )
            # Update last reply record
            self.last_reply[entry.request.client_id] = entry.request.timestamp
            await self.network.send(entry.request.client_id, reply)
            # Possibly take a checkpoint
            if seq % self.CHECKPOINT_INTERVAL == 0:
                await self._broadcast_checkpoint(seq)
            seq += 1

    def _execute_operation(self, operation: Any) -> Any:
        """Apply a client operation to the state machine and return the result.

        Supported operations are tuples of the form ("set", key, value),
        ("get", key) and ("increment", key).  Users may also supply a
        callable that takes the current state dict and returns a new state
        and a result.  For unsupported operations a NotImplementedError is
        raised.
        """
        if isinstance(operation, tuple):
            op = operation[0]
            if op == "set":
                _, key, value = operation
                self.state[key] = value
                return value
            elif op == "get":
                _, key = operation
                return self.state.get(key)
            elif op == "increment":
                _, key = operation
                current = self.state.get(key, 0)
                if not isinstance(current, (int, float)):
                    current = 0
                new_val = current + 1
                self.state[key] = new_val
                return new_val
        elif callable(operation):
            new_state, result = operation(self.state)
            self.state = new_state
            return result
        raise NotImplementedError(f"Unsupported operation: {operation}")

    async def _broadcast_checkpoint(self, seq_no: int) -> None:
        """Broadcast a checkpoint message for the given sequence number."""
        state_digest = self._digest_state()
        checkpoint_msg = Checkpoint(view=self.view, seq_no=seq_no, state_digest=state_digest, replica_id=self.id)
        # Record our own checkpoint ack
        key = (seq_no, state_digest)
        acks = self.checkpoint_acks.setdefault(key, set())
        acks.add(self.id)
        await self.network.broadcast(self.id, checkpoint_msg)

    async def _handle_checkpoint(self, msg: Checkpoint) -> None:
        """Handle a checkpoint message from a replica.  When 2f+1 replicas
        report the same checkpoint, it becomes stable and we can trim the log.
        """
        seq = msg.seq_no
        if seq <= self.stable_checkpoint[0]:
            return
        key = (msg.seq_no, msg.state_digest)
        # Record ack
        acks = self.checkpoint_acks.setdefault(key, set())
        acks.add(msg.replica_id)
        # Check if threshold reached
        if len(acks) >= 2 * self.f + 1:
            # Mark checkpoint as stable
            self.stable_checkpoint = key
            # Update watermarks
            self.low_watermark = seq
            self.high_watermark = self.low_watermark + self.LOG_WINDOW
            # Discard log entries below low watermark
            to_delete = [s for s in self.log.keys() if s <= self.low_watermark]
            for s in to_delete:
                del self.log[s]
            # Discard pending requests for below checkpoint
            self.pending_requests = {d: t for d, t in self.pending_requests.items() if self.log.get(self._seq_of_digest(d))}

    def _seq_of_digest(self, digest: str) -> int:
        """Return the sequence number of a digest if it is present in the log, or
        -1 if unknown."""
        for seq, entry in self.log.items():
            if entry.digest == digest:
                return seq
        return -1

    # ---------------------------------------------------------------------
    # View Change
    # ---------------------------------------------------------------------
    async def _initiate_view_change(self) -> None:
        """Initiate a view change by sending a VIEW-CHANGE message.  This
        method is invoked when the replica suspects the primary is faulty.
        It increments the view, summarises its current state, and resets
        timeouts.  The new primary will assemble a NEW-VIEW message.
        """
        if self.view_change_in_progress:
            return
        self.view_change_in_progress = True
        new_view = self.view + 1
        # Collect prepared entries beyond stable checkpoint
        prepared_list: List[Tuple[int, str, int, Optional[Request], List[int]]] = []
        # Only include entries for which prepared is true
        for seq, entry in self.log.items():
            if seq > self.stable_checkpoint[0] and entry.prepared:
                # store (seq, digest, view, request, prepare_senders)
                prepared_list.append((seq, entry.digest, entry.view, entry.request, list(entry.prepares)))
        # Compose view-change message
        vc_prepared: List[Tuple[int, str, int, List[int]]] = [
            (seq, digest, v, prepares)
            for (seq, digest, v, _req, prepares) in prepared_list
        ]
        vc = ViewChange(
            new_view=new_view,
            last_seq_no=self.last_executed,
            stable_checkpoint=self.stable_checkpoint,
            prepared=vc_prepared,
            replica_id=self.id,
        )
        # Record our own message for new_view
        self.received_view_changes.setdefault(new_view, []).append(vc)
        # Broadcast to all replicas including ourselves
        await self.network.broadcast(self.id, vc)
        # Reset pending requests to avoid repeated timeouts
        self.pending_requests.clear()

    async def _handle_view_change(self, msg: ViewChange) -> None:
        """Handle a VIEW-CHANGE message.  When enough messages for a given
        new view are collected, the new primary assembles and broadcasts a
        NEW-VIEW message.
        """
        new_view = msg.new_view
        if new_view <= self.view:
            return
        # Record view change message
        vlist = self.received_view_changes.setdefault(new_view, [])
        # Ignore duplicate messages from same replica
        if any(vc.replica_id == msg.replica_id for vc in vlist):
            return
        vlist.append(msg)
        # If we are the new primary and have enough view-change messages
        if self.id == (new_view % self.total):
            # Need 2f other view-change messages plus our own (i.e. >=2f+1 total)
            if len(vlist) >= 2 * self.f:
                # Build NEW-VIEW message; add our own view-change if not present
                if not any(vc.replica_id == self.id for vc in vlist):
                    # Compose our own view-change for this view
                    # prepared list replicates from our current log
                    prepared_list: List[Tuple[int, str, int, Optional[Request], List[int]]] = []
                    for seq, entry in self.log.items():
                        if seq > self.stable_checkpoint[0] and entry.prepared:
                            prepared_list.append((seq, entry.digest, entry.view, entry.request, list(entry.prepares)))
                    own_vc_prepared: List[Tuple[int, str, int, List[int]]] = [
                        (seq, digest, v, prepares) for (seq, digest, v, _req, prepares) in prepared_list
                    ]
                    own_vc = ViewChange(
                        new_view=new_view,
                        last_seq_no=self.last_executed,
                        stable_checkpoint=self.stable_checkpoint,
                        prepared=own_vc_prepared,
                        replica_id=self.id,
                    )
                    vlist.append(own_vc)
                # Choose sequences to include
                # Determine min_s = highest stable checkpoint among view-change messages
                min_s = max(vc.stable_checkpoint[0] for vc in vlist)
                # Determine max_s = max sequence number in prepared messages
                # Determine max_s = maximum sequence number in prepared messages
                max_s = max(
                    [p[0] for vc in vlist for p in vc.prepared] + [min_s]
                )
                # Build the pre-prepare set for the new view
                new_pre_prepares: List[PrePrepare] = []
                for s in range(min_s + 1, max_s + 1):
                    # Find prepared triples for this seq with highest view
                    selected: Optional[Tuple[int, str, int, Optional[Request]]] = None
                    for vc in vlist:
                        for p in vc.prepared:
                            seq, digest, v, prepare_senders = p
                            # Only consider proofs with sufficient prepare senders
                            if seq == s and len(prepare_senders) >= 2 * self.f:
                                # We also need to find the request to reissue
                                entry = self.log.get(seq)
                                request = entry.request if entry else None
                                if selected is None or v > selected[2]:
                                    selected = (seq, digest, v, request)
                    if selected is not None:
                        seq_sel, digest_sel, v_sel, request_sel = selected
                        pre_prepare = PrePrepare(
                            view=new_view,
                            seq_no=seq_sel,
                            digest=digest_sel,
                            request=request_sel if request_sel is not None else Request(
                                client_id="_null_", timestamp=0, operation=("noop", None)
                            ),
                            primary_id=self.id,
                        )
                        new_pre_prepares.append(pre_prepare)
                    else:
                        # Fill gap with null request
                        pre_prepare = PrePrepare(
                            view=new_view,
                            seq_no=s,
                            digest=hashlib.sha256(b"null").hexdigest(),
                            request=Request(client_id="_null_", timestamp=0, operation=("noop", None)),
                            primary_id=self.id,
                        )
                        new_pre_prepares.append(pre_prepare)
                # Compose NEW-VIEW message
                new_view_msg = NewView(
                    view=new_view,
                    view_changes=vlist.copy(),
                    pre_prepares=new_pre_prepares,
                    primary_id=self.id,
                )
                # Broadcast NEW-VIEW
                await self.network.broadcast(self.id, new_view_msg)

    async def _handle_new_view(self, msg: NewView) -> None:
        """Handle a NEW-VIEW message from the new primary.  Install the new
        view, update the log with the provided pre-prepares, and resume
        normal operation in the new view.  This implementation performs
        minimal validation for simplicity.
        """
        new_view = msg.view
        if new_view <= self.view:
            return
        # Install new view
        self.view = new_view
        self.view_change_in_progress = False
        self.received_view_changes.pop(new_view, None)
        # Update primary
        # Load pre-prepares
        for pre_prepare in msg.pre_prepares:
            seq = pre_prepare.seq_no
            # Only install if sequence within watermarks
            if seq < self.low_watermark or seq > self.high_watermark:
                continue
            # Insert into log if absent
            entry = self.log.get(seq)
            if entry is None:
                entry = self.LogEntry(seq_no=seq, view=new_view, digest=pre_prepare.digest, request=pre_prepare.request)
                self.log[seq] = entry
            # For existing entries, update if digest matches or if entry missing pre-prepare
            if entry.pre_prepare is None:
                entry.pre_prepare = pre_prepare
                entry.digest = pre_prepare.digest
                entry.request = pre_prepare.request
            # Since this is a new view, resets prepare and commit sets
            entry.prepares = set()
            entry.commits = set()
            entry.prepared = False
            entry.committed = False
            entry.executed = False if seq > self.last_executed else entry.executed
        # Reset sequence number for primary to highest seq
        if self.id == self.primary_id:
            self.seq_no = max(self.log.keys(), default=self.last_executed)
        # After installing new view, if we are the new primary, repropose any
        # pending client requests that were never ordered in the previous view.
        if self.id == self.primary_id:
            # Copy to avoid modification during iteration
            pending = list(self.pending_client_requests.values())
            for req in pending:
                # Treat as a new request as primary
                # This call assigns a sequence number and broadcasts pre-prepare
                await self._handle_request(req)
        # After installing new view, send prepare for each pre-prepare we have
        for pre_prepare in msg.pre_prepares:
            # skip if we are the primary; we'll reissue pre-prepares and prepares
            if pre_prepare.seq_no < self.low_watermark or pre_prepare.seq_no > self.high_watermark:
                continue
            # Accept the pre-prepare (simulate handle_pre_prepare) and send prepare
            entry = self.log.get(pre_prepare.seq_no)
            if entry:
                # Add own prepare
                entry.prepares.add(self.id)
                prepare = Prepare(view=self.view, seq_no=pre_prepare.seq_no, digest=pre_prepare.digest, replica_id=self.id)
                await self.network.broadcast(self.id, prepare)

    # ---------------------------------------------------------------------
    # Utility methods for tests
    # ---------------------------------------------------------------------
    def get_state(self) -> Dict[str, Any]:
        """Return a copy of the service state for inspection."""
        return dict(self.state)

    def is_primary(self) -> bool:
        return self.id == self.primary_id
