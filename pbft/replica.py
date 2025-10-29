"""
pojednostavljena pbft replika  dogovara se sa ostalim replikama o redosledu zahteva cak i kad neke rade pogresno; zasnovana je na castro-liskov algoritmu iz 1999 ali su kriptografski delovi uprosceni radi lakseg razumevanja.


podrzava promenu view-a kad je primarni neispravan i checkpointove za ciscenje loga; koristi asyncio mrezu i zadatke za paralelnu obradu poruka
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
    """predstavlja jednu pbft repliku koja cuva sopstveno stanje  i ucestvuje u pbft protokolu obradom poruka klijenata i drugih replika; koristi se tako sto se registruje njen red u mrezi i pokrene obrada poruka pozivom start(); zahteva pokrenut asyncio loop da bi radila"""

    CHECKPOINT_INTERVAL: int = 10
    LOG_WINDOW: int = 100
    REQUEST_TIMEOUT: float = 0.5

    def __init__(self, replica_id: int, total_replicas: int, network: Network, client_ids: Optional[List[str]] = None) -> None:
        self.id = replica_id
        self.total = total_replicas
        self.f = (self.total - 1) // 3
        assert self.total >= 3 * self.f + 1, "Total replicas must be at least 3f+1"
        self.network = network
        self.queue: asyncio.Queue = self.network.register(self.id)
        self.client_ids: Set[str] = set(client_ids or [])

        self.view: int = 0  
        self.seq_no: int = 0  
        self.low_watermark: int = 0
        self.high_watermark: int = self.LOG_WINDOW
        self.last_executed: int = 0  
        self.state: Dict[str, Any] = {}
        self.stable_checkpoint: Tuple[int, str] = (0, self._digest_state())
        self.log: Dict[int, "Replica.LogEntry"] = {}
        self.checkpoint_acks: Dict[Tuple[int, str], Set[int]] = {}

        self.last_reply: Dict[str, int] = {}

        self.assigned_requests: Dict[str, int] = {}

        self.pending_client_requests: Dict[str, Request] = {}

        self.pending_requests: Dict[str, float] = {}  
        self.view_change_task: Optional[asyncio.Task] = None
        self.view_change_in_progress: bool = False
        self.received_view_changes: Dict[int, List[ViewChange]] = {} 
        self._tasks: List[asyncio.Task] = []
        self._running: bool = False

    @property
    def primary_id(self) -> int:
        return self.view % self.total

    def _digest_state(self) -> str:
        state_json = json.dumps(self.state, sort_keys=True).encode("utf-8")
        return hashlib.sha256(state_json).hexdigest()

    @dataclass
    class LogEntry:
        seq_no: int
        view: int
        digest: str
        request: Optional[Request]
        pre_prepare: Optional[PrePrepare] = None
        prepares: Set[int] = field(default_factory=set)  
        commits: Set[int] = field(default_factory=set)  
        prepared: bool = False
        committed: bool = False
        executed: bool = False

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._tasks.append(asyncio.create_task(self._process_messages()))
        self._tasks.append(asyncio.create_task(self._timeout_monitor()))

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        self._tasks.clear()

    async def _process_messages(self) -> None:
        while self._running:
            try:
                msg: Message = await self.queue.get()
            except asyncio.CancelledError:
                break
            await self._handle_message(msg)

    async def _timeout_monitor(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(0.1)
                now = asyncio.get_event_loop().time()
                for digest, start_time in list(self.pending_requests.items()):
                    if now - start_time > self.REQUEST_TIMEOUT and not self.view_change_in_progress:
                        await self._initiate_view_change()
                        break
        except asyncio.CancelledError:
            pass

    async def _handle_message(self, msg: Message) -> None:
        try:
            if hasattr(msg, "verify") and not msg.verify():
                return
        except Exception:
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
            pass

    # ---------------------------------------------------------------------
    # Message Handlers 123
    # ---------------------------------------------------------------------

    async def _handle_request(self, msg: Request) -> None:
     
        if self.last_reply.get(msg.client_id, -1) >= msg.timestamp:
            return

        digest = msg.digest()
        if digest not in self.pending_requests:
            self.pending_requests[digest] = asyncio.get_event_loop().time()

        if self.id != self.primary_id:
            d = digest
            if d not in self.pending_client_requests:
                self.pending_client_requests[d] = msg
            await self.network.send(self.primary_id, msg)
            return
        if digest in self.assigned_requests:
            return
        self.seq_no += 1
        seq = self.seq_no
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        self.assigned_requests[digest] = seq
        self.pending_client_requests.pop(digest, None)
        pre_prepare = PrePrepare(
            view=self.view,
            seq_no=seq,
            digest=digest,
            request=msg,
            primary_id=self.id,
        )
        entry = self.LogEntry(seq_no=seq, view=self.view, digest=digest, request=msg)
        entry.pre_prepare = pre_prepare
        entry.prepares.add(self.id)
        self.log[seq] = entry
        await self.network.broadcast(self.id, pre_prepare)
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        await self.network.broadcast(self.id, prepare)

    async def _handle_pre_prepare(self, msg: PrePrepare) -> None:
        if msg.view != self.view:
            return
        if msg.primary_id != self.primary_id:
            return
        seq = msg.seq_no
        digest = msg.digest
        if hasattr(msg.request, "verify") and not msg.request.verify():
            return
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        if digest != msg.request.digest():
            return
        entry = self.log.get(seq)
        if entry:
            if entry.digest != digest:
                return
            if entry.pre_prepare is not None:
                return
            entry.pre_prepare = msg
            entry.request = msg.request
        else:
            entry = self.LogEntry(seq_no=seq, view=msg.view, digest=digest, request=msg.request)
            entry.pre_prepare = msg
            self.log[seq] = entry
        d = digest
        if d not in self.pending_requests:
            self.pending_requests[d] = asyncio.get_event_loop().time()
        
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        
        entry.prepares.add(self.id)
        await self.network.broadcast(self.id, prepare)

       
        if seq > self.seq_no:
            self.seq_no = seq

    async def _handle_prepare(self, msg: Prepare) -> None:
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
        entry.prepares.add(msg.replica_id)
        if not entry.prepared and len(entry.prepares) >= 2 * self.f:
            entry.prepared = True
            commit = Commit(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
            entry.commits.add(self.id)
            await self.network.broadcast(self.id, commit)

    async def _handle_commit(self, msg: Commit) -> None:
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
        if not entry.committed and len(entry.commits) >= 2 * self.f + 1:
            entry.committed = True
            self.pending_requests.pop(entry.digest, None)
            if seq > self.seq_no:
                self.seq_no = seq
            await self._execute_committed()
            self.pending_client_requests.pop(entry.digest, None)

    async def _execute_committed(self) -> None:
        seq = self.last_executed + 1
        while seq <= self.seq_no:
            entry = self.log.get(seq)
            if entry is None or not entry.committed or entry.executed:
                break
            if not entry.request:
                break
            result = self._execute_operation(entry.request.operation)
            entry.executed = True
            self.last_executed = seq
            reply = Reply(
                view=self.view,
                timestamp=entry.request.timestamp,
                client_id=entry.request.client_id,
                replica_id=self.id,
                result=result,
            )
            self.last_reply[entry.request.client_id] = entry.request.timestamp
            await self.network.send(entry.request.client_id, reply)
            if seq % self.CHECKPOINT_INTERVAL == 0:
                await self._broadcast_checkpoint(seq)
            seq += 1

    def _execute_operation(self, operation: Any) -> Any:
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
        state_digest = self._digest_state()
        checkpoint_msg = Checkpoint(view=self.view, seq_no=seq_no, state_digest=state_digest, replica_id=self.id)
        key = (seq_no, state_digest)
        acks = self.checkpoint_acks.setdefault(key, set())
        acks.add(self.id)
        await self.network.broadcast(self.id, checkpoint_msg)

    async def _handle_checkpoint(self, msg: Checkpoint) -> None:
        seq = msg.seq_no
        if seq <= self.stable_checkpoint[0]:
            return
        key = (msg.seq_no, msg.state_digest)
        acks = self.checkpoint_acks.setdefault(key, set())
        acks.add(msg.replica_id)
        if len(acks) >= 2 * self.f + 1:
            self.stable_checkpoint = key
            self.low_watermark = seq
            self.high_watermark = self.low_watermark + self.LOG_WINDOW
            to_delete = [s for s in self.log.keys() if s <= self.low_watermark]
            for s in to_delete:
                del self.log[s]
            self.pending_requests = {d: t for d, t in self.pending_requests.items() if self.log.get(self._seq_of_digest(d))}

    def _seq_of_digest(self, digest: str) -> int:
        for seq, entry in self.log.items():
            if entry.digest == digest:
                return seq
        return -1

    async def _initiate_view_change(self) -> None:
        if self.view_change_in_progress:
            return
        self.view_change_in_progress = True
        new_view = self.view + 1
        prepared_list: List[Tuple[int, str, int, Optional[Request], List[int]]] = []
        for seq, entry in self.log.items():
            if seq > self.stable_checkpoint[0] and entry.prepared:
                prepared_list.append((seq, entry.digest, entry.view, entry.request, list(entry.prepares)))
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
        self.received_view_changes.setdefault(new_view, []).append(vc)
        await self.network.broadcast(self.id, vc)
        self.pending_requests.clear()

    async def _handle_view_change(self, msg: ViewChange) -> None:
        new_view = msg.new_view
        if new_view <= self.view:
            return
        vlist = self.received_view_changes.setdefault(new_view, [])
        if any(vc.replica_id == msg.replica_id for vc in vlist):
            return
        vlist.append(msg)
        if self.id == (new_view % self.total):
            if len(vlist) >= 2 * self.f:
                if not any(vc.replica_id == self.id for vc in vlist):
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
                min_s = max(vc.stable_checkpoint[0] for vc in vlist)
                max_s = max(
                    [p[0] for vc in vlist for p in vc.prepared] + [min_s]
                )
                new_pre_prepares: List[PrePrepare] = []
                for s in range(min_s + 1, max_s + 1):
                    selected: Optional[Tuple[int, str, int, Optional[Request]]] = None
                    for vc in vlist:
                        for p in vc.prepared:
                            seq, digest, v, prepare_senders = p
                            if seq == s and len(prepare_senders) >= 2 * self.f:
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
                        pre_prepare = PrePrepare(
                            view=new_view,
                            seq_no=s,
                            digest=hashlib.sha256(b"null").hexdigest(),
                            request=Request(client_id="_null_", timestamp=0, operation=("noop", None)),
                            primary_id=self.id,
                        )
                        new_pre_prepares.append(pre_prepare)
                new_view_msg = NewView(
                    view=new_view,
                    view_changes=vlist.copy(),
                    pre_prepares=new_pre_prepares,
                    primary_id=self.id,
                )
                await self.network.broadcast(self.id, new_view_msg)

    async def _handle_new_view(self, msg: NewView) -> None:
        new_view = msg.view
        if new_view <= self.view:
            return
        self.view = new_view
        self.view_change_in_progress = False
        self.received_view_changes.pop(new_view, None)
     
        for pre_prepare in msg.pre_prepares:
            seq = pre_prepare.seq_no
            if seq < self.low_watermark or seq > self.high_watermark:
                continue
            entry = self.log.get(seq)
            if entry is None:
                entry = self.LogEntry(seq_no=seq, view=new_view, digest=pre_prepare.digest, request=pre_prepare.request)
                self.log[seq] = entry
            if entry.pre_prepare is None:
                entry.pre_prepare = pre_prepare
                entry.digest = pre_prepare.digest
                entry.request = pre_prepare.request
            entry.prepares = set()
            entry.commits = set()
            entry.prepared = False
            entry.committed = False
            entry.executed = False if seq > self.last_executed else entry.executed
        if self.id == self.primary_id:
            self.seq_no = max(self.log.keys(), default=self.last_executed)
        if self.id == self.primary_id:
            pending = list(self.pending_client_requests.values())
            for req in pending:
                await self._handle_request(req)
        for pre_prepare in msg.pre_prepares:
            if pre_prepare.seq_no < self.low_watermark or pre_prepare.seq_no > self.high_watermark:
                continue
            entry = self.log.get(pre_prepare.seq_no)
            if entry:
                entry.prepares.add(self.id)
                prepare = Prepare(view=self.view, seq_no=pre_prepare.seq_no, digest=pre_prepare.digest, replica_id=self.id)
                await self.network.broadcast(self.id, prepare)
    def get_state(self) -> Dict[str, Any]:
        return dict(self.state)

    def is_primary(self) -> bool:
        return self.id == self.primary_id
