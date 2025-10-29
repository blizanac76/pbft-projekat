"""
definise tipove poruka za pbft, svaka ima svoja polja i kratak prikaz; koristi sha-256 za identifikaciju, ali bez kompleksnog potpisa jer je uprosceno. koristi se jednostavan
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hmac
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json


def digest_request(request: "Request") -> str:
    data = {
        "client_id": request.client_id,
        "timestamp": request.timestamp,
        "operation": request.operation,
    }
    encoded = json.dumps(data, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

SHARED_SECRET = b"pbft-shared-secret"

def _compute_mac(data: str) -> str:
    return hmac.new(SHARED_SECRET, data.encode("utf-8"), hashlib.sha256).hexdigest()


@dataclass
class Message:

    msg_type: str
    view: int
    signature: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.signature = ""

    def sign(self) -> None:
        data = {k: v for k, v in self.__dict__.items() if k != "signature"}
        json_data = json.dumps(data, sort_keys=True, default=str)
        self.signature = _compute_mac(json_data)

    def verify(self) -> bool:
        data = {k: v for k, v in self.__dict__.items() if k != "signature"}
        json_data = json.dumps(data, sort_keys=True, default=str)
        expected = _compute_mac(json_data)
        return hmac.compare_digest(self.signature, expected)

    def __repr__(self) -> str:
        return f"{self.msg_type}(view={self.view})"


@dataclass
class Request(Message):

    client_id: str
    timestamp: int
    operation: Any

    def __init__(self, client_id: str, timestamp: int, operation: Any) -> None:
        super().__init__("REQUEST", view=0)
        self.client_id = client_id
        self.timestamp = timestamp
        self.operation = operation
        self.sign()

    def digest(self) -> str:
        return digest_request(self)

    def __repr__(self) -> str:
        return (
            f"Request(client_id={self.client_id!r}, timestamp={self.timestamp}, "
            f"operation={self.operation!r})"
        )


@dataclass
class PrePrepare(Message):

    seq_no: int
    digest: str
    request: Request
    primary_id: int

    def __init__(self, view: int, seq_no: int, digest: str, request: Request, primary_id: int) -> None:
        super().__init__("PRE_PREPARE", view)
        self.seq_no = seq_no
        self.digest = digest
        self.request = request
        self.primary_id = primary_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"PrePrepare(view={self.view}, seq={self.seq_no}, digest={self.digest[:8]}, "
            f"primary={self.primary_id})"
        )


@dataclass
class Prepare(Message):
    seq_no: int
    digest: str
    replica_id: int

    def __init__(self, view: int, seq_no: int, digest: str, replica_id: int) -> None:
        super().__init__("PREPARE", view)
        self.seq_no = seq_no
        self.digest = digest
        self.replica_id = replica_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"Prepare(view={self.view}, seq={self.seq_no}, digest={self.digest[:8]}, "
            f"replica={self.replica_id})"
        )


@dataclass
class Commit(Message):
    seq_no: int
    digest: str
    replica_id: int

    def __init__(self, view: int, seq_no: int, digest: str, replica_id: int) -> None:
        super().__init__("COMMIT", view)
        self.seq_no = seq_no
        self.digest = digest
        self.replica_id = replica_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"Commit(view={self.view}, seq={self.seq_no}, digest={self.digest[:8]}, "
            f"replica={self.replica_id})"
        )


@dataclass
class Reply(Message):

    timestamp: int
    client_id: str
    replica_id: int
    result: Any

    def __init__(self, view: int, timestamp: int, client_id: str, replica_id: int, result: Any) -> None:
        super().__init__("REPLY", view)
        self.timestamp = timestamp
        self.client_id = client_id
        self.replica_id = replica_id
        self.result = result
        self.sign()

    def __repr__(self) -> str:
        return (
            f"Reply(view={self.view}, ts={self.timestamp}, client={self.client_id}, "
            f"replica={self.replica_id}, result={self.result!r})"
        )


@dataclass
class Checkpoint(Message):

    seq_no: int
    state_digest: str
    replica_id: int

    def __init__(self, view: int, seq_no: int, state_digest: str, replica_id: int) -> None:
        super().__init__("CHECKPOINT", view)
        self.seq_no = seq_no
        self.state_digest = state_digest
        self.replica_id = replica_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"Checkpoint(view={self.view}, seq={self.seq_no}, state_digest={self.state_digest[:8]}, "
            f"replica={self.replica_id})"
        )


@dataclass
class ViewChange(Message):

    new_view: int
    last_seq_no: int
    stable_checkpoint: Tuple[int, str] 
    prepared: List[Tuple[int, str, int, List[int]]]
    replica_id: int

    def __init__(
        self,
        new_view: int,
        last_seq_no: int,
        stable_checkpoint: Tuple[int, str],
        prepared: List[Tuple[int, str, int, List[int]]],
        replica_id: int,
    ) -> None:
        super().__init__("VIEW_CHANGE", view=new_view)
        self.new_view = new_view
        self.last_seq_no = last_seq_no
        self.stable_checkpoint = stable_checkpoint
        self.prepared = prepared
        self.replica_id = replica_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"ViewChange(new_view={self.new_view}, last_seq_no={self.last_seq_no}, "
            f"replica={self.replica_id})"
        )


@dataclass
class NewView(Message):

    view: int
    view_changes: List[ViewChange]
    pre_prepares: List[PrePrepare]
    primary_id: int

    def __init__(
        self,
        view: int,
        view_changes: List[ViewChange],
        pre_prepares: List[PrePrepare],
        primary_id: int,
    ) -> None:
        super().__init__("NEW_VIEW", view=view)
        self.view_changes = view_changes
        self.pre_prepares = pre_prepares
        self.primary_id = primary_id
        self.sign()

    def __repr__(self) -> str:
        return (
            f"NewView(view={self.view}, primary={self.primary_id}, "
            f"view_changes={len(self.view_changes)}, pre_prepares={len(self.pre_prepares)})"
        )