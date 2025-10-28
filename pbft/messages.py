"""
Defines the various message types used by the Practical Byzantine Fault Tolerance
protocol.  Each message is represented as a dataclass with fields appropriate
for that message.  Messages are passed between replicas via a network.  For
readability and debugging, each message type implements a ``__repr__`` method
that yields a concise representation.

The PBFT protocol relies on cryptographic primitives (digital signatures and
message digests) to prevent forgery and replay attacks.  This implementation
uses SHA‑256 digests to identify requests but omits cryptographic signing for
brevity.  In a production system each message would carry a signature or
message authentication code along with its contents, and replicas would
verify those signatures before processing the message.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hmac
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json


def digest_request(request: "Request") -> str:
    """Return a hexadecimal SHA256 digest of the JSON‑encoded request.

    The digest is used to uniquely identify a client request throughout the
    protocol without having to carry the full request contents in every
    message.  It includes the client id, timestamp and operation.
    """
    # Represent the request as a canonical JSON string.  We ensure
    # deterministic key ordering to produce stable digests.
    data = {
        "client_id": request.client_id,
        "timestamp": request.timestamp,
        "operation": request.operation,
    }
    encoded = json.dumps(data, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

#
# Cryptographic helper functions.  PBFT relies on
# message authentication codes (MACs) and public‑key signatures
# in the original paper【997053476338990†L83-L87】.  In this simplified
# implementation we compute an HMAC over each message's fields
# using a shared secret.  This provides basic protection
# against spoofing and tampering while avoiding the
# performance overhead of public‑key signatures.  In a
# production system, MAC keys would be exchanged securely
# between replicas and rotated periodically.

# A single secret key shared by all replicas for generating
# message authentication codes.  In a real system these keys
# would be distinct per sender/receiver pair but we use a
# single key here for simplicity.
SHARED_SECRET = b"pbft-shared-secret"

def _compute_mac(data: str) -> str:
    """Compute an HMAC of the given data using the shared secret."""
    return hmac.new(SHARED_SECRET, data.encode("utf-8"), hashlib.sha256).hexdigest()


@dataclass
class Message:
    """Base class for messages.

    Each message carries a view number that determines the logical
    configuration at the time of the message's creation.  Subclasses
    extend this class with additional fields as needed.  Messages are
    authenticated using an HMAC over all of their fields (except the
    signature itself) computed with a shared secret.  This is a
    simplification of the authentication scheme in PBFT, which
    normally uses MACs and digital signatures【997053476338990†L83-L87】.
    """

    msg_type: str
    view: int
    # HMAC signature over the message fields for authentication
    signature: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        # Initialise signature to empty; subclasses will call sign()
        self.signature = ""

    def sign(self) -> None:
        """Compute and store an HMAC signature over the message's fields.

        The signature is computed over a JSON representation of the
        message's fields (excluding the signature itself) with keys
        sorted to ensure deterministic ordering.  We use ``default=str``
        to serialise nested dataclasses via their string representation.
        """
        # Prepare a dictionary of the fields (excluding signature)
        data = {k: v for k, v in self.__dict__.items() if k != "signature"}
        # Serialise with sorted keys and default=str for nested objects
        json_data = json.dumps(data, sort_keys=True, default=str)
        self.signature = _compute_mac(json_data)

    def verify(self) -> bool:
        """Verify the HMAC signature of this message.  Returns True if
        the signature matches, False otherwise."""
        # Compute expected signature
        data = {k: v for k, v in self.__dict__.items() if k != "signature"}
        json_data = json.dumps(data, sort_keys=True, default=str)
        expected = _compute_mac(json_data)
        return hmac.compare_digest(self.signature, expected)

    def __repr__(self) -> str:
        return f"{self.msg_type}(view={self.view})"


@dataclass
class Request(Message):
    """A client request sent to the primary.  It contains a client id,
    a timestamp (monotonically increasing per client), and an operation.
    The operation can be any JSON serialisable value; the state machine
    implementation interprets it.
    """

    client_id: str
    timestamp: int
    operation: Any

    def __init__(self, client_id: str, timestamp: int, operation: Any) -> None:
        super().__init__("REQUEST", view=0)
        self.client_id = client_id
        self.timestamp = timestamp
        self.operation = operation
        # Sign the message now that all fields are set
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
    """A PRE‑PREPARE message sent by the primary to propose ordering of a
    request.  The primary assigns the request a global sequence number and
    broadcasts this message to the backups.  The digest of the request is
    included instead of the full request to keep the message small.  The
    request itself is delivered separately (the client should multicast
    it or the primary can retransmit it upon demand).
    """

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
        # Sign after all fields are set
        self.sign()

    def __repr__(self) -> str:
        return (
            f"PrePrepare(view={self.view}, seq={self.seq_no}, digest={self.digest[:8]}, "
            f"primary={self.primary_id})"
        )


@dataclass
class Prepare(Message):
    """A PREPARE message is sent by backups (and optionally the primary) to
    indicate they have accepted a PRE‑PREPARE.  Each backup sends one
    PREPARE for each PRE‑PREPARE it accepts.  The digest and sequence
    number must match the PRE‑PREPARE.
    """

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
    """A COMMIT message signals that a replica considers a request prepared
    and wants to commit it.  Once a replica collects 2f+1 COMMIT messages
    (including its own) for a given sequence number and digest, it
    commits the request locally and executes the operation.
    """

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
    """A REPLY is sent by replicas to the client once a request has been
    executed.  The client waits for f+1 matching replies to ensure the
    result is correct.  The ``timestamp`` corresponds to the timestamp in
    the original request and helps the client discard out‑of‑order replies.
    """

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
    """A CHECKPOINT message is periodically broadcast to stabilise the log and
    allow old entries to be garbage collected.  It contains the sequence
    number of the last request included in the checkpoint and a digest of
    the replica's state at that point.  When 2f+1 checkpoints with the
    same sequence number and digest have been accepted, the checkpoint
    becomes stable.
    """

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
    """VIEW‑CHANGE messages are sent when a replica suspects the primary is
    faulty.  They contain a summary of the replica's current state so that
    the new primary can safely continue the protocol.  This implementation
    includes only the information necessary to build a new view: the last
    stable checkpoint and any prepared requests beyond that checkpoint.
    """

    new_view: int
    last_seq_no: int
    stable_checkpoint: Tuple[int, str]  # (seq_no, state_digest)
    # Prepared entries beyond the stable checkpoint.  Each tuple
    # contains (seq_no, digest, view, prepare_senders) where
    # prepare_senders is a list of replica ids that sent PREPARE
    # messages for this sequence number.  Including the sender
    # identifiers allows the new primary to verify that there were
    # sufficient prepares (2f) for the request【997053476338990†L711-L797】.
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
        # Sign after initialisation
        self.sign()

    def __repr__(self) -> str:
        return (
            f"ViewChange(new_view={self.new_view}, last_seq_no={self.last_seq_no}, "
            f"replica={self.replica_id})"
        )


@dataclass
class NewView(Message):
    """NEW‑VIEW messages are sent by the new primary once it has collected
    enough VIEW‑CHANGE messages.  It contains the set of VIEW‑CHANGE
    messages and a set of pre‑prepare messages that must be reissued in the
    new view to bring all replicas to a consistent state.
    """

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