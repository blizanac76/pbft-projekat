"""
The ``pbft`` package implements a simplified version of the Practical Byzantine Fault
Tolerance (PBFT) protocol described by Castro and Liskov.  This package is
structured to facilitate experimentation and understanding of PBFT.  It exposes
classes for the various message types, a network abstraction for moving messages
between replicas, a replica implementation of the PBFT state machine, and a
simple client that speaks the protocol.

This code is not intended for production use; rather it is a pedagogical
implementation suitable for university projects and experimentation.  Many
engineering concerns such as cryptographic signatures, persistent logging,
authentication and denial of service protections have been simplified or
omitted in favour of clarity.

Usage is typically through the :class:`pbft.replica.Replica` and
:class:`pbft.client.Client` classes, orchestrated by a Network.  See the
``run_simulation.py`` script and the tests in the ``tests`` directory for
examples of how to use the package.
"""

from .messages import (
    Request,
    PrePrepare,
    Prepare,
    Commit,
    Reply,
    Checkpoint,
    ViewChange,
    NewView,
)
from .replica import Replica
from .client import Client
from .network import Network

__all__ = [
    "Request",
    "PrePrepare",
    "Prepare",
    "Commit",
    "Reply",
    "Checkpoint",
    "ViewChange",
    "NewView",
    "Replica",
    "Client",
    "Network",
]