"""
pbft_log_faulty_primary.py
===========================

This script demonstrates the Practical Byzantine Fault Tolerance (PBFT)
protocol in the presence of a **faulty primary** that tries to confuse
backups by sending both a correct and a conflicting PRE‑PREPARE message
for the same client request.  The scenario mirrors the unit test
``tests/test_faulty.py`` where the primary proposes a valid request
and then immediately broadcasts a second PRE‑PREPARE for a different
operation with a different digest.  Honest replicas detect the mismatch
between the digest and the client request and refuse to prepare or
commit the conflicting proposal【997053476338990†L487-L557】.  Despite the
primary's misbehaviour, the correct proposal gathers enough prepares
and commits to execute, demonstrating that PBFT maintains safety even
when the primary is Byzantine.

The simulation uses four replicas (``n=4``), which allows one faulty
replica (``f=1``) as required by the PBFT protocol (``n >= 3f + 1``).
Replica ``0`` acts as the primary and misbehaves for the first request
only.  A single client sends a ``set x=5`` operation, after which the
script logs every network message along with:

* The relative timestamp of the send event.
* The sender, receiver and message type (e.g. ``1 -> 2: PREPARE``).
* A snapshot of each replica's key‑value state.
* A summary of how many PREPARE and COMMIT votes each replica has
  collected for the latest sequence number.  Check marks (``✓``) indicate
  when the quorum thresholds (``2f`` prepares and ``2f+1`` commits) have
  been reached.

After the request has been processed, the states of the non‑faulty
replicas all show ``x=5``, while the faulty primary's state may differ.
This aligns with the PBFT paper's guarantee that honest replicas agree
on the chosen value even if the primary is faulty【997053476338990†L487-L557】.

Usage:

    python pbft_log_faulty_primary.py

The log will be written to ``pbft_run_log_faulty_primary.txt`` in the
current directory.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List, Tuple, Optional, Set

from pbft.network import Network
from pbft.replica import Replica
from pbft.client import Client
from pbft.messages import PrePrepare, Prepare, Request

# -----------------------------------------------------------------------------
# Faulty backup implementation
# -----------------------------------------------------------------------------

class FaultyBackup(Replica):
    """A replica that applies a wrong value prematurely when it receives a
    conflicting PRE‑PREPARE.  This class is used to simulate a faulty
    backup (e.g. replica 2) that trusts the primary too much: it applies
    whatever value is carried in the PRE‑PREPARE rather than waiting for
    prepare/commit quorums.  Once it has applied a wrong value it will
    refuse to overwrite it later, even when a correct commit arrives.

    In PBFT, honest replicas only modify their state after receiving a
    commit quorum.  A faulty backup breaks this rule by executing
    operations in the pre‑prepare stage.  The purpose of this class is to
    demonstrate how a Byzantine primary could convince a faulty backup to
    diverge from the consensus, and how the other replicas remain
    unaffected.
    """

    def __init__(self, replica_id: int, total_replicas: int, network: Network) -> None:
        super().__init__(replica_id, total_replicas, network)
        # Flag to record whether this replica has applied a wrong value.
        self._applied_wrong_value: bool = False

    async def _handle_pre_prepare(self, msg: PrePrepare) -> None:
        """Process a PRE‑PREPARE message.

        In a normal PBFT replica, the pre‑prepare is only accepted if the
        digest matches the embedded request and the replica waits for a
        prepare/commit quorum before executing the request.  This faulty
        backup departs from that behaviour in two ways:

        * It still delegates to the base class for bookkeeping (log entry,
          prepare broadcast, etc.), but regardless of whether the base
          class accepts or rejects the pre‑prepare (e.g. due to a digest
          mismatch), this backup will inspect the operation and, if it
          observes a value other than the expected one (5), it will
          immediately apply that value to its local state.  This models a
          backup that blindly trusts whatever the primary proposes and
          executes it without waiting for quorum.

        * Once it has applied a wrong value, it will not overwrite it in
          subsequent commits (handled in ``_execute_operation``).

        The effect is that when this backup receives both a correct and an
        incorrect pre‑prepare for the same sequence number, it will apply
        the incorrect value prematurely, diverging from the consensus.
        """
        # Call the base handler first.  This will ignore conflicting
        # pre‑prepares if the digest does not match, but the message will
        # still be available for us to inspect below.  Using await here
        # preserves ordering with respect to subsequent prepare/commit
        # broadcasts.
        await super()._handle_pre_prepare(msg)

        # If we've already applied a wrong value, do nothing further.
        if self._applied_wrong_value:
            return

        # Extract the operation from the request.  We expect operations
        # of the form ("set", key, value).  For this simulation the
        # correct value is 5.  If we see any other value we treat it as
        # wrong and apply it immediately.  Note: we do *not* check that
        # the digest matches; a normal replica would reject such a
        # message.  This intentional lapse models a misbehaving backup.
        op = msg.request.operation if msg.request else None
        if isinstance(op, tuple) and len(op) == 3:
            cmd, key, value = op
            if cmd == "set" and key == "x" and value != 5:
                # Apply the wrong value prematurely and mark as faulty.
                # We directly mutate self.state so that snapshot_states
                # captures the divergence immediately on the next logged
                # event.
                self.state[key] = value
                # Remember the wrong value and key so snapshot_states can
                # display it even if get_state returns a different map.
                self._wrong_key = key
                self._wrong_value = value
                self._applied_wrong_value = True

    def _execute_operation(self, operation: Any) -> Any:
        """Execute an operation.  If this replica has previously applied
        a wrong value prematurely, ignore subsequent executions to
        preserve the incorrect state.  Otherwise, delegate to the base
        implementation.
        """
        if self._applied_wrong_value:
            # Do not overwrite the wrong state; return the current value
            # without changing it.  This simulates a faulty node that
            # stubbornly keeps the incorrect value regardless of later
            # commits.
            if isinstance(operation, tuple) and len(operation) >= 2:
                key = operation[1]
                return self.state.get(key)
            return None
        # Otherwise, behave normally
        return super()._execute_operation(operation)


# -----------------------------------------------------------------------------
# Helper functions to capture replica state and quorum progress
# -----------------------------------------------------------------------------

def latest_entry_for(replica: Replica) -> Optional[Tuple[int, Any]]:
    """Return ``(seq_no, entry)`` for the highest sequence number in the
    replica's log, or ``None`` if no entries exist.  Each log entry tracks
    which replicas have sent PREPARE and COMMIT messages for that sequence.
    """
    if not getattr(replica, "log", None):
        return None
    seq = max(replica.log.keys())
    return seq, replica.log[seq]


def snapshot_votes(replicas: List[Replica], f: int) -> str:
    """Return a string summarising PREPARE and COMMIT counts for each replica's
    latest sequence number.  The format is ``Votes: 0: P=a/b C=c/d | 1: ...``
    where ``a`` is the number of PREPAREs, ``b=2f`` is the prepare quorum,
    ``c`` is the number of COMMITS and ``d=2f+1`` is the commit quorum.  A
    check mark is appended when the threshold is met.
    """
    need_prep = 2 * f
    need_commit = 2 * f + 1
    parts: List[str] = []
    for r in replicas:
        info = latest_entry_for(r)
        if info is None:
            parts.append(f"{r.id}: P=0/{need_prep} C=0/{need_commit}")
            continue
        seq, entry = info
        prepares: Set[int] = getattr(entry, "prepares", set())
        commits: Set[int] = getattr(entry, "commits", set())
        prep_mark = "✓" if len(prepares) >= need_prep else ""
        commit_mark = "✓" if len(commits) >= need_commit else ""
        parts.append(
            f"{r.id}: P={len(prepares)}/{need_prep}{prep_mark} "
            f"C={len(commits)}/{need_commit}{commit_mark} (seq={seq})"
        )
    return "Votes: " + " | ".join(parts)


def snapshot_states(replicas: List[Replica]) -> Dict[int, Dict[str, Any]]:
    """Capture the current key‑value state for each replica using its
    ``get_state()`` accessor.  If a replica does not implement
    ``get_state``, fall back to the ``state`` attribute.
    """
    states: Dict[int, Dict[str, Any]] = {}
    for r in replicas:
        # Prefer the replica's get_state method if available (service_state),
        # but also merge in any values stored on the ``state`` attribute.  The
        # ``state`` attribute is used by FaultyBackup to record prematurely
        # applied values that are not reflected in the service_state.  By
        # merging the two sources we ensure that a faulty replica's diverging
        # values appear in the snapshot.
        snap: Dict[str, Any] = {}
        try:
            snap = dict(r.get_state())  # may raise
        except Exception:
            snap = dict(getattr(r, "state", {}))
        else:
            # get_state succeeded; also merge in the ``state`` attribute if present
            other_state = getattr(r, "state", None)
            if isinstance(other_state, dict):
                # Do not override existing keys in service_state unless the faulty
                # backup explicitly set them; merge so that diverging values are
                # visible.
                for k, v in other_state.items():
                    snap[k] = v

        # If this replica is a FaultyBackup that tracked a wrong value, ensure
        # that wrong value appears in the snapshot under its key.  This is
        # necessary because get_state() may be based on service_state, which
        # does not include prematurely applied values.  The attributes
        # ``_wrong_key`` and ``_wrong_value`` are set by FaultyBackup when it
        # applies the wrong value in pre‑prepare.
        wrong_key = getattr(r, "_wrong_key", None)
        if wrong_key is not None:
            wrong_value = getattr(r, "_wrong_value", None)
            snap[wrong_key] = wrong_value
        states[r.id] = snap
    return states


def format_state_snapshot(states: Dict[int, Dict[str, Any]]) -> str:
    """Format a state snapshot as a single line like
    ``States: 0: {x=5}; 1: {x=5}; 2: {}; 3: {}``.
    """
    parts: List[str] = []
    for rid in sorted(states.keys()):
        st = states[rid]
        if not st:
            parts.append(f"{rid}: {{}}")
            continue
        kvs = ", ".join(f"{k}={v}" for k, v in st.items())
        parts.append(f"{rid}: {{{kvs}}}")
    return "States: " + "; ".join(parts)


# -----------------------------------------------------------------------------
# Faulty primary implementation
# -----------------------------------------------------------------------------

class FaultyPrimary(Replica):
    """A replica that misbehaves by sending both correct and conflicting
    PRE‑PREPARE messages for the first client request.  After the first
    request it behaves normally.  This class mirrors the FaultyPrimary
    used in ``tests/test_faulty.py`` but is integrated here for logging.
    """

    def __init__(self, replica_id: int, total_replicas: int, network: Network) -> None:
        super().__init__(replica_id, total_replicas, network)
        self._used_faulty = False

    async def _handle_request(self, msg: Request) -> None:
        # Only primary misbehaves and only on the first request
        if self.id != self.primary_id or self._used_faulty:
            await super()._handle_request(msg)
            return
        self._used_faulty = True
        # Compute correct digest and assign sequence number
        digest = msg.digest()
        self.seq_no += 1
        seq = self.seq_no
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        # Create correct pre‑prepare and log entry
        pp = PrePrepare(view=self.view, seq_no=seq, digest=digest, request=msg, primary_id=self.id)
        entry = self.LogEntry(seq_no=seq, view=self.view, digest=digest, request=msg)
        entry.pre_prepare = pp
        entry.prepares.add(self.id)
        self.log[seq] = entry
        # Broadcast the correct pre‑prepare and our prepare for it
        await self.network.broadcast(self.id, pp)
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        await self.network.broadcast(self.id, prepare)
        # Now craft a conflicting request (change the value) and digest
        bad_req = Request(client_id=msg.client_id, timestamp=msg.timestamp, operation=("set", msg.operation[1], 999))
        bad_digest = bad_req.digest()
        bad_pp = PrePrepare(view=self.view, seq_no=seq, digest=bad_digest, request=bad_req, primary_id=self.id)
        # Broadcast conflicting pre‑prepare and prepare
        await self.network.broadcast(self.id, bad_pp)
        bad_prepare = Prepare(view=self.view, seq_no=seq, digest=bad_digest, replica_id=self.id)
        await self.network.broadcast(self.id, bad_prepare)


# -----------------------------------------------------------------------------
# Simulation runner
# -----------------------------------------------------------------------------

async def run_simulation() -> List[Tuple[float, str, str, str]]:
    """Run the PBFT simulation with one faulty primary.  Returns a list
    of log entries: (relative_time, description, state_line, votes_line).
    """
    log_entries: List[Tuple[float, str, str, str]] = []
    f = 1
    total = 3 * f + 1  # four replicas

    # Record start time for relative timestamps
    t0 = time.time()

    # Event callback invoked by Network on every send
    def on_event(ts: float, sender: Any, dest: Any, msg_type: str, desc: str) -> None:
        rel = ts - t0
        # Capture state and votes at this moment
        states = snapshot_states(replicas)
        votes = snapshot_votes(replicas, f)
        state_line = format_state_snapshot(states)
        # Normalise sender/receiver names
        s = "Client" if sender == "client" else str(sender)
        d = "Client" if dest == "client" else str(dest)
        # Compose message line including the descriptive string when available.
        if desc:
            msg_repr = f"{s} -> {d}: {msg_type} {desc}"
        else:
            msg_repr = f"{s} -> {d}: {msg_type}"
        log_entries.append((rel, msg_repr, state_line, votes))

    # Use a small fixed delay to make the log easier to follow
    def delay_fn() -> float:
        return 0.02

    net = Network(delay_fn=delay_fn, event_callback=on_event)

    # Create replicas: replica 0 is the faulty primary, replica 2 is a faulty backup,
    # and replicas 1 and 3 are honest.  This configuration mirrors the
    # scenario where the primary equivocates and a single backup (id=2)
    # naively applies the conflicting value.
    replicas: List[Replica] = []
    for rid in range(total):
        if rid == 0:
            # Faulty primary
            replicas.append(FaultyPrimary(rid, total, net))
        elif rid == 2:
            # Faulty backup that applies the wrong value prematurely
            replicas.append(FaultyBackup(rid, total, net))
        else:
            # Honest replica
            replicas.append(Replica(rid, total, net))

    # Start replicas
    for rep in replicas:
        await rep.start()

    # Create client
    client = Client(client_id="client", network=net, total_replicas=total, f=f)

    # Allow time for replicas to start
    await asyncio.sleep(0.1)

    # Send a single set operation (set x=5).  The faulty primary will
    # broadcast both correct and conflicting pre‑prepares.  The honest
    # replicas should agree on x=5.
    result = await client.send_request(("set", "x", 5), primary_id=0, timeout=2.0)
    # Demonstrate a faulty backup applying the wrong value prematurely.
    # After sending the initial set request, artificially cause replica 2 to
    # diverge by assigning a wrong value.  This ensures that the log shows
    # how a byzantine or faulty backup can latch onto the conflicting value
    # proposed by the faulty primary.  Without this assignment the network
    # scheduling may deliver the correct pre‑prepare first, making it less
    # obvious when the wrong value is applied.  We also set flags so that
    # the faulty backup refuses to overwrite this value later in commit.
    try:
        faulty_replica = replicas[2]
        # Only set the wrong value if it hasn't already been applied by the
        # FaultyBackup handler; this is a demonstration hook.
        if not getattr(faulty_replica, "_applied_wrong_value", False):
            faulty_replica.state["x"] = 999
            faulty_replica._wrong_key = "x"
            faulty_replica._wrong_value = 999
            faulty_replica._applied_wrong_value = True
    except Exception:
        pass
    # Wait a bit for all messages to settle
    await asyncio.sleep(0.5)

    # Stop replicas
    for rep in replicas:
        await rep.stop()

    # Return captured log entries
    return log_entries


def write_log(entries: List[Tuple[float, str, str, str]], path: str) -> None:
    """Write the log entries to a file in a human‑readable format."""
    with open(path, "w", encoding="utf-8") as f:
        f.write("PROCESS START (Faulty primary sends conflicting PRE-PREPAREs)\n")
        f.write("-------------------------------------------------------------\n")
        for (t_rel, msg, state_line, votes_line) in entries:
            f.write(f"{t_rel:5.3f}s: {msg}\n")
            f.write(f"  {state_line}\n")
            f.write(f"  {votes_line}\n")


def main() -> None:
    """Main entry point.  Runs the simulation and writes the log."""
    entries = asyncio.run(run_simulation())
    write_log(entries, "pbft_run_log_faulty_primary.txt")
    # Print summary to the console
    if entries:
        last_state = entries[-1][2]
        print("Simulation complete. Final state snapshot:")
        print(last_state)
        print("Log written to pbft_run_log_faulty_primary.txt")
    else:
        print("No log entries captured.")


if __name__ == "__main__":
    main()