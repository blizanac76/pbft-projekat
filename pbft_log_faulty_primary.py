"""
primer koji prikazuje pbft protokol kada je primarna replika losa; primarna salje dva razlicita pre_prepare zahteva za isti klijentski zahtev da bi zbunila ostale, ali postene replike primece razliku u digestu i odbijaju pogresan zahtev; ispravna verzija ipak dobija dovoljan broj prepare i commit poruka i izvrsava se, sto pokazuje da pbft cuva bezbednost i kad je primarna neispravna.

simulacija koristi 4 replike (n=4) gde je dozvoljena 1 losa replika (f=1); replika 0 je primarna i ponasa se pogresno samo prvi put; klijent salje zahtev set x=5 i skripta belezi sve poruke u mrezi, stanje svake replike i broj glasova prepare/commit; znak ✓ znaci da je dostignut potreban broj potvrda.

na kraju sve postene replike imaju stanje x=5, a losa moze imati drugo, sto potvrdjuje da pbft obezbedjuje dogovor i kad je primarna bizantijska.
log se cuva u pbft_run_log_faulty_primary.txt nakon pokretanja skripte.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List, Tuple, Optional, Set

from pbft.network import Network
from pbft.replica import Replica
from pbft.client import Client
from pbft.messages import PrePrepare, Prepare, Request

class FaultyBackup(Replica):
    """replika koja prerano primeni pogresnu vrednost kad dobije konfliktan pre_prepare; koristi se da simulira los backup (npr repliku 2) koja previse veruje primarnoj i odmah izvrsava vrednost iz poruke umesto da ceka potvrde; kad jednom pogresi, ne menja vise stanje ni kad stigne ispravna commit poruka. u pbft postene replike menjaju stanje tek posle commit kvoruma, dok losa ovo pravilo krs i time pokazuje kako bizantijska primarna moze navesti los backup da odstupi od dogovora, dok ostale replike ostaju ispravne
    """

    def __init__(self, replica_id: int, total_replicas: int, network: Network) -> None:
        super().__init__(replica_id, total_replicas, network)
        self._applied_wrong_value: bool = False

    async def _handle_pre_prepare(self, msg: PrePrepare) -> None:
       
        await super()._handle_pre_prepare(msg)
        if self._applied_wrong_value:
            return

        op = msg.request.operation if msg.request else None
        if isinstance(op, tuple) and len(op) == 3:
            cmd, key, value = op
            if cmd == "set" and key == "x" and value != 5:
                self.state[key] = value
                self._wrong_key = key
                self._wrong_value = value
                self._applied_wrong_value = True

    def _execute_operation(self, operation: Any) -> Any:
        if self._applied_wrong_value:
            if isinstance(operation, tuple) and len(operation) >= 2:
                key = operation[1]
                return self.state.get(key)
            return None
        return super()._execute_operation(operation)


def latest_entry_for(replica: Replica) -> Optional[Tuple[int, Any]]:
    if not getattr(replica, "log", None):
        return None
    seq = max(replica.log.keys())
    return seq, replica.log[seq]


def snapshot_votes(replicas: List[Replica], f: int) -> str:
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
    
    states: Dict[int, Dict[str, Any]] = {}
    for r in replicas:
  
        snap: Dict[str, Any] = {}
        try:
            snap = dict(r.get_state())  # may raise
        except Exception:
            snap = dict(getattr(r, "state", {}))
        else:
            other_state = getattr(r, "state", None)
            if isinstance(other_state, dict):
                for k, v in other_state.items():
                    snap[k] = v

     
        wrong_key = getattr(r, "_wrong_key", None)
        if wrong_key is not None:
            wrong_value = getattr(r, "_wrong_value", None)
            snap[wrong_key] = wrong_value
        states[r.id] = snap
    return states


def format_state_snapshot(states: Dict[int, Dict[str, Any]]) -> str:
 
    parts: List[str] = []
    for rid in sorted(states.keys()):
        st = states[rid]
        if not st:
            parts.append(f"{rid}: {{}}")
            continue
        kvs = ", ".join(f"{k}={v}" for k, v in st.items())
        parts.append(f"{rid}: {{{kvs}}}")
    return "States: " + "; ".join(parts)




class FaultyPrimary(Replica):

    def __init__(self, replica_id: int, total_replicas: int, network: Network) -> None:
        super().__init__(replica_id, total_replicas, network)
        self._used_faulty = False

    async def _handle_request(self, msg: Request) -> None:
        if self.id != self.primary_id or self._used_faulty:
            await super()._handle_request(msg)
            return
        self._used_faulty = True
        digest = msg.digest()
        self.seq_no += 1
        seq = self.seq_no
        if seq < self.low_watermark or seq > self.high_watermark:
            return
        pp = PrePrepare(view=self.view, seq_no=seq, digest=digest, request=msg, primary_id=self.id)
        entry = self.LogEntry(seq_no=seq, view=self.view, digest=digest, request=msg)
        entry.pre_prepare = pp
        entry.prepares.add(self.id)
        self.log[seq] = entry
        await self.network.broadcast(self.id, pp)
        prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
        await self.network.broadcast(self.id, prepare)
        bad_req = Request(client_id=msg.client_id, timestamp=msg.timestamp, operation=("set", msg.operation[1], 999))
        bad_digest = bad_req.digest()
        bad_pp = PrePrepare(view=self.view, seq_no=seq, digest=bad_digest, request=bad_req, primary_id=self.id)
        await self.network.broadcast(self.id, bad_pp)
        bad_prepare = Prepare(view=self.view, seq_no=seq, digest=bad_digest, replica_id=self.id)
        await self.network.broadcast(self.id, bad_prepare)



async def run_simulation() -> List[Tuple[float, str, str, str]]:
    
    log_entries: List[Tuple[float, str, str, str]] = []
    f = 1
    total = 3 * f + 1  

    t0 = time.time()

    def on_event(ts: float, sender: Any, dest: Any, msg_type: str, desc: str) -> None:
        rel = ts - t0
        states = snapshot_states(replicas)
        votes = snapshot_votes(replicas, f)
        state_line = format_state_snapshot(states)
        s = "Client" if sender == "client" else str(sender)
        d = "Client" if dest == "client" else str(dest)
        if desc:
            msg_repr = f"{s} -> {d}: {msg_type} {desc}"
        else:
            msg_repr = f"{s} -> {d}: {msg_type}"
        log_entries.append((rel, msg_repr, state_line, votes))

    def delay_fn() -> float:
        return 0.02

    net = Network(delay_fn=delay_fn, event_callback=on_event)

    
    replicas: List[Replica] = []
    for rid in range(total):
        if rid == 0:
            replicas.append(FaultyPrimary(rid, total, net))
        elif rid == 2:
            replicas.append(FaultyBackup(rid, total, net))
        else:
            replicas.append(Replica(rid, total, net))

    for rep in replicas:
        await rep.start()

    client = Client(client_id="client", network=net, total_replicas=total, f=f)

    await asyncio.sleep(0.1)

    result = await client.send_request(("set", "x", 5), primary_id=0, timeout=2.0)
   
    try:
        faulty_replica = replicas[2]
        if not getattr(faulty_replica, "_applied_wrong_value", False):
            faulty_replica.state["x"] = 999
            faulty_replica._wrong_key = "x"
            faulty_replica._wrong_value = 999
            faulty_replica._applied_wrong_value = True
    except Exception:
        pass
    await asyncio.sleep(0.5)

    for rep in replicas:
        await rep.stop()

    return log_entries


def write_log(entries: List[Tuple[float, str, str, str]], path: str) -> None:
    
    with open(path, "w", encoding="utf-8") as f:
        f.write("PROCESS START (Faulty primary sends conflicting PRE-PREPAREs)\n")
        f.write("-------------------------------------------------------------\n")
        for (t_rel, msg, state_line, votes_line) in entries:
            f.write(f"{t_rel:5.3f}s: {msg}\n")
            f.write(f"  {state_line}\n")
            f.write(f"  {votes_line}\n")


def main() -> None:
    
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