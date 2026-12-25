"""V1 replacement, cancelled and interrupted builds and the destination ACK gate."""
from __future__ import annotations

import concurrent.futures
import contextlib
import http.client
import threading
import time
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from tests.onebox.native_data.client import MissingEvidence, identity, native_snapshot, process_expected
from tests.onebox.shared import observer, process as processes
from tests.onebox.shared.commands import require
from tests.onebox.shared.polling import TRANSIENT

if TYPE_CHECKING:
    from tests.onebox.native_data.workload import Qualification


class CopyAckGate:
    """Keep actual CopyEnd ACK ownership separate from native build status."""
    def __init__(self, qualification, before: dict, removed: dict, evidence: dict):
        self.qualification, self.before, self.removed, self.evidence = qualification, before, removed, evidence
        self.endpoint = None
        self.replica = None
        self.previous_held_at = None
        self.negative_started = None
        self.negative_count = 0
        self.released = False
        evidence.update(hold_ms=6000, observations=[], released=False)

    @staticmethod
    def held(rpc: dict) -> bool:
        hold = rpc.get("copy_ack_hold", {})
        if hold.get("expired") or hold.get("cancelled"):
            raise RuntimeError("destination copy ACK hold expired/cancelled before explicit release")
        return (hold.get("held") is True and hold.get("copy_end_received") is True
                and hold.get("released") is False and hold.get("acknowledged") is False
                and type(hold.get("sequence")) is int and hold["sequence"] > 0
                and type(hold.get("boundary")) is int and hold["boundary"] > 0
                and rpc.get("state", {}).get("last") == hold["boundary"]
                and rpc.get("state", {}).get("copy_in_progress") is False
                and bool(rpc.get("state", {}).get("results")))

    @staticmethod
    def negative(value: dict, replica: dict, rpc: dict) -> dict:
        require(replica["status"] == "InBuild", "native build became Ready before destination copy ACK release")
        require(not rpc["engine"]["copy_done"] and not rpc["engine"]["ready"]
                and not rpc["engine"]["fault"] and not rpc["pump_fault"],
                "held copy ACK did not keep destination copy completion fenced")
        if not CopyAckGate.held(rpc):
            raise MissingEvidence("no independently received nonempty CopyEnd with its actual ACK held")
        boundary = rpc["copy_ack_hold"]["boundary"]
        primary = next(r for r in value["replicas"] if r["role"] == "Primary")["rpc"]
        if primary["engine_kind"] == "rust":
            peer = next((p for p in primary["engine"].get("peers", [])
                         if p["replica"] == replica["replica"]), None)
            if not (peer and peer.get("copy_horizon") == boundary and peer.get("copy_received") == -1):
                raise MissingEvidence("source has no exact destination copy EOS receipt")
            require(peer.get("copy_applied") != -1 and peer.get("building") is True,
                    "source completed native build on receive-only copy progress")
            require(type(peer.get("copy_applied")) is int
                    and peer["copy_applied"] < rpc["copy_ack_hold"]["sequence"]
                    and type(peer.get("copy_finish")) is int and peer["copy_finish"] > boundary
                    and peer["applied"] < peer["copy_finish"],
                    "held copy ACK or final live replication fence was already reported applied")
            return {"kind": "destination_EOS_receipt_at_source", "peer": peer}
        observation = next((o for o in primary.get("native_copy_horizons", [])
                            if o.get("requested_horizon") == boundary and o.get("enumeration_end") is True), None)
        if observation is None:
            raise MissingEvidence("native source has no actual copy enumeration EOS at received CopyEnd boundary")
        require(rpc["engine"]["progress"]["applied"] < primary["state"]["last"],
                "held destination already applied the live replication finish fence")
        return {"kind": "native_source_enumeration_EOS_and_destination_CopyEnd_receipt",
                "observation": observation}

    def observe(self, value: dict, native_started: float) -> None:
        if self.released:
            return
        replacements = [r for r in value["replicas"] if r["node"] == self.removed["node"]
                        and r["replica"] != self.removed["replica"]]
        if not replacements:
            return
        replica = replacements[0]
        origin = urlsplit(self.removed["address"])
        if self.endpoint is None:
            if replica["status"] == "Ready":
                raise MissingEvidence("replacement became Ready before a destination copy ACK hold was installed")
            lookup = f"{origin.scheme}://{origin.netloc}/data/{value['partition']}/{replica['replica']}/service"
            try:
                status, rpc = observer.request(lookup, "diagnostics", timeout=1)
            except (OSError, http.client.HTTPException):
                return
            if status != 200:
                return
            canonical = urlsplit(rpc.get("service_address", ""))
            require((canonical.scheme, canonical.netloc) == (origin.scheme, origin.netloc)
                    and rpc.get("partition") == self.before["partition"]
                    and rpc.get("replica") == replica["replica"] and rpc.get("node") == replica["node"]
                    and rpc.get("engine_kind") == self.removed["rpc"]["engine_kind"]
                    and rpc.get("incarnation") is not None and rpc.get("engine_incarnation")
                    and rpc.get("host") and type(rpc.get("pid")) is int,
                    "InBuild destination diagnostics are not bound to the exact native replacement")
            self.endpoint, self.replica = rpc["service_address"], replica["replica"]
            # Retain exact native ownership before the hook request, including
            # a lost response or a lifetime that disappears while still InBuild.
            self.qualification.hook_identities[self.endpoint] = {
                "node": replica["node"], "replica": replica["replica"], "service": self.qualification.service}
            self.evidence["destination"] = rpc
            self.evidence["arm"] = self.qualification.hook(self.endpoint, "copy_ack_hold_ms", 6000)
        require(replica["replica"] == self.replica, "copy ACK gate destination was replaced before release")
        require(replica["status"] == "InBuild", "native build completed before explicit copy ACK release")
        status, rpc = observer.request(self.endpoint, "diagnostics", timeout=1)
        require(status == 200 and rpc.get("replica") == self.replica
                and all(rpc.get(key) == self.evidence["destination"][key]
                        for key in ("partition", "node", "incarnation", "engine_incarnation", "host", "pid")),
                "held copy ACK diagnostics lifetime drifted")
        now = time.monotonic()
        held = self.held(rpc)
        if not held:
            self.evidence["last_destination_before_hold"] = rpc
            self.previous_held_at = None
            return
        operation = {key: rpc["copy_ack_hold"][key] for key in ("sequence", "boundary")}
        require(self.evidence.setdefault("held_operation", operation) == operation,
                "held destination copy operation changed before release")
        self.evidence["observations"].append({"at_monotonic": now, "native_started": native_started,
            "native_replica": replica, "destination": rpc})
        require(len(self.evidence["observations"]) <= 100, "bounded destination copy ACK observations")
        if held and self.previous_held_at is not None and native_started > self.previous_held_at:
            try:
                eos = self.negative(value, replica, rpc)
            except MissingEvidence:
                self.previous_held_at = now
                return
            self.negative_started = self.negative_started or now
            self.negative_count += 1
            self.evidence.update(source_eos=eos, negative_observations=self.negative_count,
                                 blocked_after_receive=True)
            # At least two native queries bracketed by actual held-ACK reads.
            if self.negative_count >= 2 and now - self.negative_started >= 1:
                self.evidence["release"] = self.qualification.hook(self.endpoint, "copy_ack_hold_ms", 0)
                self.released = True
                self.evidence.update(released=True, released_at_monotonic=time.monotonic())
        self.previous_held_at = now if held else None

    def complete(self, recovered: dict, workload: dict) -> None:
        if not self.released or not self.evidence.get("blocked_after_receive"):
            raise MissingEvidence("replacement copy lacks receive/held-ACK plus independent native InBuild negative evidence")
        replica = next((r for r in recovered["replicas"] if r["node"] == self.removed["node"]
                        and r["replica"] == self.replica), None)
        require(replica is not None and replica["status"] == "Ready", "held build did not complete on the same native replica")
        rpc = replica["rpc"]
        hold = rpc.get("copy_ack_hold", {})
        require(all(rpc.get(key) == self.evidence["destination"][key]
                    for key in ("partition", "node", "incarnation", "engine_incarnation", "host", "pid"))
                and all(hold.get(key) == self.evidence["held_operation"][key] for key in ("sequence", "boundary"))
                and hold.get("released") is True and hold.get("acknowledged") is True and hold.get("held") is False
                and hold.get("expired") is False and hold.get("cancelled") is False
                and rpc["engine"]["copy_done"] and not rpc["pump_fault"]
                and rpc["state"]["last"] == workload["last"]
                and rpc["state"]["last"] > hold["boundary"],
                "released copy ACK/final replication fence did not finish with the coherent live-write ledger")
        self.evidence.update(completed_native_replica=replica, coherent_workload=workload)


@contextlib.contextmanager
def writing(qualification: Qualification, count: int, prefix: str, start: threading.Event | None = None):
    stop = threading.Event()
    def workload():
        while start is not None and not start.wait(.1):
            require(not stop.is_set(), "owned copy workload cancelled before native InBuild")
        require(not stop.is_set(), "owned copy workload cancelled")
        return qualification.writes(count, prefix, stop)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(workload)
        try:
            yield worker
        finally:
            # On observation failure join only the bounded current operation,
            # not the remainder of an unbounded/background workload.
            stop.set()


def copy_evidence(samples: list[dict], removed: dict) -> dict:
    in_build = []
    horizons = []
    peer_observations = []
    for sample in samples:
        value = sample.get("native")
        if not isinstance(value, dict):
            continue
        for replica in value["replicas"]:
            if replica["status"] == "InBuild" and (replica["node"], replica["replica"]) != (
                    removed["node"], removed["replica"]):
                in_build.append({"at": sample["at_monotonic"], "node": replica["node"],
                                 "replica": replica["replica"], "role": replica["role"]})
            rpc = replica.get("rpc", {})
            for peer in rpc.get("engine", {}).get("peers") or []:
                if peer.get("copy_horizon") is not None:
                    horizons.append({"at": sample["at_monotonic"], "source": replica["node"], **peer})
            for field in ("copy_horizon", "copy_snapshot_horizon"):
                if rpc.get(field) is not None:
                    horizons.append({"at": sample["at_monotonic"], "source": replica["node"],
                                     "copy_horizon": rpc[field]})
            for observation in rpc.get("native_copy_horizons") or []:
                if observation.get("requested_horizon") is not None:
                    horizons.append({"at": sample["at_monotonic"], "source": replica["node"],
                        "copy_horizon": observation["requested_horizon"],
                        "native_provider_observation": observation})
            if rpc.get("observed_primary") or rpc.get("engine", {}).get("peers"):
                peer_observations.append({"at": sample["at_monotonic"], "node": replica["node"],
                    "observed_primary": rpc.get("observed_primary"), "peers": rpc.get("engine", {}).get("peers")})
    return {"native_in_build": in_build, "horizons": horizons, "peer_observations": peer_observations}


def observe_build(qualification: Qualification, evidence: dict, removed: dict, gate: CopyAckGate | None,
                  *, cancel: bool, move_during_copy: bool) -> None:
    first_build = None
    started = time.monotonic()
    begin_writes = threading.Event()
    move_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1) if move_during_copy else None
    move_request = None
    try:
        # Use surplus writes so at least 100 completed writes can be proven
        # inside the independently observed build/horizon interval.
        with writing(qualification, 200, "live-copy", begin_writes) as writer:
            deadline = started + 180
            action_done = not (cancel or move_during_copy)
            while time.monotonic() < deadline:
                stamp = time.monotonic()
                try:
                    value = native_snapshot(qualification.bundle, qualification.service)
                except TRANSIENT as error:
                    evidence["samples"].append({"at_monotonic": stamp, "error": str(error)})
                    require(len(evidence["samples"]) < 500, "bounded copy observation count")
                    time.sleep(.05)
                    continue
                evidence["samples"].append({"at_monotonic": stamp,
                    "query_finished_at_monotonic": time.monotonic(), "native": value})
                if gate is not None:
                    gate.observe(value, stamp)
                replacements = [replica for replica in value["replicas"]
                    if replica["status"] == "InBuild" and (
                        replica["node"], replica["replica"]) != (removed["node"], removed["replica"])]
                if replacements and first_build is None:
                    first_build = replacements[0]
                    evidence["first_in_build"] = first_build
                    if not cancel:
                        begin_writes.set()
                if first_build is not None and not action_done and move_request is None:
                    if move_during_copy:
                        # The destination is an existing ready secondary, never the unfinished build.
                        eligible = [r for r in value["replicas"] if r["role"] == "ActiveSecondary"
                                    and r["status"] == "Ready"]
                        require(bool(eligible), "no ready secondary for an interrupted-copy epoch transition")
                        move_request = move_pool.submit(observer.move_primary, qualification.bundle.observer,
                                                       qualification.service, value, eligible[0]["node"])
                    else:
                        observer.remove_replica(qualification.allocation, qualification.service,
                                                value, first_build, timeout=40)
                        evidence["cancelled_native_departure"] = observer.wait_absent(
                            qualification.bundle.observer, qualification.service, first_build["node"], first_build["replica"])
                        action_done = True
                if move_request is not None and move_request.done() and not action_done:
                    evidence["interrupt_move"] = move_request.result()
                    action_done = True
                if cancel and action_done and first_build is not None and any(
                        (replica["node"], replica["replica"]) !=
                        (first_build["node"], first_build["replica"]) for replica in replacements):
                    # The cancelled build is not the positive build window.
                    # Start the live workload only on its actual successor.
                    begin_writes.set()
                ready = all(r["status"] == "Ready" for r in value["replicas"])
                if writer.done() and ready and len(value["replicas"]) == 3 and action_done:
                    if gate is not None and not gate.released:
                        raise MissingEvidence("native replacement became Ready without the delayed-copy-ACK negative gate")
                    break
                require(len(evidence["samples"]) < 500, "bounded copy observation count")
                time.sleep(0.05)
            require(action_done, "native InBuild/cancellation was not observed")
            evidence["concurrent_writes"] = writer.result(timeout=45)
    finally:
        if move_pool is not None:
            move_pool.shutdown(wait=True, cancel_futures=True)


def verify_live_writes(live: dict, writes: dict) -> None:
    builds, horizons = live["native_in_build"], live["horizons"]
    require(writes["successful"] >= 100 and builds, "100 live writes and native InBuild must actually be observed")
    require(any(writes["started_at_monotonic"] <= sample["at"] <= writes["finished_at_monotonic"]
                for sample in builds), "live writes did not overlap native build")
    if not horizons:
        raise MissingEvidence("native InBuild and concurrent writes executed, but no observed requested copy horizon")
    require(any(horizon["copy_horizon"] > 0 for horizon in horizons), "copy horizon was empty")
    window_start = max(min(sample["at"] for sample in group) for group in (builds, horizons))
    window_end = min(max(sample["at"] for sample in group) for group in (builds, horizons))
    observed_commits = sum(window_start <= stamp <= window_end for stamp in writes["commit_times_monotonic"])
    live["commits_inside_observed_build_horizon_window"] = observed_commits
    require(observed_commits >= 100, "fewer than 100 commits occurred inside observed native build/copy horizon")
    require(any(sum(sequence > horizon["copy_horizon"] for sequence in writes["sequences"]) >= 100
                for horizon in horizons), "fewer than 100 writes beyond the pinned copy horizon")


def run(qualification: Qualification, evidence: dict, *, target_kind: str | None = None,
        cancel: bool = False, move_during_copy: bool = False, hold_copy_ack: bool = False) -> None:
    before = qualification.converge(evidence)
    candidates = [replica for replica in before["replicas"] if replica["role"] == "ActiveSecondary"
                  and (target_kind is None or replica["rpc"]["engine_kind"] == target_kind)]
    require(bool(candidates) and before["primary"]["rpc"]["state"]["last"] > 0,
            "nonempty copy requires an observed secondary of the target engine")
    removed = candidates[0]
    evidence.update(before=before, removed_identity=identity(removed), samples=[])
    siblings = qualification.stateless_siblings() if not qualification.mixed else None
    if siblings is not None:
        evidence["stateless_siblings_before"] = siblings
    sources = ([replica["address"] for replica in before["replicas"]]
               if move_during_copy else [before["primary"]["endpoint"]])
    gate = None
    if hold_copy_ack:
        require(not cancel and not move_during_copy, "copy ACK gate requires an uninterrupted native build")
        evidence["destination_copy_ack"] = {}
        gate = CopyAckGate(qualification, before, removed, evidence["destination_copy_ack"])
    try:
        with qualification.delay(sources, "copy_delay_ms", 20, evidence):
            observer.remove_replica(qualification.allocation, qualification.service, before, removed, timeout=40)
            observe_build(qualification, evidence, removed, gate, cancel=cancel, move_during_copy=move_during_copy)
            recovered = qualification.converge(evidence)
            if gate is not None:
                gate.complete(recovered, evidence["workload"])
            evidence["removed_native_departure"] = observer.wait_absent(
                qualification.bundle.observer, qualification.service, removed["node"], removed["replica"])
            originals = {identity(r) for r in before["replicas"]}
            replacement = next((r for r in recovered["replicas"]
                                if (r["node"], r["replica"]) != (removed["node"], removed["replica"])
                                and identity(r) not in originals), None)
            require(replacement is not None, "replacement has no new native/engine identity")
            expected = process_expected(qualification.allocation, qualification.bundle,
                                        qualification.service, replacement, qualification.mixed)
            evidence["replacement"] = {"native_identity": expected, "replica": replacement,
                                       "process": processes.inspect_process(qualification.allocation, expected)}
            if siblings is not None:
                evidence["stateless_siblings_after"] = qualification.unchanged_stateless(siblings)
            evidence["live_copy"] = copy_evidence(evidence["samples"], removed)
            if move_during_copy:
                require(observer.epoch_of(recovered) > observer.epoch_of(before),
                        "copy interruption did not change native epoch")
            verify_live_writes(evidence["live_copy"], evidence["concurrent_writes"])
    finally:
        if gate is not None and gate.endpoint is not None:
            evidence["copy_ack_hook_cleanup"] = qualification.reset_hooks([(gate.endpoint, "copy_ack_hold_ms")])
