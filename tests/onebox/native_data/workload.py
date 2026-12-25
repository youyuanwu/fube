"""Run the ordered V1 scenario chain against a single deployed service."""
from __future__ import annotations

import concurrent.futures
from contextlib import contextmanager
from functools import partial
import json
import os
import socket
import sys
import threading
import time
from typing import TYPE_CHECKING
from urllib.parse import quote, urlencode, urlsplit

from tests.onebox.native_data import copy as copy_scenario, wire
from tests.onebox.native_data.client import (
    NODE_ENGINES, Client, Ledger, MissingEvidence, assert_data, create_data_service,
    identity, native_snapshot, process_expected,
)
from tests.onebox.native_data.data_loss import DataLoss
from tests.onebox.shared import observer, process as processes, runtime
from tests.onebox.shared.commands import require
from tests.onebox.shared.polling import wait_condition

if TYPE_CHECKING:
    from tests.onebox.shared.data import Bundle


def no_write_native_acks(value: dict, boundary: int) -> bool:
    source = value["primary"]["rpc"]
    if source["engine_kind"] != "rust":
        return False
    expected = {replica["replica"] for replica in value["replicas"] if replica["role"] == "ActiveSecondary"}
    peers = source["engine"]["peers"]
    return (len(expected) == 2 and len(peers) == 2
            and {peer["replica"] for peer in peers} == expected
            and source["state"]["last"] == boundary
            and source["engine"]["progress"]["assigned"] == boundary
            and source["engine"]["progress"]["committed"] == boundary
            and all(peer["applied"] >= boundary and peer["received"] >= boundary
                    and not peer["building"] and not peer["cleanup_required"] for peer in peers))


class Qualification:
    def __init__(self, allocation, bundle: Bundle, result: dict, mixed: bool, original_application=None):
        self.allocation, self.bundle, self.result, self.mixed = allocation, bundle, result, mixed
        self.service = result["application"] + "/Data"
        self.ledger = Ledger()
        self.client = Client(bundle, self.service, mixed, self.ledger)
        self.hooks: set[tuple[str, str]] = set()
        self.hook_identities: dict[str, dict] = {}
        self.paused = processes.PausedProcesses(allocation)
        self.serial = 0
        self.data_loss = DataLoss(self, original_application)

    def cleanup(self) -> None:
        result = self.result
        result["cleanup"]["resume"] = self.paused.resume()
        result["cleanup"]["hooks"] = self.reset_hooks()
        result["cleanup"]["auxiliaries"] = self.data_loss.cleanup_auxiliaries()
        if self.paused.pending:
            result["errors"].append("owned process resume not confirmed")
        if self.hooks:
            # Departed unit hooks no longer exist, but absence must be queried,
            # never presumed merely from an HTTP error.
            try:
                current = native_snapshot(self.bundle, self.service)
                endpoints = {replica["address"] for replica in current["replicas"]}
                departed = {}
                for endpoint, _ in self.hooks:
                    if endpoint not in endpoints:
                        original = self.hook_identities.get(endpoint)
                        require(original is not None, "original hook owner was not captured")
                        departed[endpoint] = observer.wait_absent(
                            self.bundle.observer, original["service"], original["node"], original["replica"])
                result["cleanup"]["departed_hook_endpoints"] = departed
                self.hooks = {(endpoint, name) for endpoint, name in self.hooks if endpoint not in departed}
            except Exception as error:
                result["errors"].append("hook departure observation: " + str(error))
            if self.hooks:
                result["errors"].append("qualification hook reset not confirmed")

    def scenario(self, name: str, action) -> None:
        evidence = self.result["scenarios"][name]
        evidence.pop("reason", None)
        evidence.update(status="RUNNING", started_at=time.time())
        try:
            action(evidence)
            evidence["status"] = "PASS"
        except MissingEvidence as error:
            evidence.update(status="MISSING", error=str(error))
        except KeyboardInterrupt:
            evidence.update(status="FAIL", error="KeyboardInterrupt: qualification interrupted")
            raise
        except Exception as error:
            evidence.update(status="FAIL", error=f"{type(error).__name__}: {error}")
        finally:
            evidence["finished_at"] = time.time()
            evidence["duration_seconds"] = evidence["finished_at"] - evidence["started_at"]
            self.result["identified_workload"] = self.ledger.records
            if os.environ.get("FUBE_PROGRESS") == "1":
                print(json.dumps({"scenario": name, "status": evidence["status"],
                                  "error": evidence.get("error")}), file=sys.stderr, flush=True)

    def wait(self, *, accept=None, timeout: float = 180, capture: dict | None = None,
             service: str | None = None, target: int = 3, minimum: int = 2,
             mixed: bool | None = None) -> dict:
        service = service or self.service
        def check():
            value = native_snapshot(self.bundle, service)
            if service == self.service:
                for replica in value["replicas"]:
                    if replica.get("address"):
                        self.hook_identities[replica["address"]] = {
                            "node": replica["node"], "replica": replica["replica"], "service": service}
            if capture is not None:
                capture["last_native_observation"] = value
            assert_data(value, service, self.mixed if mixed is None else mixed, target, minimum)
            if accept is not None and not accept(value):
                return False
            return value
        return wait_condition(check, "native data placement/identity/access", timeout)

    def converge(self, evidence: dict) -> dict:
        value = self.wait(accept=self.ledger.coherent, capture=evidence)
        evidence.update(observation=value, workload=self.ledger.compare(value))
        return value

    def writes(self, count: int, prefix: str, stop: threading.Event | None = None) -> dict:
        self.serial += 1
        before = time.monotonic()
        records = [self.client.write(f"{prefix}-{self.serial}-{index}", stop=stop) for index in range(count)]
        return {"requested": count, "successful": len(records), "started_at_monotonic": before,
                "finished_at_monotonic": time.monotonic(),
                "ids": [record["id"] for record in records],
                "sequences": [record["sequence"] for record in records],
                "commit_times_monotonic": [next(attempt["at"] for attempt in reversed(record["attempts"])
                    if attempt.get("http_status") == 200 and attempt.get("reply", {}).get("outcome") == "committed")
                    for record in records]}

    def hook(self, endpoint: str, name: str, value: int) -> dict:
        require(name in {"ack_delay_ms", "copy_delay_ms", "copy_ack_hold_ms"}
                and type(value) is int and 0 <= value <= {
                    "ack_delay_ms": 2000, "copy_delay_ms": 100, "copy_ack_hold_ms": 6000}[name],
                "qualification hook bounds")
        # Retain before sending: a lost response may have installed the hook.
        self.hooks.add((endpoint, name))
        status, reply = observer.request(endpoint, "test", {name: value})
        require(status == 200 and reply.get("qualification_only") is True
                and reply.get(name) == value, f"real qualification hook unavailable: {name}")
        if value == 0:
            self.hooks.discard((endpoint, name))
        return reply

    def reset_hooks(self, endpoints: list[tuple[str, str]] | None = None) -> list:
        evidence = []
        for endpoint, name in list(self.hooks if endpoints is None else endpoints):
            try:
                evidence.append({"endpoint": endpoint, "hook": name, "reset": self.hook(endpoint, name, 0)})
            except Exception as error:
                # Only confirmed native departure may excuse a vanished lifetime.
                evidence.append({"endpoint": endpoint, "hook": name, "error": str(error)})
        return evidence

    @contextmanager
    def delay(self, endpoints: list[str], name: str, milliseconds: int, evidence: dict):
        attempted = []
        evidence["hooks"] = []
        try:
            for endpoint in endpoints:
                attempted.append((endpoint, name))
                evidence["hooks"].append(self.hook(endpoint, name, milliseconds))
            yield
        finally:
            evidence["hook_cleanup"] = self.reset_hooks(attempted)

    def deployment_identity(self, evidence: dict) -> None:
        value = self.wait(capture=evidence)
        evidence["observation"] = value
        self.bundle.artifact("launchers/launch-mixed.py")
        evidence["selector_sha256"] = self.bundle.metadata["artifacts"]["launchers/launch-mixed.py"]["sha256"]
        evidence["node_engines"] = NODE_ENGINES
        evidence["processes"] = []
        for replica in value["replicas"]:
            expected = process_expected(self.allocation, self.bundle, self.service, replica, self.mixed)
            captured = processes.inspect_process(self.allocation, expected)
            evidence["processes"].append({"native_identity": expected, "process": captured})
        if not self.mixed:
            evidence["default_stateless"] = runtime.wait_observe(
                self.result["application"] + "/Singleton", observer=self.bundle.observer)
            evidence["default_empty"] = runtime.wait_stateful(
                self.result["application"] + "/Stateful", 1, 1, observer=self.bundle.observer)
            evidence["mixed_stateless_create"] = self.allocation.sf(
                "service", "create", "--app-id", self.result["application"].removeprefix("fabric:/"),
                "--name", self.result["application"] + "/MixedStateless",
                "--service-type", "RustRuntimeType", "--stateless", "--instance-count", "-1",
                "--activation-mode", "SharedProcess", "--singleton-scheme")
            evidence["mixed_stateless"] = self.stateless_siblings()
            for replica in value["replicas"]:
                sibling = next(item for item in evidence["mixed_stateless"] if item["rpc"]["node"] == replica["node"])
                require(sibling["native_pid"] == replica["rpc"]["pid"]
                        and sibling["rpc"]["host"] == replica["rpc"]["host"],
                        "RR data/stateless units did not share the native code-package host")
        self.client.endpoint = value["primary"]["endpoint"]

    def stateless_siblings(self) -> list:
        return runtime.wait_mixed(self.result["application"] + "/MixedStateless", self.bundle.observer)

    def unchanged_stateless(self, before: list) -> list:
        after = self.stateless_siblings()
        for original in before:
            current = next(item for item in after if item["rpc"]["node"] == original["rpc"]["node"])
            runtime.require_same_instance(current, original)
        return after

    def writes_100(self, evidence: dict) -> None:
        # A nonempty 300-item snapshot gives independently queried live copy a
        # useful observation window at the 20 ms/item qualification delay.
        evidence["writes"] = self.writes(300, "initial")
        self.converge(evidence)
        require(evidence["workload"]["successful"] >= 100
                and all(sequence > 0 for sequence in evidence["writes"]["sequences"]), "100 nonzero commits required")

    def identified_retry(self, evidence: dict) -> None:
        original = next(record for record in self.ledger.records.values() if record["committed"])
        baseline = self.converge(evidence)
        status, reply = observer.request(baseline["primary"]["endpoint"], "write",
                                {key: original[key] for key in ("id", "key", "value")})
        self.ledger.reply(original, status, reply)
        require(reply["duplicate"] is True and reply["sequence"] == original["sequence"],
                "identified duplicate was admitted again")
        evidence["identical_retry"] = reply
        conflict = {key: original[key] for key in ("id", "key", "value")}
        conflict["value"] += "-conflict"
        status, reply = observer.request(baseline["primary"]["endpoint"], "write", conflict)
        require(status in (400, 503) and reply.get("outcome") == "rejected"
                and "sequence" not in reply, "conflicting identity was not rejected before admission")
        evidence["conflicting_retry"] = {"http_status": status, "reply": reply}
        self.converge(evidence)

    def move(self, evidence: dict, kind: str | None = None) -> dict:
        before = self.wait(capture=evidence)
        candidates = [replica for replica in before["replicas"]
                      if replica["role"] == "ActiveSecondary"
                      and (kind is None or replica["rpc"]["engine_kind"] == kind)]
        require(bool(candidates), "planned MovePrimary requires an observed ActiveSecondary of the requested engine")
        target = candidates[0]["node"]
        evidence["move_request"] = observer.move_primary(self.bundle.observer, self.service, before, target)
        after = self.wait(capture=evidence, accept=lambda value:
                          value["primary"]["rpc"]["node"] == target
                          and observer.epoch_of(value) > observer.epoch_of(before))
        status, _ = observer.request(before["primary"]["endpoint"])
        old = next((replica for replica in after["replicas"]
                    if replica["replica"] == before["primary"]["rpc"]["replica"]), None)
        require(status == 503 and old is not None and old["role"] == "ActiveSecondary"
                and old["rpc"]["pid"] == before["primary"]["native_pid"],
                "old primary route must become 503 without replacing the process")
        evidence.update(before=before, after=after, old_primary_http_status=status)
        self.client.endpoint = after["primary"]["endpoint"]
        return after

    def planned_move(self, evidence: dict) -> None:
        self.move(evidence)
        evidence["post_move_writes"] = self.writes(5, "planned-move")
        self.converge(evidence)

    def apply_ack_delay(self, evidence: dict) -> None:
        before = self.converge(evidence)
        secondaries = [r for r in before["replicas"] if r["role"] == "ActiveSecondary"]
        require(len(secondaries) == 2, "ACK delay must cover both remote quorum candidates")
        endpoints = [r["address"] for r in secondaries]
        evidence["delayed_native_targets"] = [{"node": r["node"], "replica": r["replica"],
                                              "engine": r["rpc"]["engine_kind"]} for r in secondaries]
        with self.delay(endpoints, "ack_delay_ms", 2000, evidence):
            self.serial += 1
            request_id = f"ack-delay-{self.serial}"
            baseline = before["primary"]["rpc"]["engine"]["progress"]["committed"]
            evidence["samples"] = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                started = time.monotonic()
                write = pool.submit(self.client.write, request_id)
                blocked_after_receive = False
                while not write.done() and time.monotonic() - started < 8:
                    replicas = []
                    for target in before["replicas"]:
                        status, rpc = observer.request(target["address"], "diagnostics")
                        require(status == 200, "ACK observation route lost its owned lifetime")
                        replicas.append({"node": target["node"], "role": target["role"], "rpc": rpc})
                    elapsed = time.monotonic() - started
                    evidence["samples"].append({"elapsed_seconds": elapsed, "replicas": replicas,
                                                "client_completed": write.done()})
                    primary = next(r["rpc"] for r in replicas if r["role"] == "Primary")
                    received = all(request_id in r["rpc"]["state"]["results"]
                                   and r["rpc"]["engine"]["progress"]["received"] > baseline
                                   for r in replicas if r["role"] == "ActiveSecondary")
                    if received and elapsed >= .25 and not write.done():
                        require(primary["engine"]["progress"]["committed"] == baseline,
                                "receipt-only observations advanced quorum commitment")
                        blocked_after_receive = True
                    time.sleep(.025)
                record = write.result(timeout=45)
                evidence.update(write=record, elapsed_seconds=time.monotonic() - started,
                                blocked_after_receive=blocked_after_receive)
            require(blocked_after_receive and evidence["elapsed_seconds"] >= 1.8
                    and record["committed"], "actual receive/apply ACK delay did not block client quorum success")
            self.converge(evidence)

    def unavailable_quorum(self, evidence: dict) -> None:
        before = self.converge(evidence)
        evidence["before"] = before
        primary = before["primary"]
        secondaries = [replica for replica in before["replicas"] if replica["role"] == "ActiveSecondary"]
        require(len(secondaries) == 2 and len({r["rpc"]["pid"] for r in before["replicas"]}) == 3,
                "unavailable quorum requires independently hosted replicas")
        evidence["paused_processes"] = []
        self.serial += 1
        record = self.ledger.mutation(f"no-quorum-{self.serial}")
        try:
            for replica in secondaries:
                expected = process_expected(self.allocation, self.bundle, self.service, replica, self.mixed)
                expected["captured"] = processes.inspect_process(self.allocation, expected)
                evidence["paused_processes"].append(self.paused.pause(expected))
            sid = self.service.removeprefix("fabric:/").replace("/", "~")
            native = runtime.native_read(self.allocation, f"/Services/{quote(sid, safe='')}/$/GetPartitions?api-version=6.0")
            evidence["native_while_unavailable"] = native
            partitions = native if isinstance(native, list) else native["Items"]
            require(len(partitions) == 1 and partitions[0]["TargetReplicaSetSize"] == 3
                    and partitions[0]["MinReplicaSetSize"] == 2,
                    "unavailable quorum test changed native configuration size")
            started = time.monotonic()
            record["attempts"].append({"at": started, "outcome": "acceptance_unknown_until_HTTP_reply",
                                       "native_quorum_unavailable": True})
            status, reply = observer.request(primary["endpoint"], "write",
                                    {key: record[key] for key in ("id", "key", "value")}, timeout=9)
            outcome = self.ledger.reply(record, status, reply)
            require(status != 200 and outcome in {"rejected", "ambiguous"}, "unavailable quorum falsely committed")
            status, diagnostics = observer.request(primary["endpoint"], "diagnostics")
            require(status == 200 and diagnostics["engine"]["progress"]["committed"]
                    == primary["rpc"]["engine"]["progress"]["committed"],
                    "unavailable quorum advanced commitment from sends/receipts")
            evidence.update(write=record, duration_seconds=time.monotonic() - started, diagnostics=diagnostics)
        finally:
            evidence["resume"] = self.paused.resume()
        require(not self.paused.pending, "owned process resume not confirmed")
        self.converge(evidence)
        # Never turn the uncertain write into a success merely because it applied.
        evidence["accepted_write_outcome_after_recovery"] = record

    def lost_reply_dedup(self, evidence: dict) -> None:
        before = self.converge(evidence)
        self.serial += 1
        record = self.ledger.mutation(f"lost-reply-{self.serial}")
        endpoint = before["primary"]["endpoint"]
        url = urlsplit(endpoint)
        path = url.path.rsplit("/", 1)[0] + "/write?" + urlencode(
            {key: record[key] for key in ("id", "key", "value")})
        with socket.create_connection((url.hostname, url.port), timeout=3) as connection:
            connection.sendall(f"GET {path} HTTP/1.1\r\nHost: {url.hostname}:{url.port}\r\nConnection: close\r\n\r\n".encode())
            # Intentionally do not consume the response; acceptance is unknown.
        record["attempts"].append({"outcome": "ambiguous_transport", "reply_intentionally_unread": True})
        def replicated(value):
            states = [r["rpc"]["state"] for r in value["replicas"] if r["status"] == "Ready"]
            return len(states) == 3 and all(record["id"] in state["results"] for state in states)
        applied = self.wait(accept=replicated, capture=evidence)
        record["sequence"] = applied["primary"]["rpc"]["state"]["results"][record["id"]]
        evidence["before_move"] = applied
        self.move(evidence)
        status, reply = observer.request(self.client.endpoint, "write", {key: record[key] for key in ("id", "key", "value")})
        outcome = self.ledger.reply(record, status, reply)
        require(outcome in {"ambiguous", "committed"} and reply["duplicate"] is True,
                "lost-reply retry did not retain the same accepted identity")
        evidence["retry_outcome"] = outcome
        self.converge(evidence)

    def abrupt_primary_loss(self, evidence: dict) -> None:
        before = self.converge(evidence)
        old = next(replica for replica in before["replicas"] if replica["role"] == "Primary")
        siblings = self.stateless_siblings() if not self.mixed else None
        if siblings is not None:
            sibling = next(item for item in siblings if item["rpc"]["node"] == old["node"])
            require(sibling["native_pid"] == old["rpc"]["pid"] and sibling["rpc"]["host"] == old["rpc"]["host"],
                    "abrupt loss fixture has no colocated stateless unit")
            evidence["stateless_siblings_before"] = siblings
        expected = process_expected(self.allocation, self.bundle, self.service, old, self.mixed)
        expected["captured"] = processes.inspect_process(self.allocation, expected)
        evidence["native_identity"] = expected
        evidence["kill"] = processes.inspect_process(self.allocation, expected, "kill")
        after = self.wait(capture=evidence, accept=lambda value:
            value["primary"]["rpc"]["host"] != old["rpc"]["host"]
            and value["primary"]["rpc"]["engine_incarnation"] != old["rpc"]["engine_incarnation"]
            and observer.epoch_of(value) > observer.epoch_of(before))
        self.client.endpoint = after["primary"]["endpoint"]
        evidence["process_wide_not_per_unit"] = True
        evidence["post_failure_writes"] = self.writes(5, "abrupt-primary-loss")
        self.converge(evidence)
        evidence["lost_reply_retries_after_recovery_copy"] = []
        for record in list(self.ledger.records.values()):
            if any(attempt.get("reply_intentionally_unread") for attempt in record["attempts"]):
                original_sequence = record["sequence"]
                status, reply = observer.request(self.client.endpoint, "write",
                                        {key: record[key] for key in ("id", "key", "value")})
                outcome = self.ledger.reply(record, status, reply)
                require(outcome in {"ambiguous", "committed"} and reply.get("duplicate") is True
                        and reply["sequence"] == original_sequence,
                        "recovery copy expired a lost-reply identity or changed its sequence")
                evidence["lost_reply_retries_after_recovery_copy"].append(reply)
        new_primary = next(replica for replica in after["replicas"] if replica["role"] == "Primary")
        fresh = process_expected(self.allocation, self.bundle, self.service, new_primary, self.mixed)
        evidence["new_primary_native_identity"] = fresh
        evidence["new_primary_process"] = processes.inspect_process(self.allocation, fresh)
        require(fresh["host"] != expected["host"], "abrupt recovery did not have a new native host identity")
        previous = {identity(replica) for replica in before["replicas"]}
        replacements = [replica for replica in after["replicas"] if identity(replica) not in previous]
        require(bool(replacements), "killed host had no independently observed replacement")
        evidence["replacement_hosts"] = []
        for replica in replacements:
            replacement = process_expected(self.allocation, self.bundle, self.service, replica, self.mixed)
            require(replacement["host"] != expected["host"], "killed host identity was reused")
            evidence["replacement_hosts"].append({
                "native_identity": replacement, "process": processes.inspect_process(self.allocation, replacement)})
        if not self.mixed:
            after_siblings = self.stateless_siblings()
            for original in siblings:
                current = next(item for item in after_siblings if item["rpc"]["node"] == original["rpc"]["node"])
                if original["rpc"]["node"] == old["node"]:
                    require(current["rpc"]["host"] != original["rpc"]["host"]
                            and current["native_entry_point_instance"] != original["native_entry_point_instance"],
                            "process-wide loss did not replace the colocated stateless host")
                else:
                    runtime.require_same_instance(current, original)
            evidence["stateless_siblings_after"] = after_siblings
            evidence["default_stateless_recovered"] = runtime.wait_observe(
                self.result["application"] + "/Singleton", observer=self.bundle.observer)
            evidence["default_empty_recovered"] = runtime.wait_stateful(
                self.result["application"] + "/Stateful", 1, 1, observer=self.bundle.observer)

    def per_unit_close(self, evidence: dict) -> None:
        before = self.converge(evidence)
        siblings = self.stateless_siblings() if not self.mixed else None
        primary = before["primary"]["rpc"]
        auxiliary = self.result["application"] + "/CloseIsolation"
        evidence["create"] = create_data_service(
            self.allocation, self.result["application"], auxiliary, (primary["node"],), 1, 1)
        # The auxiliary need not itself contain both engine kinds.
        aux = self.wait(service=auxiliary, target=1, minimum=1, mixed=False if primary["engine_kind"] == "rust" else None,
                        capture=evidence, accept=lambda value: value["primary"]["rpc"]["pid"] == primary["pid"])
        require(aux["primary"]["rpc"]["host"] == primary["host"], "per-unit Close did not share the main data host")
        self.allocation.sf("service", "delete", "--service-id", auxiliary.removeprefix("fabric:/").replace("/", "~"))
        app_id = self.result["application"].removeprefix("fabric:/")
        wait_condition(lambda: not any(item["name"] == auxiliary for item in runtime.items(
            self.allocation.sf("service", "list", "--application-id", app_id))),
            "native auxiliary deletion", 60)
        evidence["native_departure"] = observer.wait_absent(self.bundle.observer, auxiliary,
            aux["primary"]["rpc"]["node"], aux["primary"]["rpc"]["replica"])
        after = self.converge(evidence)
        unchanged = next(replica for replica in after["replicas"] if replica["role"] == "Primary")
        require(identity(unchanged) == identity(next(replica for replica in before["replicas"] if replica["role"] == "Primary")),
                "per-unit deletion replaced an unrelated main data unit")
        status, _ = observer.request(aux["primary"]["endpoint"])
        require(status in (404, 503), "deleted unit retained a usable owned route")
        evidence.update(auxiliary_before=aux, unrelated_before=before, unrelated_after=after,
                        old_auxiliary_http_status=status)
        if siblings is not None:
            evidence["stateless_siblings_before"] = siblings
            evidence["stateless_siblings_after"] = self.unchanged_stateless(siblings)

    def direction(self, kind: str, evidence: dict) -> None:
        value = self.wait(capture=evidence)
        evidence["move"] = {}
        if value["primary"]["rpc"]["engine_kind"] != kind:
            value = self.move(evidence["move"], kind)
        else:
            # Establish the role through a native MovePrimary in this direction,
            # not by relying on initial placement.
            other = "native-classic-v1" if kind == "rust" else "rust"
            self.move(evidence["move"], other)
            evidence["move_back"] = {}
            value = self.move(evidence["move_back"], kind)
        require(value["primary"]["rpc"]["engine_kind"] == kind, "native MovePrimary direction mismatch")
        other = "native-classic-v1" if kind == "rust" else "rust"
        evidence["nonempty_writes"] = self.writes(10, "direction-" + kind)
        evidence["apply_ack_delay"] = {}
        self.apply_ack_delay(evidence["apply_ack_delay"])
        evidence["replacement_copy"] = {}
        copy_scenario.run(self, evidence["replacement_copy"], target_kind=other, hold_copy_ack=True)
        after = self.converge(evidence)
        # No client write may be used to establish a newly promoted session.
        # The freshly copied opposite-engine replica must support native
        # movement and then movement back with the exact existing prefix.
        evidence["post_copy_no_write_moves"] = []
        boundary = after["primary"]["rpc"]["state"]["last"]
        original_replicas = {identity(replica) for replica in after["replicas"]}
        for selected_kind in (other, kind, other, kind):
            moved = {"requested_engine": selected_kind, "no_intervening_client_writes": True}
            evidence["post_copy_no_write_moves"].append(moved)
            moved_after = self.move(moved, selected_kind)
            if selected_kind == "rust":
                moved_after = self.wait(capture=moved, accept=lambda value: no_write_native_acks(value, boundary))
                moved["actual_fresh_native_ack_frontiers"] = moved_after["primary"]["rpc"]["engine"]["peers"]
            self.ledger.compare(moved_after)
            require({identity(replica) for replica in moved_after["replicas"]} == original_replicas
                    and all(replica["rpc"]["state"]["last"] == boundary for replica in moved_after["replicas"]),
                    "post-copy no-write movement changed replica lifetimes or reused/advanced a sequence")
        after = self.converge(evidence)
        members = {replica["replica"] for replica in after["replicas"]}
        for replica in after["replicas"]:
            if replica["role"] == "Primary" and replica["rpc"]["engine_kind"] == "rust":
                require(all(peer["replica"] in members for peer in replica["rpc"]["engine"]["peers"]),
                        "retired configuration peer retained after replacement convergence")
        evidence["native_issued_peer_observations"] = [{
            "node": r["node"], "replica": r["replica"], "role": r["role"],
            "epoch": r["rpc"]["native_epoch"], "replication_address": r["rpc"]["replication_address"],
            "observed_primary": r["rpc"].get("observed_primary"),
            "peers": r["rpc"]["engine"].get("peers"),
        } for r in after["replicas"]]
        rust = [r for r in after["replicas"] if r["rpc"]["engine_kind"] == "rust"]
        if not any(r["rpc"].get("observed_primary") or any(peer.get("address") for peer in
                   r["rpc"]["engine"].get("peers", [])) for r in rust):
            raise MissingEvidence("data/copy ran but Rust peer addresses/observed-primary identity are not exposed")

    def ledger_capacity_backpressure(self, evidence: dict) -> None:
        before = self.converge(evidence)
        endpoint = before["primary"]["endpoint"]
        self.client.endpoint = endpoint
        deadline = time.monotonic() + 300
        rejected = None
        admitted = 0
        # This is deliberately last: the partition-lifetime ledger cannot be
        # cleared to make later scenarios pass.
        for index in range(4097):
            require(time.monotonic() < deadline, "bounded live ledger saturation deadline")
            record = self.ledger.mutation(f"ledger-capacity-{index}")
            status, reply = observer.request(endpoint, "write", {key: record[key] for key in ("id", "key", "value")})
            outcome = self.ledger.reply(record, status, reply)
            if outcome == "rejected":
                require("provider" in reply.get("error", "").lower()
                        and any(token in reply.get("error", "").lower()
                                for token in ("identity ledger", "history", "resource")),
                        "rejection was not actual provider capacity/backpressure")
                rejected = record
                break
            if outcome == "ambiguous":
                self.client.write(record["id"])
            admitted += 1
        require(rejected is not None, "new identities were not rejected at the finite provider limit")
        evidence.update(new_successful_writes=admitted, capacity_rejection=rejected)
        full = self.converge(evidence)
        state = full["primary"]["rpc"]["state"]
        require(len(state["results"]) == 4096 and state["history_count"] == 4096
                and state["retained_bytes"] <= 16 * 1024 * 1024,
                "observed finite provider history/identity capacity differs")
        original = next(record for record in self.ledger.records.values() if record["committed"])
        status, reply = observer.request(endpoint, "write", {key: original[key] for key in ("id", "key", "value")})
        outcome = self.ledger.reply(original, status, reply)
        require(outcome in {"ambiguous", "committed"} and reply.get("duplicate") is True
                and reply["sequence"] == original["sequence"], "capacity expired a previously committed identity")
        evidence["old_identity_retry_at_capacity"] = reply
        self.converge(evidence)

    def run(self) -> None:
        self.scenario("deployment_identity", self.deployment_identity)
        if self.result["scenarios"]["deployment_identity"]["status"] != "PASS":
            # Nothing below can qualify a peer that did not activate and prove
            # its real native deployment/executable identity. Preserve MISSING
            # rather than spending every scenario timeout on the same failure.
            self.result["errors"].append("deployment identity failed; remaining scenarios not executed")
            return
        self.scenario("writes_100", self.writes_100)
        if self.result["scenarios"]["writes_100"]["status"] != "PASS":
            self.result["errors"].append("baseline writes failed; dependent scenarios not executed")
            return
        actions = (
            ("identified_retry", self.identified_retry),
            ("planned_move", self.planned_move),
            ("apply_ack_delay", self.apply_ack_delay),
            ("replacement_copy", partial(copy_scenario.run, self)),
            ("copy_cancellation_recovery", partial(copy_scenario.run, self, cancel=True)),
            ("lost_reply_dedup", self.lost_reply_dedup),
            ("unavailable_quorum", self.unavailable_quorum),
            ("abrupt_primary_loss", self.abrupt_primary_loss),
            ("per_unit_close", self.per_unit_close),
            ("stale_wire_receipts", partial(wire.run, self)),
            ("authoritative_data_loss", self.data_loss.run),
        )
        for name, action in actions:
            self.scenario(name, action)
        if self.mixed:
            self.scenario("rust_primary_native_secondary", partial(self.direction, "rust"))
            self.scenario("native_primary_rust_secondary", partial(self.direction, "native-classic-v1"))
            self.scenario("native_interrupted_copy_epoch",
                          partial(copy_scenario.run, self, move_during_copy=True))
        self.scenario("ledger_capacity_backpressure", self.ledger_capacity_backpressure)
        self.result["identified_workload"] = self.ledger.records
