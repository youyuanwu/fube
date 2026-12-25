"""Offline input, runner and behavioral-check models, not native qualification."""
import contextlib
from argparse import Namespace
import copy
import io
import json
import os
import tarfile
import time
import unittest
from unittest.mock import patch

from tests import ROOT, suites
from tests.onebox import txn
from tests.onebox.client_runtime import client_validation, runtime_validation
from tests.onebox.native_data import validation as data_validation
from tests.onebox.shared import ci, data, evidence as proof, fixture, provenance, runtime
from tests.offline.onebox.native_data import test_fube_data_test as fixtures
from tests.offline.onebox.native_data import test_txn as txn_fixtures


class ProofFiles(fixtures.ProjectFiles):
    def setUp(self):
        super().setUp()
        self.current = {
            "source": "a" * 40, "tree": "b" * 40, "checkout": "a" * 40, "head": "c" * 40,
            "merge": "a" * 40, "run_id": "100", "attempt": "1", "clean": True,
        }
        self.env = patch.dict(os.environ, {
            "GITHUB_SHA": "a" * 40, "FUBE_CI_HEAD": "c" * 40, "FUBE_CI_MERGE": "a" * 40,
            "GITHUB_RUN_ID": "100", "GITHUB_RUN_ATTEMPT": "1", "FUBE_CI_RUN_ID": "100",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.context = patch.object(provenance, "context", side_effect=lambda: copy.deepcopy(self.current))
        self.context.start()
        self.addCleanup(self.context.stop)
        self.directory = self.root / "onebox"
        self.directory.mkdir()
        self.data_dir = self.bundle("onebox/data")
        self.txn_dir = self.directory / "txn"
        self.txn_build = txn_fixtures.make_bundle(self.txn_dir, self.current["source"])
        source = patch.object(txn, "source", return_value={
            key: self.txn_build[key] for key in ("head", "dirty", "source_sha256")})
        source.start()
        self.addCleanup(source.stop)
        self.tar = self.root / "bundle.tar.gz"
        with tarfile.open(self.tar, "w:gz") as archive:
            archive.add(self.directory, arcname=".")
        self.archive = self.root / "native.tar.zst"
        self.archive.write_bytes(b"modeled upstream nextest archive")
        self.standalone = self.root / "standalone.tar"
        self.standalone.write_bytes(b"modeled upstream standalone bundle")
        metadata = patch.object(provenance, "build_metadata", return_value={
            "target": "x86_64-unknown-linux-gnu", "profile": "debug",
            "rustc": "rustc fixture", "cargo": "cargo fixture", "nextest": "cargo-nextest fixture",
            "cargo_lock": proof.identity(ROOT / "Cargo.lock"),
            "toolchain": proof.identity(ROOT / "rust-toolchain.toml"),
        })
        metadata.start()
        self.addCleanup(metadata.stop)
        self.producer = self.root / "producer.json"
        self.assertEqual(self.cli("produce", "--bundle-tar", self.tar, "--bundle-dir", self.directory,
                                  "--archive", self.archive, "--standalone-bundle", self.standalone,
                                  "--out", self.producer), 0)
        self.built = proof.read(self.producer)

    def cli(self, *args):
        if args[0] == "produce" and "--standalone-bundle" not in args:
            args = (*args, "--standalone-bundle", self.standalone)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            result = ci.main([str(arg) for arg in args])
        self.last_stdout = output.getvalue()
        return result

    def emit(self, path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
        return path

    def validated(self, route):
        path = self.root / "workers" / route / "validated-input.json"
        self.assertEqual(self.cli("validate", "--receipt", self.producer, "--bundle-tar", self.tar,
                                  "--bundle-dir", self.directory, "--archive", self.archive,
                                  "--route", route, "--out", path), 0, self.last_stdout)
        return path

    def provenance(self):
        return {
            "executable_source_revision": self.current["source"],
            "bundle_manifest_sha256": self.built["inputs"]["manifest"]["sha256"],
            "ci_head": self.current["head"], "ci_merge": self.current["merge"], "ci_run_id": "100",
            **{name + "_sha256": entry["sha256"] for name, entry in self.built["inputs"].items()
               if name.endswith("_script")},
        }

    @staticmethod
    def upload():
        return {"path": "fube-data-" + "d" * 32, "absence_verified": True,
                "native_response": {"status": 404, "body": None}}

    @staticmethod
    def copy_proof(ack=False, source_kind="rust"):
        result = {"concurrent_writes": {"successful": 100},
                  "live_copy": {"commits_inside_observed_build_horizon_window": 100}}
        if ack:
            result["destination_copy_ack"] = {
                "blocked_after_receive": True, "released": True, "negative_observations": 2,
                "held_operation": {"sequence": 12, "boundary": 10},
                "source_eos": ({
                    "kind": "destination_EOS_receipt_at_source",
                    "peer": {"replica": 42, "copy_horizon": 10, "copy_received": -1,
                             "copy_applied": 11, "copy_finish": 20, "applied": 0, "building": True},
                } if source_kind == "rust" else {
                    "kind": "native_source_enumeration_EOS_and_destination_CopyEnd_receipt",
                    "observation": {"requested_horizon": 10, "enumeration_end": True, "items": 12,
                                    "begin_count": 13, "end_count": 13, "callback_count": 13},
                }),
                "completed_native_replica": {"replica": 42, "status": "Ready", "rpc": {"copy_ack_hold": {
                    "released": True, "acknowledged": True, "held": False,
                    "expired": False, "cancelled": False, "sequence": 12,
                    "boundary": 10, "copy_end_received": True}}},
            }
        return result

    def essential_data(self, profile, reject_quorum=False):
        nodes = ["N0020", "N0040", "N0010"] if profile == "rust" else ["N0020", "N0030", "N0010"]
        kinds = ["rust"] * 3 if profile == "rust" else [data.NODE_ENGINES[node] for node in nodes]
        rows = [{
            "node": node, "replica": 1000 + index, "incarnation": 2000 + index if kind == "rust" else "engine-" + node,
            "engine_incarnation": "engine-" + node, "host": "host-" + node,
            "pid": 3000 + index, "engine_kind": kind,
        } for index, (node, kind) in enumerate(zip(nodes, kinds))]
        service, partition = "fabric:/Fixture/Data", "data-partition"
        initial = {"initial-1-" + str(index): index + 1 for index in range(100)}

        def writes(results):
            return {"requested": len(results), "successful": len(results),
                    "ids": list(results), "sequences": list(results.values())}

        def snapshot(results, primary=0, configuration=1, members=None, name=service, part=partition):
            replicas = []
            members = members or rows
            for index, member in enumerate(members):
                rpc = {**member, "profile": "fube-data-v1", "partition": part}
                endpoint = "http://" + rpc["node"] + "/" + part + "/" + str(rpc["replica"]) + "/service"
                role = "Primary" if index == primary else "ActiveSecondary"
                rpc.update(role=role, current_role=role, service_address=endpoint,
                           state={"last": max(results.values()), "copy_in_progress": False, "results": results,
                                  "values": {"key-" + key: "value-" + key for key in results},
                                  "history_count": len(results), "retained_bytes": len(results) * 100},
                           engine={"closed": False, "fault": None, "copy_done": True,
                                   "progress": dict.fromkeys(data_validation.PROGRESS_SPEC, max(results.values()))})
                if role == "ActiveSecondary" and rpc["engine_kind"] == "native-classic-v1":
                    rpc["engine"]["progress"].update(assigned=0, committed=0, completed=0, client_completed=0)
                elif role == "Primary" and rpc["engine_kind"] == "rust":
                    rpc["engine"]["progress"]["applied"] = 0
                replicas.append({
                    "node": rpc["node"], "replica": rpc["replica"], "role": "Primary" if index == primary else "ActiveSecondary",
                    "status": "Ready", "address": endpoint, "service_http_status": 200 if index == primary else 503,
                    "deployed": {"host_process_id": rpc["pid"]}, "rpc": rpc,
                })
            placed = replicas[primary]
            return {
                "observer": "fube-client", "service": name, "partition": part,
                "native_partition": {"target": len(members), "minimum": 1 if len(members) == 1 else 2,
                                     "status": "Ready", "epoch": {"data_loss": 1, "configuration": configuration}},
                "replicas": replicas, "primary": {
                    "resolver": "fube-client", "endpoint": placed["address"],
                    "native_pid": placed["rpc"]["pid"], "rpc": copy.deepcopy(placed["rpc"])},
            }

        def workload(results, successful=None):
            return {"successful": len(results) if successful is None else successful,
                    "accepted": len(results), "last": max(results.values())}

        def process(rpc, action="inspect"):
            return {
                "pid": rpc["pid"], "host": rpc["host"], "start_ticks": rpc["pid"] * 10,
                "code_sequence": rpc["pid"] * 100, "action": action,
                "executable_sha256": self.built["inputs"]["app" if rpc["engine_kind"] == "rust" else "native_oracle"]["sha256"],
                "classification": "native-free" if rpc["engine_kind"] == "rust" else "native-classic-dynamic",
                "native_libraries": dict.fromkeys(("fabricruntime", "fabriccommon", "fabricclient"),
                                                rpc["engine_kind"] != "rust"),
                "activation_environment": {
                    "Fabric_NodeName": rpc["node"], "Fabric_ApplicationHostId": rpc["host"],
                    "Fabric_CodePackageInstanceSeqNum": str(rpc["pid"] * 100)},
            }

        def expected(rpc, captured=False):
            return {
                "native_pid": rpc["pid"], "host": rpc["host"], "node": rpc["node"], "kind": rpc["engine_kind"],
                "engine_sha256": process(rpc)["executable_sha256"],
                "native_entry_point_instance": str(rpc["pid"] * 100 + 1), "native_code_version": "1.1",
                "native_query": {
                    "Name": "Code", "ServiceManifestName": "RustRuntimeService", "Version": "1.1",
                    "MainEntryPoint": {"ProcessId": str(rpc["pid"]), "InstanceId": str(rpc["pid"] * 100 + 1)}},
                **({"captured": process(rpc)} if captured else {}),
            }

        def duplicate(request_id, sequence):
            return {"request_id": request_id, "sequence": sequence, "duplicate": True, "outcome": "committed"}

        def move(before, after):
            return {"before": before, "after": after, "old_primary_http_status": 503,
                    "move_request": {"request": "MovePrimary", "constraints": "enforced",
                                     "native_request_completed": True, "partition": partition,
                                     "target": after["primary"]["rpc"]["node"]}}

        baseline = snapshot(initial)
        values = {"key-" + key: "value-" + key for key in initial}
        for replica in baseline["replicas"]:
            replica["rpc"]["state"]["values"] = values
        baseline["primary"]["rpc"]["state"]["values"] = values
        original_id = next(iter(initial))
        post_move = {"planned-move-2-" + str(index): 101 + index for index in range(5)}
        moved_results = {**initial, **post_move}
        moved = snapshot(moved_results, primary=1, configuration=2)
        lost_id, lost_sequence = "lost-reply-6", 106
        lost_results = {**moved_results, lost_id: lost_sequence}
        lost_before = snapshot(lost_results, primary=1, configuration=2)
        lost_after = snapshot(lost_results, configuration=3)
        retry = duplicate(lost_id, lost_sequence)
        record = {"id": lost_id, "key": "key-" + lost_id, "value": "value-" + lost_id,
                  "sequence": lost_sequence, "committed": True, "attempts": [
                      {"outcome": "ambiguous_transport", "reply_intentionally_unread": True},
                      {"http_status": 200, "reply": retry}, {"http_status": 200, "reply": retry}]}
        no_quorum = {"id": "no-quorum-7", "sequence": 107, "committed": False, "attempts": [
            {"outcome": "acceptance_unknown_until_HTTP_reply", "native_quorum_unavailable": True},
            {"http_status": 202, "reply": {"request_id": "no-quorum-7", "outcome": "ambiguous",
                                         "sequence": 107, "duplicate": False}}]}
        if reject_quorum:
            no_quorum["sequence"] = None
            no_quorum["attempts"][1] = {
                "http_status": 503, "reply": {"request_id": "no-quorum-7", "outcome": "rejected", "duplicate": False}}
        recovered_results = lost_results if reject_quorum else {**lost_results, "no-quorum-7": 107}
        recovered = snapshot(recovered_results, configuration=3)
        old = recovered["primary"]["rpc"]
        diagnostics = copy.deepcopy(old)
        diagnostics["engine"]["progress"]["committed"] = 106
        post_failure = {"abrupt-primary-loss-8-" + str(index): max(recovered_results.values()) + 1 + index
                        for index in range(5)}
        failure_results = {**recovered_results, **post_failure}
        replaced_rows = copy.deepcopy(rows)
        replaced_rows[0].update(host="replacement-host", pid=4000, engine_incarnation="replacement-engine",
                                incarnation=4001 if kinds[0] == "rust" else "replacement-engine")
        failed_over = snapshot(failure_results, primary=1, configuration=4, members=replaced_rows)
        new = failed_over["primary"]["rpc"]
        auxiliary_row = {**replaced_rows[1], "replica": 9001,
                         "incarnation": 9002 if kinds[1] == "rust" else "auxiliary-engine",
                         "engine_incarnation": "auxiliary-engine"}
        auxiliary = snapshot({"auxiliary": 1}, members=[auxiliary_row],
                             name="fabric:/Fixture/CloseIsolation", part="auxiliary-partition")
        capacity_results = dict(failure_results)
        capacity_results.update({"c-" + str(index): index + 1 for index in range(len(failure_results), 4096)})
        full = snapshot(capacity_results, configuration=4, members=replaced_rows)
        rejection = {"id": "capacity-rejected", "sequence": None, "committed": False, "attempts": [{
            "http_status": 503, "reply": {"request_id": "capacity-rejected", "outcome": "rejected",
                                        "duplicate": False, "error": "native resource limit: provider history/identity ledger"}}]}
        scenarios = {
            "writes_100": {"writes": writes(initial), "observation": baseline,
                           "workload": {**workload(initial), "results": initial, "values": values}},
            "identified_retry": {
                "identical_retry": duplicate(original_id, 1),
                "conflicting_retry": {"http_status": 503, "reply": {
                    "outcome": "rejected", "request_id": original_id, "duplicate": False,
                    "error": "invalid input: conflicting request identity"}},
                "workload": workload(initial), "observation": baseline},
            "planned_move": {
                **move(baseline, snapshot(initial, primary=1, configuration=2)),
                "post_move_writes": writes(post_move), "observation": moved, "workload": workload(moved_results)},
            "lost_reply_dedup": {**move(lost_before, lost_after), "before_move": lost_before,
                                "observation": lost_after, "workload": workload(lost_results), "retry_outcome": "committed"},
            "unavailable_quorum": {
                "before": lost_after, "observation": recovered, "workload": workload(recovered_results, 106),
                "paused_processes": [process(r["rpc"], "pause") for r in lost_after["replicas"][1:]],
                "resume": [process(r["rpc"], "resume") for r in lost_after["replicas"][1:]],
                "native_while_unavailable": {"Items": [{
                    "TargetReplicaSetSize": 3, "MinReplicaSetSize": 2, "PartitionInformation": {"Id": partition}}]},
                "write": no_quorum, "accepted_write_outcome_after_recovery": no_quorum, "diagnostics": diagnostics},
            "abrupt_primary_loss": {
                "observation": failed_over, "workload": workload(failure_results, len(failure_results) - (not reject_quorum)),
                "native_identity": expected(old, captured=True),
                "kill": {**process(old, "kill"), "old_process_exit_confirmed": True},
                "process_wide_not_per_unit": True, "new_primary_native_identity": expected(new),
                "new_primary_process": process(new),
                "replacement_hosts": [{"native_identity": expected(failed_over["replicas"][0]["rpc"]),
                                       "process": process(failed_over["replicas"][0]["rpc"])}],
                "post_failure_writes": writes(post_failure), "lost_reply_retries_after_recovery_copy": [retry]},
            "per_unit_close": {
                "observation": failed_over, "workload": workload(failure_results, len(failure_results) - (not reject_quorum)),
                "unrelated_before": failed_over, "unrelated_after": failed_over, "auxiliary_before": auxiliary,
                "old_auxiliary_http_status": 404, "native_departure": {
                    "observer": "fube-client", "node": new["node"], "service": auxiliary["service"],
                    "fixture_contacted": False, "deployed": []}},
            "ledger_capacity_backpressure": {
                "observation": full, "workload": workload(capacity_results, 4096 - (not reject_quorum)),
                "new_successful_writes": 4096 - len(failure_results), "capacity_rejection": rejection,
                "old_identity_retry_at_capacity": duplicate(original_id, 1)},
        }
        if profile == "rust":
            def siblings(members):
                return [{"native_pid": row["pid"], "native_entry_point_instance": row["pid"] * 100 + 1,
                         "rpc": {"node": row["node"], "partition": "stateless-" + row["node"],
                                 "instance": index + 1, "incarnation": index + 1,
                                 "pid": row["pid"], "host": row["host"]}} for index, row in enumerate(members)]
            scenarios["abrupt_primary_loss"].update(
                stateless_siblings_before=siblings(rows), stateless_siblings_after=siblings(replaced_rows))
            scenarios["per_unit_close"].update(
                stateless_siblings_before=siblings(replaced_rows), stateless_siblings_after=siblings(replaced_rows))
        processes = [{"native_identity": expected(r["rpc"]), "process": process(r["rpc"])}
                     for r in baseline["replicas"]]
        return scenarios, {lost_id: record}, processes

    def data_report(self, profile, name, owner, container, start, reject_quorum=False):
        required = data.required_scenarios(profile)
        scenarios = {case: {"status": "PASS", "started_at": start + index / 100,
                            "finished_at": start + (index + 1) / 100}
                     for index, case in enumerate(required)}
        essential, ledger, processes = self.essential_data(profile, reject_quorum)
        for case, evidence in essential.items():
            scenarios[case].update(evidence)
        scenarios["deployment_identity"]["processes"] = processes
        scenarios["apply_ack_delay"].update(blocked_after_receive=True, elapsed_seconds=2.0)
        for case in ("replacement_copy", "copy_cancellation_recovery"):
            scenarios[case].update(self.copy_proof())
        groups = [{"primary_kind": "rust", "receipts": []}]
        if profile == "native-data":
            groups.append({"primary_kind": "native-classic-v1", "receipts": []})
        for index, (role, kind) in enumerate((
                ("Primary", "stale_epoch"), ("Primary", "wrong_sender"), ("Primary", "wrong_target"),
                ("ActiveSecondary", "wrong_sender"), ("ActiveSecondary", "stale_copy_ack"),
                ("ActiveSecondary", "wrong_target"))):
            group = groups[0 if profile == "rust" or index < 3 else 1]
            group["receipts"].append({
                "rust_role": role, "kind": kind,
                "peer_correlation": {
                    "source_kind": "rust", "destination_kind": "rust" if profile == "rust" else "native-classic-v1",
                    "wire_delivery": {
                        "classification": "destination_kernel_ingress_not_native_parse_or_rejection",
                        "frame_sha256": "e" * 64, "frame_bytes": 100,
                    },
                },
            })
        scenarios["stale_wire_receipts"]["coverage"] = groups
        scenarios["authoritative_data_loss"].update({
            case: {
                "native_fas": {"native_cleanup_terminal": True},
                "before": {"native_partition": {"epoch": {"data_loss": 1, "configuration": 2}}},
                "after_native_data_loss": {"native_partition": {"epoch": {"data_loss": 2, "configuration": 2}}},
                "actual_survivor_callbacks": [{
                    "engine_kind": "rust", "state": {
                        "data_loss_calls": 1, "data_loss_changed_calls": 1 if changed else 0,
                        "last_data_loss_boundary": 5 if changed else None}}],
            } for case, changed in (("unchanged", False), ("changed", True))
        })
        if profile == "native-data":
            for case in data.MIXED_SCENARIOS[:2]:
                moves = (["native-classic-v1", "rust"] * 2 if case.startswith("rust_primary")
                         else ["rust", "native-classic-v1"] * 2)
                scenarios[case].update(
                    apply_ack_delay={"blocked_after_receive": True},
                    replacement_copy=self.copy_proof(ack=True, source_kind=(
                        "rust" if case.startswith("rust_primary") else "native-classic-v1")),
                    post_copy_no_write_moves=[{
                        "requested_engine": engine, "no_intervening_client_writes": True,
                        "old_primary_http_status": 503,
                        **({"actual_fresh_native_ack_frontiers": [{
                            "replica": replica, "received": 10, "applied": 10,
                            "building": False, "cleanup_required": False} for replica in (1, 2)],
                            "last_native_observation": {"primary": {"rpc": {
                                "engine_kind": "rust", "state": {"last": 10},
                                "engine": {"progress": {"assigned": 10, "committed": 10}},
                            }}}}
                           if engine == "rust" else {}),
                    } for engine in moves])
            scenarios["native_interrupted_copy_epoch"].update(self.copy_proof())
            scenarios["native_interrupted_copy_epoch"].update(
                before={"native_partition": {"epoch": {"data_loss": 1, "configuration": 2}}},
                observation={"native_partition": {"epoch": {"data_loss": 1, "configuration": 3}}},
                interrupt_move={"native_move": "accepted"})
        return {
            "profile": profile, "sf_version": "11.8.121.4", "status": "PASS", "errors": [], "missing_or_failed": [],
            "required_scenarios": list(required), "scenarios": scenarios, "identified_workload": ledger,
            "onebox": name, "owner": owner, "container_id": container,
            "provenance": self.provenance(),
            "bundle": {
                "source_revision": self.current["source"], "version": data.BUNDLE_VERSION,
                "profile": data.BUNDLE_PROFILE, "artifacts": {
                    name: {"sha256": self.built["inputs"][key]["sha256"]} for name, key in (
                        ("bin/rust-runtime-app", "app"), ("bin/runtime_observer", "observer"),
                        ("bin/native-replicator-oracle", "native_oracle"),
                        ("legacy/build-info.json", "nested_manifest"))},
            },
            "cleanup": {
                "application": "deleted; absence confirmed", "type": "unprovisioned; absence confirmed",
                "upload": "original reservation removed", "image_store_upload": self.upload(),
                "onebox": "caller-owned allocation retained",
            },
            "auxiliary_data_services": [{
                "mixed": False, "eligible_nodes": ["N0020", "N0040", "N0050"] if profile == "native-data"
                else list(data.NODE_ENGINES), "changed": changed, "target": 3, "minimum": 2,
                "cleanup": {"native_absence_confirmed": True, "original_routes_retired": True},
            } for changed in (False, True)],
        }

    def native_reports(self, allocation, start):
        digest = self.built["inputs"]["native_archive"]["sha256"]
        common = {"runtime_version": "11.8.121.4", "profile": "clear", "archive_sha256": digest}
        nodes = dict.fromkeys((
            "typed_fields_match_http", "binary_ports_match_onebox_manifest", "exact_name_hit_miss_case_prefix",
            "status_default_all_up_down", "empty_name_token_omitted",
            "valid_continuation_after_final_id_is_empty", "connection_survives_native_error"), True)
        nodes["native_node_count"] = 5
        nodes["native_observation_start_unix_ms"] = int(start * 1000) + 1
        nodes["native_observation_end_unix_ms"] = int(start * 1000) + 10
        gateway = {"address": "172.30.91.11:19000", "node_name": "N0010",
                   "node_id": "123", "node_instance": 456}
        furpc_nodes = [{"name": f"N00{index + 1}0", "node_id": f"{0x123 + index:x}",
                        "node_instance": 456 + index} for index in range(5)]
        nodes["independent_nodes"] = [
            {"Name": node["name"], "Id": {"Id": node["node_id"]},
             "InstanceId": str(node["node_instance"])} for node in furpc_nodes]
        clear = {**common, "node_list": nodes, "gateway": gateway,
                 "furpc_ping": {"operation_count": 3, "gateway": copy.deepcopy(gateway)},
                 "furpc_management": {
                     "existing_name": True, "absent_name": False,
                     "native_nodes": furpc_nodes,
                     "stable_fields_match_http": True, "exact_name_and_status_filters": True,
                     "page_lengths": [2, 2, 1], "server_token_count": 2,
                     "native_error_code": -2147024809, "native_error_origin": "domain",
                     "same_generation_after_error": True, "mixed_concurrent_operations": 3,
                     "mixed_results_match": True, "generation": 1,
                     "native_observation_start_unix_ms": int(start * 1000) + 1,
                     "native_observation_end_unix_ms": int(start * 1000) + 10,
                 }}
        # Clear really has no archive field; the successful command binds it.
        del clear["archive_sha256"]
        health = {
            **common, "owner": "ci-" + self.current["run_id"] + "-" + self.current["attempt"], "cases": [{
                "case": name, "native_start_ms": int(start * 1000) + 11,
                "native_end_ms": int(start * 1000) + 12} for name in client_validation.HEALTH_CASES],
            "concurrent_operations": 3, "generation": 1, "unknown_node_code": -2147017705,
            "unknown_node_management_code": "FABRIC_E_HEALTH_ENTITY_NOT_FOUND",
            "same_generation_after_error": True, "native_error_origin": "domain",
            "completed_at_unix_ms": int(start * 1000) + 20,
            "healthy_reuse_after_error": {"aggregated_health_state": 1},
            "final_healthy_reuse": {"aggregated_health_state": 1},
        }
        healthy = {"node_name": "N0010", "aggregated_health_state": 1,
                   "health_events": [], "unhealthy_evaluations": []}
        for case in health["cases"]:
            case["native"] = copy.deepcopy(healthy)
            case["expected"] = {
                "label": case["case"], "start_ms": int(start * 1000) + 1,
                "end_ms": int(start * 1000) + 2,
                "health": {"Name": "N0010", "AggregatedHealthState": "Ok",
                           "HealthEvents": [], "UnhealthyEvaluations": []},
            }
        health["healthy_reuse_after_error"] = copy.deepcopy(healthy)
        health["final_healthy_reuse"] = copy.deepcopy(healthy)
        names = {**common, **dict.fromkeys((
            "initial_http_absent", "native_create_succeeded", "http_present_after_create",
            "reuse_after_duplicate", "native_delete_succeeded", "http_absent_after_delete",
            "reuse_after_missing", "writes_share_native_client", "owned_cleanup_confirmed"), True),
            "duplicate_create_code": -2147017792, "missing_delete_code": -2147017791,
            "furpc": {
                "generation": 1, "same_generation_after_error": True,
                "mixed_concurrent_operations": 3,
                "duplicate_error_origin": "domain", "missing_error_origin": "native_fault",
                "http_present_after_create": True, "http_present_after_delete": False,
                "final_http_present": False, "native_start_ms": int(start * 1000) + 1,
                "native_end_ms": int(start * 1000) + 10,
            }}
        lists = {**common, **dict.fromkeys((
            "initial_absence_confirmed", "application_native_continuation_followed",
            "service_native_continuation_followed", "filters_and_parameter_exclusion",
            "mixed_furpc_connection", "reuse_after_native_error", "owned_cleanup_confirmed"), True),
            "application_count": 2, "service_count": 4,
            **dict.fromkeys(("topology", "deployment_inspection", "independent_applications",
                             "independent_services", "native_applications", "native_services"), [{"model": 1}])}
        del lists["profile"]
        owner = health["owner"]
        stem = "native-lists-" + owner + "-" + "b" * 32
        applications = [f"fabric:/{stem}-a", f"fabric:/{stem}-b"]
        application, partition = applications[0], "11111111-1111-4111-8111-111111111111"
        service, type_name = application + "/Stateful", "ListType-" + stem
        before = [{"replica_id": identity, "node": node, "kind": "Stateful", "status": "Ready", "role": role}
                  for identity, node, role in ((10, "N0010", "Primary"),
                                               (11, "N0020", "ActiveSecondary"),
                                               (12, "N0030", "ActiveSecondary"))]
        after = copy.deepcopy(before)
        after[0]["role"], after[1]["role"] = "ActiveSecondary", "Primary"

        def http_replicas(native):
            return [{"ReplicaId": str(replica["replica_id"]), "NodeName": replica["node"],
                     "ServiceKind": replica["kind"], "ReplicaStatus": replica["status"],
                     "ReplicaRole": replica["role"]} for replica in native]

        lists.update(
            owned_applications=applications, owned_type=type_name,
            native_applications=[{"name": app, "type_name": type_name} for app in applications],
            independent_applications=[{"Name": app, "TypeName": type_name} for app in applications],
            native_services=[{"name": app + "/" + kind, "kind": kind}
                             for app in applications for kind in ("Stateful", "Stateless")],
            independent_services=[{"Name": app + "/" + kind, "ServiceKind": kind}
                                  for app in applications for kind in ("Stateful", "Stateless")],
            topology={"independent_partition_replicas": [{
                "service": service, "partition": {"ServiceKind": "Stateful",
                    "PartitionInformation": {"Id": partition}}, "replicas": http_replicas(before)}]},
            deployment_inspection={"observations": [{
                "application": application, "node": node, "replicas": [{
                    "ServiceKind": "Stateful", "ServiceName": service, "PartitionId": partition,
                }]} for node in ("N0010", "N0020", "N0030")]},
            movement={
                "owner": owner, "application": application, "service": service, "partition": partition,
                "old_primary": "N0010", "target": "N0020",
                "target_node_observation": {"Name": "N0020", "NodeStatus": "Up"},
                "request": {"operation": "MovePrimary", "constraints": "enforced",
                            "count": 1, "native_succeeded": True},
                "furpc": {"generation": 1, "request_generation": 1,
                          "same_generation_after_move": True, "mixed_concurrent_operations": 3},
                "overall_budget_ms": 120000, "poll_count": 1,
                "native_start_unix_ms": int(start * 1000) + 21,
                "native_end_unix_ms": int(start * 1000) + 22,
                "verified_observations": {
                    "before": {"native_replicas": before, "http_replicas": http_replicas(before)},
                    "after": {"native_replicas": after, "http_replicas": http_replicas(after)},
                },
            })
        for native, observed in zip(lists["native_applications"], lists["independent_applications"]):
            native.update(type_version="1.0", status="Ready", health_state="Ok",
                          parameters={"Evidence": "owned-list-value"},
                          definition_kind="ServiceFabricApplicationDescription")
            observed.update(TypeVersion="1.0", Status="Ready", HealthState="Ok",
                            Parameters=[{"Key": "Evidence", "Value": "owned-list-value"}])
        for native, observed in zip(lists["native_services"], lists["independent_services"]):
            native.update(type_name="ServiceType", manifest_version="1.0", status="Active",
                          health_state="Ok", has_persisted_state=False, is_service_group=False)
            observed.update(TypeName="ServiceType", ManifestVersion="1.0", ServiceStatus="Active",
                            HealthState="Ok", HasPersistedState=False, IsServiceGroup=False)
        lists["native_missing_application_code"] = -2147017763
        lists["furpc"] = {
            "generation": 1,
            "application_page_lengths": [1, 1], "service_page_lengths": [[1, 1], [1, 1]],
            "filters_and_parameter_exclusion": True, "typed_fields_match_http": True,
            "native_missing_application_code": -2147017763, "native_error_origin": "domain",
            "same_generation_after_error": True, "mixed_concurrent_operations": 3,
            "native_start_ms": int(start * 1000) + 1, "native_end_ms": int(start * 1000) + 10,
        }
        topology = lists["topology"]
        topology.update(
            partition_count=6, replica_instance_count=22, native_missing_partition_code=-2147017753,
            exact_partition_replica_application_selectors=True, ready_replica_status_filter=True,
            raw_native_epoch_not_compared_to_rest_projection=True,
            furpc={"generation": 1, "same_generation_after_error": True,
                   "native_error_origin": "domain", "mixed_concurrent_operations": 3,
                   "native_start_ms": int(start * 1000) + 11, "native_end_ms": int(start * 1000) + 20})
        topology["independent_partition_replicas"] = []
        for app in applications:
            for kind in ("Stateful", "Stateless"):
                for index in range(2 if kind == "Stateful" else 1):
                    count = len(topology["independent_partition_replicas"])
                    identity = partition if count == 0 else f"{count:08x}-1111-4111-8111-111111111111"
                    information = {"Id": identity, "ServicePartitionKind": "Int64Range" if kind == "Stateful"
                                   else "Singleton", "LowKey": str(-(2**63)), "HighKey": str(2**63 - 1)}
                    observed = {
                        "ServiceKind": kind, "PartitionStatus": "Ready", "HealthState": "Ok",
                        "PartitionInformation": information, "InstanceCount": 5,
                        "TargetReplicaSetSize": 3, "MinReplicaSetSize": 2, "LastQuorumLossDurationInSeconds": "0"}
                    native = {
                        "kind": kind, "status": "Ready", "health_state": "Ok",
                        "information": {"id": identity, "kind": information["ServicePartitionKind"], "name": "",
                                        "low_key": -(2**63), "high_key": 2**63 - 1},
                        "instance_count": 5, "target_replica_set_size": 3, "min_replica_set_size": 2,
                        "last_quorum_loss_duration_in_seconds": 0}
                    native_replicas, independent_replicas = [], []
                    for number in range(3 if kind == "Stateful" else 5):
                        replica = {
                            "id": 10 + number, "node_name": f"N00{number + 1}0",
                            "kind": kind, "status": "Ready", "health_state": "Ok",
                            "role": ("Primary" if number == 0 else "ActiveSecondary") if kind == "Stateful" else "Unknown",
                            "address": f"opaque/{identity}/{number}", "last_in_build_duration_in_seconds": 0}
                        independent_replicas.append({
                            "ReplicaId" if kind == "Stateful" else "InstanceId": str(replica["id"]),
                            "NodeName": replica["node_name"], "ServiceKind": kind, "ReplicaStatus": "Ready",
                            "ReplicaRole": replica["role"], "HealthState": "Ok", "Address": replica["address"],
                            "LastInBuildDurationInSeconds": "0"})
                        native_replicas.append(replica)
                    topology["independent_partition_replicas"].append({
                        "service": app + "/" + kind, "partition": observed, "native_partition": native,
                        "replicas": independent_replicas, "native_replicas": native_replicas})
        topology.update(
            deployment_native_continuation_followed=True, deployed_health_requested_and_omitted=True,
            native_missing_deployment_node_code=-2147017795, deployed_application_native_error_origin="domain")
        topology["independent_deployments"] = []
        deployment = lists["deployment_inspection"] = {
            **dict.fromkeys(("service_manifest_selectors", "code_package_and_partition_selectors",
                            "stateful_and_stateless", "mixed_shared_native_connection",
                            "reuse_after_native_errors", "statistics_rest_activation_exit_labels_swapped"), True),
            "service_package_count": 10, "code_package_count": 10, "replica_count": 22,
            "native_missing_node_codes": [-2147017795] * 3, "native_error_origins": ["domain"] * 3,
            "furpc": {"generation": 1, "same_generation_after_error": True, "mixed_concurrent_operations": 3,
                      "native_start_ms": int(start * 1000) + 21, "native_end_ms": int(start * 1000) + 22},
            "observations": [],
        }
        empty_time = "0001-01-01T00:00:00.000Z"
        for node in (f"N00{i}0" for i in range(1, 6)):
            topology["independent_deployments"].append({
                "node": node,
                "native_applications": [{"name": app, "type_name": type_name, "status": 3, "health_state": 1,
                    "work_directory": "/work", "log_directory": "/log", "temp_directory": "/temp"} for app in applications],
                "applications": [{"Name": app, "TypeName": type_name, "Status": "Active", "HealthState": "Ok",
                    "WorkDirectory": "/work", "LogDirectory": "/log", "TempDirectory": "/temp"} for app in applications]})
            for app in applications:
                stats = dict.fromkeys(("last_exit_code", "last_activation_time", "last_exit_time",
                    "last_successful_activation_time", "last_successful_exit_time", "activation_failure_count",
                    "continuous_activation_failure_count", "exit_failure_count", "continuous_exit_failure_count",
                    "activation_count", "exit_count"), 0)
                remote_stats = dict.fromkeys(("LastExitCode", "ActivationFailureCount", "ContinuousActivationFailureCount",
                    "ExitFailureCount", "ContinuousExitFailureCount", "ActivationCount", "ExitCount"), 0)
                remote_stats.update(dict.fromkeys(("LastActivationTime", "LastExitTime",
                    "LastSuccessfulActivationTime", "LastSuccessfulExitTime"), empty_time))
                stats["last_activation_time"] = 116_444_736_000_000_000
                remote_stats["LastExitTime"] = "1970-01-01T00:00:00.000Z"
                entry = {"entry_point_location": "/sleep", "run_as_user_name": "", "process_id": 123,
                         "instance_id": 1, "next_activation_time": 0, "status": 3, "statistics": stats}
                remote_entry = {"EntryPointLocation": "/sleep", "RunAsUserName": "", "ProcessId": "123",
                                "InstanceId": "1", "NextActivationTime": empty_time, "Status": "Started",
                                "CodePackageEntryPointStatistics": remote_stats}
                native_replicas, independent = [], []
                for captured in topology["independent_partition_replicas"]:
                    if not captured["service"].startswith(app + "/"):
                        continue
                    for replica in captured["native_replicas"]:
                        if replica["node_name"] != node:
                            continue
                        stateful = replica["kind"] == "Stateful"
                        native_replicas.append({
                            "kind": 2 if stateful else 1, "service_name": captured["service"],
                            "service_type_name": "ServiceType", "service_manifest_version": "1",
                            "code_package_name": "Code", "partition_id": captured["native_partition"]["information"]["id"],
                            "replica_id": replica["id"] if stateful else 0, "instance_id": 0 if stateful else replica["id"],
                            "replica_role": {"Primary": 2, "ActiveSecondary": 4, "Unknown": 1}[replica["role"]],
                            "replica_status": 3, "address": replica["address"], "service_manifest_name": "Manifest",
                            "service_package_activation_id": "", "host_process_id": 123,
                            "reconfiguration_information": {"previous_configuration_role": 1, "reconfiguration_phase": 1,
                                "reconfiguration_type": 4, "reconfiguration_start_time_utc": 0}})
                        independent.append({
                            "ServiceKind": replica["kind"], "ServiceName": captured["service"], "ServiceTypeName": "ServiceType",
                            "ServiceManifestVersion": "1", "CodePackageName": "Code",
                            "PartitionId": captured["native_partition"]["information"]["id"],
                            "ReplicaId" if stateful else "InstanceId": str(replica["id"]),
                            "ReplicaRole": replica["role"] if stateful else "None", "ReplicaStatus": "Ready",
                            "Address": replica["address"], "ServiceManifestName": "Manifest", "ServicePackageActivationId": "",
                            "HostProcessId": "123", "ReconfigurationInformation": {"PreviousConfigurationRole": "None",
                                "ReconfigurationPhase": "None", "ReconfigurationType": "None", "ReconfigurationStartTimeUtc": empty_time}})
                deployment["observations"].append({
                    "node": node, "application": app,
                    "native_service_packages": [{"service_manifest_name": "Manifest", "service_manifest_version": "1",
                                                "service_package_activation_id": "", "status": 3}],
                    "service_packages": [{"Name": "Manifest", "Version": "1", "ServicePackageActivationId": "", "Status": "Active"}],
                    "native_code_packages": [{"name": "Code", "version": "1", "service_manifest_name": "Manifest",
                        "service_package_activation_id": "", "status": 3, "has_setup_entry_point": False,
                        "host_type": 1, "host_isolation_mode": 0, "run_frequency_interval": 0,
                        "setup_entry_point": copy.deepcopy(entry), "main_entry_point": copy.deepcopy(entry)}],
                    "code_packages": [{"Name": "Code", "Version": "1", "ServiceManifestName": "Manifest",
                        "ServicePackageActivationId": "", "Status": "Active", "HasSetupEntryPoint": False,
                        "HostType": "ExeHost", "HostIsolationMode": "None", "RunFrequencyInterval": 0,
                        "SetupEntryPoint": copy.deepcopy(remote_entry), "MainEntryPoint": copy.deepcopy(remote_entry)}],
                    "native_replicas": native_replicas, "replicas": independent})
        notification = {
            **common, "allocation": allocation, "passed": list(client_validation.NOTIFICATION_CASES),
            "owned_cleanup_confirmed": True, "resolved": [{"model": 1}], "named": {"model": 1},
            "ack_retry": {"successful_acks_dropped": 1, "native_page_retries": 1,
                          "subsequent_target_acks_forwarded": 1, "unique_delivered_versions": 1,
                          "duplicate_versions": 0,
                          "dropped_attempt": {"request_id": {"guid": [1] * 16, "index": 1},
                                              "page_id": [[2] * 16, 1, 0]},
                          "retry_attempt": {"request_id": {"guid": [1] * 16, "index": 2},
                                            "page_id": [[2] * 16, 1, 0]},
                          "forwarded_success_ack": {"request_id": {"guid": [1] * 16, "index": 2},
                                                    "page_id": [[2] * 16, 1, 0]}},
            "endpoint_change": {"from": 2, "to": 1}, "role_change": {"model": 1},
        }
        notification.update(
            owner=owner, owned_applications=applications, owned_type="ListType-" + stem,
            furpc_resolution={
                "generation": 1, "same_generation_after_error": True,
                "mixed_concurrent_operations": 3, "missing_service": applications[0] + "/DoesNotExist",
                "native_missing_service_code": -2147017779, "native_error_origin": "domain",
                "missing_http_absent": True, "native_start_ms": int(start * 1000) + 1,
                "native_end_ms": int(start * 1000) + 10,
            },
        )

        def resolution_case(name, kind, key, index):
            stateful = kind == "Int64"
            partition_kind = "Int64Range" if stateful else kind
            identity = f"{index:08x}-1111-4111-8111-111111111111"
            low, high = ((-10, -1) if key == -10 else (0, 9)) if stateful else (0, 0)
            info = {"Id": identity, "ServicePartitionKind": partition_kind}
            if stateful:
                info.update(LowKey=str(low), HighKey=str(high))
            elif kind == "Named":
                info["Name"] = key
            count = 3 if stateful else (5 if kind == "Singleton" else 1)
            replicas = [{"ServiceKind": "Stateful" if stateful else "Stateless",
                         "ReplicaStatus": "Ready", "Address": f"opaque-{node}",
                         "ReplicaRole": "Primary" if node == 0 else "ActiveSecondary"}
                        for node in range(count)]
            native = {
                "name": name, "kind": "Stateful" if stateful else "Stateless",
                "partition": {"id": identity, "kind": partition_kind, "name": key if kind == "Named" else "",
                              "low_key": low, "high_key": high},
                "endpoints": [{"address": replica["Address"], "role": (
                    "StatefulPrimary" if node == 0 else "StatefulSecondary") if stateful else "Stateless"}
                    for node, replica in enumerate(replicas)],
            }
            return {"key": {"kind": kind, **({"value": key} if key is not None else {})},
                    "native": native, "refreshed": copy.deepcopy(native),
                    "expected_partition": {"ServiceKind": native["kind"], "PartitionInformation": info},
                    "expected_replicas": replicas, "refresh_order": "Equal",
                    "native_start_ms": int(start * 1000) + 2, "native_end_ms": int(start * 1000) + 3}

        notification["resolved"] = [
            resolution_case(app + "/" + suffix, kind, key, index)
            for index, (app, suffix, kind, key) in enumerate(
                ((app, suffix, kind, key) for app in applications
                 for suffix, kind, keys in (("Stateless", "Singleton", [None]), ("Stateful", "Int64", [-10, 9]))
                 for key in keys), 1)]
        notification["named"] = {
            "name": applications[0] + "/Named",
            "partitions": [resolution_case(applications[0] + "/Named", "Named", key, index)
                           for index, key in enumerate(("blue", "green"), 7)],
        }
        initial = notification["resolved"][0]["native"]
        update = {
            "name": initial["name"], "partition_id": initial["partition"]["id"],
            "kind": initial["kind"], "endpoints": initial["endpoints"],
        }
        notification["furpc_notifications"] = {
            "session_generations": [2, 3, 4], "explicit_filters_unregistered": 4,
            "sessions_closed": 3, "initial_updates": [copy.deepcopy(update), copy.deepcopy(update)],
            "empty_invalidations": [{**copy.deepcopy(update), "endpoints": []} for _ in range(2)],
            "native_start_ms": int(start * 1000) + 1, "native_end_ms": int(start * 1000) + 10,
        }
        return dict(zip(client_validation.NATIVE_FILES, (clear, health, names, lists, notification)))

    def real_policy_report(self):
        case = fixtures.LegacyDeploymentTests(
            "test_real_full_dispatch_and_configuration_upgrade_preserve_original_identity_and_clean_both_versions")
        case.setUp()
        try:
            outer, _, dispatched = case.run_legacy()
            self.assertEqual(dispatched, ["stateful_singleton", "stateful_three", "controls_and_authority",
                                          "restart", "wait_stateful"])
        finally:
            case.doCleanups()
        return {
            **outer, "version": 1, "kind": "legacy", "profile": "legacy", "status": "PASS", "context": self.current,
            "producer_sha256": proof.identity(self.producer)["sha256"], "provenance": self.provenance(),
            "allocation": proof.binding("owned", "a" * 32, "original-cid"),
        }

    def worker(self, route):
        validated = self.validated(route)
        directory = validated.parent
        if route == "client-runtime":
            name, owner, container = "owned", "a" * 32, "original-cid"
            start = proof.read(validated)["validated_at"]
            self.emit(directory / "rust-report.json", self.data_report("rust", name, owner, container, start))
            preserved = self.real_policy_report()
            self.emit(directory / "legacy-report.json", preserved)
            with patch.object(runtime, "Allocation") as allocation, \
                 patch.object(txn, "execute", return_value=txn_fixtures.workload_result(self.txn_build, start)):
                allocation.return_value.container_id = container
                self.assertEqual(self.cli("txn", "--name", name, "--owner", owner, "--prebuilt", self.txn_dir,
                                          "--producer", self.producer, "--report", directory / "txn-report.json"),
                                 0, self.last_stdout)
            for file, value in self.native_reports(name, start).items():
                self.emit(directory / "client" / file, value)
        else:
            name, owner, container = "native-owned", "b" * 32, "native-original-cid"
            start = proof.read(validated)["validated_at"]
            self.emit(directory / "native-data-report.json", self.data_report("native-data", name, owner, container, start))
        return directory

    def checking(self, route, directory):
        args = Namespace(producer=self.producer, report_dir=directory, fixture_owner="ci-100-1")
        allocation = (proof.binding("owned", "a" * 32, "original-cid") if route == "client-runtime"
                      else proof.binding("native-owned", "b" * 32, "native-original-cid"))
        start = proof.read(directory / "validated-input.json")["validated_at"]
        with contextlib.redirect_stdout(io.StringIO()) as output:
            try:
                ci.check_suites(suites.MANIFEST.selected(route), args, allocation, start, time.time() + 2)
            except (proof.ProofError, KeyError, TypeError, FileNotFoundError) as error:
                self.last_stdout = str(error)
                return 1
        self.last_stdout = output.getvalue()
        return 0

class InputTests(ProofFiles):
    def test_saved_report_head_is_bound_to_producer_not_replay_environment(self):
        report = self.provenance()
        with patch.dict(os.environ, {}, clear=True):
            provenance.source_provenance(report, self.built)
        with patch.dict(os.environ, {"FUBE_CI_HEAD": "d" * 40}):
            with self.assertRaises(proof.ProofError):
                provenance.source_provenance({**report, "ci_head": "d" * 40}, self.built)

    def test_checkout_is_the_default_head_without_a_separate_review_revision(self):
        with patch.dict(os.environ, {"GITHUB_SHA": self.current["checkout"]}, clear=True):
            report = data.provenance(data.load_bundle(self.data_dir))
        self.assertEqual(report["ci_head"], self.current["checkout"])
        self.assertIsNone(report["ci_merge"])

    def test_changed_manifest_rejected_before_allocation(self):
        changed = self.root / "suites.toml"
        changed.write_bytes(suites.PATH.read_bytes() + b"\n# changed after producer\n")
        with patch.object(suites, "PATH", changed), \
                patch.object(runtime, "create_owned") as create:
            self.assertEqual(self.cli(
                "validate", "--receipt", self.producer, "--bundle-tar", self.tar,
                "--bundle-dir", self.directory, "--archive", self.archive,
                "--route", "client-runtime", "--out", self.root / "changed-input.json"), 1)
        create.assert_not_called()

    def test_produce_validate_both_routes_external_identity_no_allocation(self):
        with patch.object(runtime, "create_owned", side_effect=AssertionError("no allocation")):
            for route in ci.ROUTES:
                path = self.validated(route)
                value = proof.read(path)
                self.assertEqual(value["inputs"], self.built["inputs"])
                self.assertEqual(value["context"], self.current)
        self.assertEqual(set(self.built["inputs"]), {
            "bundle_tar", "manifest", "nested_manifest", "app", "observer",
            "txn_manifest", "txn_app", "txn_observer", "txn_launcher", "txn_harness",
            "native_oracle", "native_archive", "qualification_script", "runtime_script", "suite_manifest",
            "deployment_script", "staging_script", "bundle_script", "commands_script", "observer_script", "polling_script",
            "process_script", "standalone_bundle", "v1_client_script", "v1_copy_script",
            "v1_data_loss_script", "v1_wire_script", "v1_workload_script"})
        self.assertEqual(data.load_bundle(self.data_dir).source_revision, self.current["source"])
        self.assertNotEqual(self.built["inputs"]["observer"], self.built["inputs"]["txn_observer"])

    def test_tamper_tar_archive_and_source_rejected_before_allocation(self):
        for target in ("tar", "archive", "manifest", "txn", "source", "tree", "head", "merge", "attempt", "run_id"):
            with self.subTest(target=target), patch.object(runtime, "Allocation") as allocation, \
                    patch.object(runtime, "create_owned") as create:
                originals = {}
                if target in ("tar", "archive", "manifest", "txn"):
                    path = {"tar": self.tar, "archive": self.archive,
                            "manifest": self.data_dir / "build-info.json", "txn": self.txn_dir / txn.APP}[target]
                    originals[path] = path.read_bytes()
                    path.write_bytes(originals[path] + b"tamper")
                else:
                    old = self.current[target]
                    self.current[target] = "2" if target in ("attempt", "run_id") else "d" * 40
                try:
                    out = self.root / ("invalid-" + target + ".json")
                    self.assertEqual(self.cli("validate", "--receipt", self.producer, "--bundle-tar", self.tar,
                                              "--bundle-dir", self.directory, "--archive", self.archive,
                                              "--route", "client-runtime", "--out", out), 1)
                    self.assertEqual(proof.read(out)["status"], "FAIL")
                    allocation.assert_not_called()
                    create.assert_not_called()
                finally:
                    for path, content in originals.items():
                        path.write_bytes(content)
                    if not originals:
                        self.current[target] = old

    def test_artifact_consumers_reject_changed_bytes_and_attempt_without_running_compilers(self):
        for key, path in (("native_archive", self.archive), ("standalone_bundle", self.standalone)):
            original = path.read_bytes()
            for change in ("none", "bytes", "attempt"):
                with self.subTest(input=key, change=change), \
                        patch.object(runtime, "run", side_effect=AssertionError("compiler invocation")):
                    if change == "bytes":
                        path.write_bytes(original + b"changed")
                    if change == "attempt":
                        self.current["attempt"] = "2"
                    output = self.root / f"verify-{key}-{change}.json"
                    self.assertEqual(self.cli(
                        "verify-artifact", "--producer", self.producer, "--input", key,
                        "--file", path, "--out", output), 0 if change == "none" else 1)
                    self.assertEqual(proof.read(output)["status"], "PASS" if change == "none" else "FAIL")
                    path.write_bytes(original)
                    self.current["attempt"] = "1"

    def test_failed_job_rerun_reuses_only_the_explicit_same_run_producer(self):
        self.current["attempt"] = "2"
        with patch.dict(os.environ, {"FUBE_CI_PRODUCER_ATTEMPT": "1"}):
            with patch.object(runtime, "run", side_effect=AssertionError("compiler invocation")):
                for key, path in (("native_archive", self.archive), ("standalone_bundle", self.standalone)):
                    output = self.root / f"rerun-{key}.json"
                    self.assertEqual(self.cli("verify-artifact", "--producer", self.producer,
                                              "--input", key, "--file", path, "--out", output), 0)
                    self.assertEqual(proof.read(output)["context"]["attempt"], "2")
            for route in ci.ROUTES:
                self.assertEqual(proof.read(self.validated(route))["context"]["attempt"], "2")
            original = self.archive.read_bytes()
            self.archive.write_bytes(original + b"changed")
            self.assertEqual(self.cli("verify-artifact", "--producer", self.producer,
                                      "--input", "native_archive", "--file", self.archive,
                                      "--out", self.root / "rerun-tampered.json"), 1)
            self.archive.write_bytes(original)
            for field in ("source", "tree", "head", "merge", "run_id"):
                with self.subTest(field=field):
                    old = self.current[field]
                    self.current[field] = "200" if field == "run_id" else "d" * 40
                    self.assertEqual(self.cli("verify-artifact", "--producer", self.producer,
                                              "--input", "native_archive", "--file", self.archive,
                                              "--out", self.root / f"rerun-wrong-{field}.json"), 1)
                    self.current[field] = old
        for attempt in ("", "0", "3", "01"):
            with self.subTest(attempt=attempt), patch.dict(os.environ, {"FUBE_CI_PRODUCER_ATTEMPT": attempt}):
                self.assertEqual(self.cli("verify-artifact", "--producer", self.producer,
                                          "--input", "native_archive", "--file", self.archive,
                                          "--out", self.root / f"rerun-attempt-{attempt}.json"), 1)

    def test_producer_rejects_mismatched_tar_content_links_and_extra_inventory(self):
        cases = ("extra", "link", "different")
        for case in cases:
            path = self.root / (case + ".tar")
            with tarfile.open(path, "w") as archive:
                archive.add(self.directory, arcname=".")
                member = tarfile.TarInfo("unexpected" if case == "extra" else "data/bin/rust-runtime-app")
                if case == "link":
                    member.type = tarfile.SYMTYPE
                    member.linkname = "build-info.json"
                else:
                    member.size = 1
                archive.addfile(member, None if case == "link" else io.BytesIO(b"x"))
            self.assertEqual(self.cli("produce", "--bundle-tar", path, "--bundle-dir", self.directory,
                                      "--archive", self.archive, "--out", self.root / (case + ".json")), 1)

    def test_output_collision_and_bundle_receipt_rejected(self):
        self.assertEqual(self.cli("produce", "--bundle-tar", self.tar, "--bundle-dir", self.directory,
                                  "--archive", self.archive, "--out", self.producer), 1)
        out = self.directory / "receipt.json"
        self.assertEqual(self.cli("produce", "--bundle-tar", self.tar, "--bundle-dir", self.directory,
                                  "--archive", self.archive, "--out", out), 1)
        self.assertFalse(out.exists())

    def test_actual_git_context_clean_checkout_pr_and_attempt_validation(self):
        self.context.stop()
        def git(*args):
            return {("status", "--porcelain", "--untracked-files=normal"): "",
                    ("rev-parse", "HEAD"): "a" * 40,
                    ("rev-parse", "HEAD^{tree}"): "b" * 40}[args]
        with patch.object(provenance, "git", side_effect=git):
            self.assertEqual(provenance.context(), self.current)
            for variable, value in (("GITHUB_SHA", "d" * 40), ("FUBE_CI_MERGE", "d" * 40),
                                    ("GITHUB_RUN_ATTEMPT", "0"), ("GITHUB_RUN_ID", "true")):
                with patch.dict(os.environ, {variable: value}), self.assertRaises(proof.ProofError):
                    provenance.context()
        with patch.object(provenance, "git", return_value="dirty"), self.assertRaises(proof.ProofError):
            provenance.context()
        self.context.start()


class FixtureTests(ProofFiles):
    def setUp(self):
        super().setUp()
        self.args = Namespace(
            name="fixture-owned", partition="native-data", owner=None,
            prebuilt=self.directory, bundle_tar=self.tar, producer=self.producer, archive=None,
            report_dir=self.root / "fixture-proof", config_dir=None, fixture_owner=None,
            github_output=self.root / "github-output",
        )
        self.events = []

        def create(name, *, on_allocated):
            self.events.append("allocate")
            on_allocated("a" * 32)
            self.events.append("healthy")
            return "a" * 32

        def ready(name, owner):
            self.events.append("ready")
            return Namespace(container_id="fixture-container")

        def diagnostics(args, owner):
            self.events.append("diagnostics")
            with proof.reserve(args.report_dir / "diagnostics.json") as output:
                proof.write(output, {"name": args.name, "project": "sf-onebox-" + args.name, "errors": []})

        def destroy(name, owner):
            self.events.append("destroy")
            return {
                "name": name, "phase": "destroyed", "data_deleted": True, "absence_verified": True,
                "independent_absence": {"container": ["fixture-container"],
                                       "volume": ["sf-onebox-" + name + "_data"], "network": ["fixture-network"]},
            }

        for attribute, target, name, effect in (
                ("create", runtime, "create_owned", create),
                ("ready", runtime, "Allocation", ready),
                ("diagnostics", fixture, "diagnostics", diagnostics),
                ("destroy", runtime, "destroy_owned", destroy)):
            mocker = patch.object(target, name, side_effect=effect)
            setattr(self, attribute, mocker.start())
            self.addCleanup(mocker.stop)
        checks = patch.object(ci, "check_suites")
        self.checks = checks.start()
        self.addCleanup(checks.stop)

    def exercise(self, execute=None):
        def passed(selected, args, manifest_hash):
            self.events.append("suites")
            self.assertEqual(args.owner, "a" * 32)
            return 0
        with contextlib.redirect_stdout(io.StringIO()) as output, contextlib.redirect_stderr(output):
            status = fixture.run(suites.MANIFEST.selected(self.args.partition), self.args, execute or passed)
        self.console = output.getvalue()
        report = self.args.report_dir / "fixture.json"
        return status, proof.read(report) if report.exists() else None

    def test_owned_partition_creates_waits_and_cleans_once(self):
        status, result = self.exercise()
        self.assertEqual(status, 0)
        self.assertEqual(self.events, ["allocate", "healthy", "ready", "suites", "destroy"])
        self.assertIsNone(result)
        self.assertFalse(self.args.report_dir.exists())
        self.diagnostics.assert_not_called()
        self.checks.assert_called_once()
        self.assertEqual(self.checks.call_args.args[2],
                         proof.binding("fixture-owned", "a" * 32, "fixture-container"))
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)
        self.assertIn("owner=" + "a" * 32, self.args.github_output.read_text())
        self.assertIn("cleaned=true", self.args.github_output.read_text())

    def test_local_behavioral_check_failure_keeps_diagnostics_and_fails_before_cleanup(self):
        self.checks.side_effect = proof.ProofError("provider contents differ")
        status, result = self.exercise()
        self.assertEqual(status, 1)
        self.assertEqual(result["outcomes"]["suites"], "failure")
        self.assertIn("provider contents differ", self.console)
        self.assertEqual(self.events, ["allocate", "healthy", "ready", "suites", "diagnostics", "destroy"])
        self.assertTrue((self.args.report_dir / "diagnostics.json").is_file())
        self.assertNotIn('"' + "a" * 32 + '"', (self.args.report_dir / "fixture.json").read_text())

    def test_invalid_inputs_never_allocate_or_attach(self):
        self.tar.write_bytes(b"tampered")
        status, result = self.exercise()
        self.assertEqual(status, 1)
        self.assertEqual(result["outcomes"]["validate"], "failure")
        for operation in (self.create, self.ready, self.diagnostics, self.destroy):
            operation.assert_not_called()
        self.assertFalse(self.args.github_output.exists())

    def test_partial_startup_publishes_original_owner_before_cleanup(self):
        def partial(name, *, on_allocated):
            on_allocated("a" * 32)
            self.assertIn("owner=" + "a" * 32, self.args.github_output.read_text())
            raise TimeoutError("private native startup error")
        self.create.side_effect = partial
        execute = unittest.mock.Mock()
        status, result = self.exercise(execute)
        self.assertEqual(status, 1)
        execute.assert_not_called()
        self.ready.assert_not_called()
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)
        self.assertEqual(result["outcomes"]["destroy"], "success")
        self.assertIn("cleaned=true", self.args.github_output.read_text())
        self.assertNotIn("private native", self.console)

    def test_caller_owned_allocation_is_retained_after_suite_failure(self):
        self.args.owner = "a" * 32
        ready = self.ready.side_effect
        for case in ("success", "suite-failure", "readiness-failure"):
            self.args.report_dir = self.root / case
            self.ready.side_effect = RuntimeError("owner mismatch") if case == "readiness-failure" else ready
            status, result = self.exercise(unittest.mock.Mock(return_value=1 if case == "suite-failure" else 0))
            self.assertEqual(status, 0 if case == "success" else 1)
            self.create.assert_not_called()
            self.destroy.assert_not_called()
            if case == "success":
                self.assertIsNone(result)
                self.assertFalse(self.args.report_dir.exists())
            else:
                self.assertEqual(result["ownership"], "reused")
                self.assertEqual(result["outcomes"]["create"], "reused")
                self.assertEqual(result["outcomes"]["destroy"], "retained")
            self.assertFalse(self.args.github_output.exists())

    def test_cleanup_failure_keeps_emergency_capability_and_failure(self):
        self.destroy.side_effect = RuntimeError("replacement owner; private detail")
        status, result = self.exercise()
        self.assertEqual(status, 1)
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)
        self.assertEqual(result["outcomes"]["destroy"], "failure")
        self.assertIn("owner=" + "a" * 32, self.args.github_output.read_text())
        self.assertNotIn("cleaned=", self.args.github_output.read_text())
        self.assertNotIn("private detail", (self.args.report_dir / "cleanup.json").read_text())
        self.diagnostics.assert_called_once()

    def test_cleanup_rejects_replaced_or_missing_original_resources(self):
        destroy = self.destroy.side_effect
        for field in ("container", "volume", "network"):
            with self.subTest(field=field):
                self.args.owner = None
                self.args.report_dir = self.root / ("bad-cleanup-" + field)
                def changed(name, owner):
                    result = destroy(name, owner)
                    result["independent_absence"][field] = ["replacement"] if field == "container" else []
                    return result
                self.destroy.side_effect = changed
                status, result = self.exercise()
                self.assertEqual(status, 1)
                self.assertEqual(result["outcomes"]["destroy"], "failure")
                self.assertNotIn("cleaned=", self.args.github_output.read_text())

    def test_diagnostics_failure_cannot_skip_cleanup(self):
        self.diagnostics.side_effect = OSError("collector unavailable")
        status, result = self.exercise(unittest.mock.Mock(return_value=1))
        self.assertEqual(status, 1)
        self.assertEqual(result["outcomes"]["diagnostics"], "failure")
        self.assertEqual(result["outcomes"]["destroy"], "success")
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)

    def test_suite_interruption_still_cleans_original_allocation(self):
        status, result = self.exercise(unittest.mock.Mock(side_effect=KeyboardInterrupt))
        self.assertEqual(status, 1)
        self.assertEqual(result["outcomes"]["suites"], "failure")
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)

    def test_mutated_suite_arguments_cannot_retarget_cleanup(self):
        def changed(selected, args, manifest_hash):
            args.name, args.owner = "replacement", "b" * 32
            return 0
        status, result = self.exercise(changed)
        self.assertEqual(status, 0)
        self.assertIsNone(result)
        self.destroy.assert_called_once_with("fixture-owned", "a" * 32)
        self.assertEqual(self.checks.call_args.args[2]["name"], "fixture-owned")


class CleanupLegacyTests(ProofFiles):
    def test_cleanup_missing_or_tampered_producer_always_uses_original_owner(self):
        for problem in ("missing", "tampered", "context"):
            path = self.producer if problem != "missing" else self.root / "missing.json"
            original = self.producer.read_bytes()
            if problem == "tampered":
                self.producer.write_text('{"version":true}')
            if problem == "context":
                self.current["attempt"] = "2"
            with patch.object(runtime, "destroy_owned", return_value={
                "name": "partial", "phase": "destroyed", "data_deleted": True, "absence_verified": True,
                "independent_absence": {"container": [], "volume": [], "network": []},
            }) as destroy, patch.object(runtime, "Allocation") as allocation:
                out = self.root / ("cleanup-" + problem + ".json")
                self.assertEqual(self.cli("cleanup", "--name", "partial", "--owner", "a" * 32,
                                          "--route", "native-data", "--producer", path, "--report", out), 1)
                destroy.assert_called_once_with("partial", "a" * 32)
                allocation.assert_not_called()
                report = proof.read(out)
                self.assertEqual(report["status"], "FAIL")
                self.assertTrue(report["destroy"]["absence_verified"])
                self.assertNotIn("a" * 32, self.last_stdout)
            self.producer.write_bytes(original)
            self.current["attempt"] = "1"

    def test_cleanup_owner_drift_not_adopted_and_output_collision_cannot_block_destroy(self):
        out = self.emit(self.root / "existing.json", {"immutable": True})
        with patch.object(runtime, "destroy_owned", side_effect=RuntimeError("owner changed")) as destroy:
            self.assertEqual(self.cli("cleanup", "--name", "original", "--owner", "a" * 32,
                                      "--route", "client-runtime", "--producer", self.producer, "--report", out), 1)
            destroy.assert_called_once_with("original", "a" * 32)
            self.assertEqual(proof.read(out), {"immutable": True})
        missing = self.root / "failed-destroy.json"
        with patch.object(runtime, "destroy_owned", side_effect=RuntimeError("owner changed; secret")):
            self.assertEqual(self.cli("cleanup", "--name", "original", "--owner", "a" * 32,
                                      "--route", "client-runtime", "--producer", self.producer,
                                      "--report", missing), 1)
        self.assertIsNone(proof.read(missing)["destroy"])
        self.assertNotIn("secret", missing.read_text())

    def test_legacy_actual_hardened_wrapper_real_policy_and_bare_pass_rejection(self):
        preserved = self.real_policy_report()
        self.assertEqual(runtime_validation.validate_legacy(preserved, self.built)["assertions"], ["legacy/legacy_full"])
        with patch.object(runtime, "Allocation") as allocation, \
                patch.object(data, "legacy_full") as dispatch, \
                patch.object(runtime, "create_owned") as create:
            allocation.return_value.container_id = "original-cid"
            def execute(owned, bundle, result):
                result.update(copy.deepcopy(preserved))
            dispatch.side_effect = execute
            report = self.root / "legacy.json"
            self.assertEqual(self.cli("legacy", "--name", "owned", "--owner", "a" * 32,
                                      "--prebuilt", self.data_dir, "--producer", self.producer,
                                      "--report", report), 0)
            self.assertTrue(proof.same(proof.read(report)["scenarios"], preserved["scenarios"]))
            dispatch.assert_called_once()
            create.assert_not_called()
        bare = copy.deepcopy(preserved)
        bare["scenarios"]["legacy_full"]["qualification"] = {
            "status": runtime_validation.LEGACY_STATUS, "errors": [], "cleanup": {"safe_owner_cleanup": True}}
        with self.assertRaises((proof.ProofError, KeyError)):
            runtime_validation.validate_legacy(bare, self.built)
        for field in ("safe_owner_cleanup", "independent_absence", "image_store_uploads"):
            broken = copy.deepcopy(preserved)
            del broken["scenarios"]["legacy_full"]["qualification"]["cleanup"][field]
            with self.subTest(field=field), self.assertRaises((proof.ProofError, KeyError)):
                runtime_validation.validate_legacy(broken, self.built)

    def test_legacy_validation_failure_never_attaches_or_compiles(self):
        self.archive.write_bytes(b"unrelated archive")
        self.current["source"] = "f" * 40
        with patch.object(runtime, "Allocation") as allocation, patch.object(data, "legacy_full") as dispatch:
            self.assertEqual(self.cli("legacy", "--name", "owned", "--owner", "a" * 32,
                                      "--prebuilt", self.data_dir, "--producer", self.producer,
                                      "--report", self.root / "legacy-failed.json"), 1)
            allocation.assert_not_called()
            dispatch.assert_not_called()

    def test_legacy_real_wrapper_rejects_fake_policy_completion_and_keeps_failed_nested_report(self):
        with patch.object(runtime, "Allocation") as allocation, \
                patch.object(runtime, "qualify", return_value={
                    "status": runtime_validation.LEGACY_STATUS, "errors": [], "cleanup": {"safe_owner_cleanup": True}}) as qualify:
            allocation.return_value.name = "owned"
            allocation.return_value.owner = "a" * 32
            allocation.return_value.container_id = "original-cid"
            path = self.root / "fake-legacy.json"
            self.assertEqual(self.cli("legacy", "--name", "owned", "--owner", "a" * 32,
                                      "--prebuilt", self.data_dir, "--producer", self.producer, "--report", path), 1)
            report = proof.read(path)
            self.assertEqual(report["status"], "FAIL")
            self.assertEqual(report["scenarios"]["legacy_full"]["status"], "FAIL")
            self.assertEqual(report["scenarios"]["legacy_full"]["qualification"]["status"], runtime_validation.LEGACY_STATUS)
            self.assertIsInstance(qualify.call_args.kwargs["deployment_policy"], data.NativeDataDeploymentPolicy)
            self.assertEqual(qualify.call_args.kwargs["stateful"], "three")
            self.assertTrue(qualify.call_args.kwargs["full"])


class WorkerTests(ProofFiles):
    def test_transaction_receipt_requires_actual_behavior_original_inputs_and_cleanup(self):
        directory = self.worker("client-runtime")
        path = directory / "txn-report.json"
        self.assertNotIn("creation_capability", path.read_text())
        original = proof.read(path)
        self.assertEqual(self.checking("client-runtime", directory), 0, self.last_stdout)
        for field, mutate in (
            ("process", lambda v: v["processes"][0]["captured"].update(executable_sha256="f" * 64)),
            ("observer", lambda v: v["binaries"].update(runtime_observer="f" * 64)),
            ("held copy", lambda v: v["held_destination"]["rpc"].update(readable=True)),
            ("promotion", lambda v: v["move"].update(target="1")),
            ("caller", lambda v: v.update(pending_without_quorum_seconds=0.49)),
            ("resume", lambda v: v["quorum_actions"][-1].update(start_ticks=42)),
            ("pending", lambda v: v["calls"][-2]["reply"].update(tail=999)),
            ("missing final", lambda v: v["observations"].pop("post_failover")),
            ("cleanup", lambda v: v["cleanup"]["independent_absence"]["uploads"].update({"1.0": False})),
        ):
            with self.subTest(field=field):
                changed = copy.deepcopy(original)
                mutate(changed["qualification"])
                self.emit(path, changed)
                self.assertEqual(self.checking("client-runtime", directory), 1)
        path.unlink()
        self.assertEqual(self.checking("client-runtime", directory), 1)

    def test_changed_transaction_bundle_cannot_attach_after_worker_preflight(self):
        self.validated("client-runtime")
        (self.txn_dir / txn.OBSERVER).write_bytes(b"replaced")
        with patch.object(runtime, "Allocation") as allocation, patch.object(txn, "execute") as execute:
            self.assertEqual(self.cli("txn", "--name", "owned", "--owner", "a" * 32, "--prebuilt", self.txn_dir,
                                      "--producer", self.producer, "--report", self.root / "txn.json"), 1)
            allocation.assert_not_called()
            execute.assert_not_called()

    def test_native_client_receipt_inventory_rejects_unexpected_reports(self):
        reports = self.native_reports("owned", 1)
        allocation = proof.binding("owned", "a" * 32, "original-cid")
        archive = self.built["inputs"]["native_archive"]["sha256"]
        with self.assertRaisesRegex(proof.ProofError, "fixture owner"):
            client_validation.validate_native(reports, archive, allocation, "ci-100-2")
        reports["unlisted-report.json"] = copy.deepcopy(reports[client_validation.NATIVE_FILES[0]])
        with self.assertRaisesRegex(proof.ProofError, "inventory"):
            client_validation.validate_native(reports, archive, allocation, "ci-100-1")

    def reject_data_mutations(self, changes, routes=ci.ROUTES):
        for route in ci.ROUTES:
            self.assertEqual(self.checking(route, self.worker(route)), 0, self.last_stdout)
        for route, filename in (("client-runtime", "rust-report.json"), ("native-data", "native-data-report.json")):
            if route not in routes:
                continue
            directory = self.root / "workers" / route
            path = directory / filename
            original = json.loads(path.read_text())
            for name, change in changes:
                with self.subTest(route=route, witness=name):
                    broken = copy.deepcopy(original)
                    change(broken)
                    self.emit(path, broken)
                    self.assertEqual(self.checking(route, directory), 1, self.last_stdout)
            self.emit(path, original)
            self.assertEqual(self.checking(route, directory), 0, self.last_stdout)

    def test_essential_witness_absence_rejected_by_local_checks(self):
        fields = {
            "writes_100": ("writes", "workload", "observation"),
            "identified_retry": ("identical_retry", "conflicting_retry"),
            "planned_move": ("before", "after", "move_request", "post_move_writes"),
            "unavailable_quorum": ("paused_processes", "resume", "native_while_unavailable",
                                   "write", "diagnostics", "accepted_write_outcome_after_recovery"),
            "lost_reply_dedup": ("before_move", "retry_outcome"),
            "abrupt_primary_loss": ("native_identity", "kill", "new_primary_native_identity",
                                    "new_primary_process", "replacement_hosts", "post_failure_writes",
                                    "lost_reply_retries_after_recovery_copy"),
            "per_unit_close": ("auxiliary_before", "unrelated_before", "unrelated_after", "native_departure"),
            "ledger_capacity_backpressure": ("capacity_rejection", "old_identity_retry_at_capacity",
                                             "new_successful_writes"),
        }
        changes = [(case + "/" + field, lambda v, case=case, field=field: v["scenarios"][case].pop(field))
                   for case, names in fields.items() for field in names]
        for case in fields:
            changes.append((case + "/bare-PASS", lambda v, case=case: v["scenarios"].update({
                case: {key: v["scenarios"][case][key] for key in ("status", "started_at", "finished_at")}})))
        changes.append(("root/identified_workload", lambda v: v.pop("identified_workload")))
        self.reject_data_mutations(changes)

    def test_contradictory_typed_witnesses_rejected_by_local_checks(self):
        self.reject_data_mutations([
            ("changed-observer", lambda v: v["provenance"].update(observer_script_sha256="0" * 64)),
            ("zero-writes", lambda v: v["scenarios"]["writes_100"]["writes"].update(
                requested=0, successful=0, ids=[], sequences=[])),
            ("false-write-count", lambda v: v["scenarios"]["writes_100"]["writes"].update(successful=False)),
            ("bool-sequence", lambda v: v["scenarios"]["writes_100"]["writes"]["sequences"].__setitem__(0, True)),
            ("duplicate-sequence", lambda v: v["scenarios"]["writes_100"]["writes"]["sequences"].__setitem__(1, 1)),
            ("reordered-sequences", lambda v: v["scenarios"]["writes_100"]["writes"]["sequences"].reverse()),
            ("zero-workload", lambda v: v["scenarios"]["writes_100"]["workload"].update(
                successful=0, accepted=0, last=0, results={}, values={})),
            ("provider-map-conflict", lambda v: v["scenarios"]["writes_100"]["observation"]["replicas"][1]
                ["rpc"]["state"]["results"].update({"initial-1-0": 999})),
            ("provider-value-conflict", lambda v: v["scenarios"]["writes_100"]["observation"]["replicas"][1]
                ["rpc"]["state"]["values"].update({"key-initial-1-0": "wrong"})),
            ("secondary-no-apply", lambda v: v["scenarios"]["writes_100"]["observation"]["replicas"][1]
                ["rpc"]["engine"]["progress"].update(applied=0)),
            ("bool-provider-last", lambda v: v["scenarios"]["writes_100"]["observation"]["replicas"][1]
                ["rpc"]["state"].update(last=True)),
            ("bool-committed", lambda v: v["scenarios"]["writes_100"]["observation"]["primary"]
                ["rpc"]["engine"]["progress"].update(committed=True)),
            ("retry-not-duplicate", lambda v: v["scenarios"]["identified_retry"]["identical_retry"].update(duplicate=False)),
            ("retry-different-LSN", lambda v: v["scenarios"]["identified_retry"]["identical_retry"].update(sequence=2)),
            ("retry-different-ID", lambda v: v["scenarios"]["identified_retry"]["identical_retry"].update(request_id="absent")),
            ("conflict-assigned", lambda v: v["scenarios"]["identified_retry"]["conflicting_retry"]["reply"].update(sequence=1)),
            ("move-not-native", lambda v: v["scenarios"]["planned_move"]["move_request"].update(native_request_completed=False)),
            ("move-wrong-target", lambda v: v["scenarios"]["planned_move"]["move_request"].update(target="N0050")),
            ("move-epoch-unchanged", lambda v: v["scenarios"]["planned_move"]["after"]["native_partition"]["epoch"]
                .update(configuration=1)),
            ("move-old-route-200", lambda v: v["scenarios"]["planned_move"].update(old_primary_http_status=200)),
            ("move-replaced-old-process", lambda v: v["scenarios"]["planned_move"]["after"]["replicas"][0]
                ["rpc"].update(host="unrelated-host")),
            ("quorum-native-target-bool", lambda v: v["scenarios"]["unavailable_quorum"]["native_while_unavailable"]
                ["Items"][0].update(TargetReplicaSetSize=True)),
            ("quorum-manufactured-commit", lambda v: v["scenarios"]["unavailable_quorum"]["write"].update(committed=True)),
            ("quorum-advanced-frontier", lambda v: v["scenarios"]["unavailable_quorum"]["diagnostics"]
                ["engine"]["progress"].update(committed=107)),
            ("quorum-wrong-paused-process", lambda v: v["scenarios"]["unavailable_quorum"]["paused_processes"][0]
                .update(pid=1)),
            ("quorum-resume-false", lambda v: v["scenarios"]["unavailable_quorum"]["resume"][0].update(action=False)),
            ("lost-reply-was-read", lambda v: v["identified_workload"]["lost-reply-6"]["attempts"][0]
                .update(reply_intentionally_unread=False)),
            ("lost-reply-not-duplicate", lambda v: v["identified_workload"]["lost-reply-6"]["attempts"][1]
                ["reply"].update(duplicate=False)),
            ("lost-reply-false-commit-record", lambda v: v["identified_workload"]["lost-reply-6"].update(committed=False)),
            ("lost-reply-different-LSN", lambda v: v["identified_workload"]["lost-reply-6"].update(sequence=105)),
            ("lost-reply-not-replicated", lambda v: v["scenarios"]["lost_reply_dedup"]["before_move"]["replicas"][1]
                ["rpc"]["state"]["results"].pop("lost-reply-6")),
            ("kill-not-exited", lambda v: v["scenarios"]["abrupt_primary_loss"]["kill"].update(old_process_exit_confirmed=False)),
            ("kill-wrong-host", lambda v: v["scenarios"]["abrupt_primary_loss"]["native_identity"].update(host="other")),
            ("replacement-wrong-native-PID", lambda v: v["scenarios"]["abrupt_primary_loss"]
                ["new_primary_native_identity"]["native_query"]["MainEntryPoint"].update(ProcessId="1")),
            ("failure-epoch-unchanged", lambda v: v["scenarios"]["abrupt_primary_loss"]["observation"]
                ["native_partition"]["epoch"].update(configuration=3)),
            ("close-no-shared-process", lambda v: v["scenarios"]["per_unit_close"]["auxiliary_before"]["primary"]
                ["rpc"].update(pid=1)),
            ("close-main-replaced", lambda v: v["scenarios"]["per_unit_close"]["unrelated_after"]["primary"]
                ["rpc"].update(engine_incarnation="replacement")),
            ("close-native-departure-fake", lambda v: v["scenarios"]["per_unit_close"]["native_departure"]
                .update(fixture_contacted=True)),
            ("close-native-unit-still-present", lambda v: v["scenarios"]["per_unit_close"]["native_departure"]
                .update(deployed=[{"replica_id": 9001}])),
            ("root-process-identity-wrong", lambda v: v["scenarios"]["deployment_identity"]["processes"][0]
                ["native_identity"].update(native_pid=True)),
            ("capacity-null", lambda v: v["scenarios"]["ledger_capacity_backpressure"].update(capacity_rejection=None)),
            ("capacity-rejected-sequence", lambda v: v["scenarios"]["ledger_capacity_backpressure"]
                ["capacity_rejection"].update(sequence=4097)),
            ("capacity-reply-assigned", lambda v: v["scenarios"]["ledger_capacity_backpressure"]
                ["capacity_rejection"]["attempts"][0]["reply"].update(sequence=4097)),
            ("capacity-zero-writes", lambda v: v["scenarios"]["ledger_capacity_backpressure"].update(new_successful_writes=0)),
            ("capacity-bool-writes", lambda v: v["scenarios"]["ledger_capacity_backpressure"].update(new_successful_writes=True)),
            ("capacity-history-short", lambda v: v["scenarios"]["ledger_capacity_backpressure"]["observation"]
                ["replicas"][1]["rpc"]["state"].update(history_count=4095)),
            ("capacity-bool-bytes", lambda v: v["scenarios"]["ledger_capacity_backpressure"]["observation"]
                ["replicas"][1]["rpc"]["state"].update(retained_bytes=True)),
            ("capacity-over-budget", lambda v: v["scenarios"]["ledger_capacity_backpressure"]["observation"]
                ["replicas"][1]["rpc"]["state"].update(retained_bytes=16 * proof.SMALL + 1)),
            ("capacity-missing-old-ID", lambda v: v["scenarios"]["ledger_capacity_backpressure"]["observation"]
                ["primary"]["rpc"]["state"]["results"].pop("initial-1-0")),
            ("capacity-old-retry-false", lambda v: v["scenarios"]["ledger_capacity_backpressure"]
                ["old_identity_retry_at_capacity"].update(duplicate=False)),
            ("capacity-old-retry-bool-LSN", lambda v: v["scenarios"]["ledger_capacity_backpressure"]
                ["old_identity_retry_at_capacity"].update(sequence=True)),
        ])

    def test_rust_shared_process_siblings_are_required_but_not_invented_for_native_profile(self):
        self.reject_data_mutations([
            ("failure-sibling-absence", lambda v: v["scenarios"]["abrupt_primary_loss"].pop("stateless_siblings_after")),
            ("close-sibling-absence", lambda v: v["scenarios"]["per_unit_close"].pop("stateless_siblings_before")),
            ("close-sibling-replacement", lambda v: v["scenarios"]["per_unit_close"]["stateless_siblings_after"][0]
                ["rpc"].update(host="replaced")),
            ("failure-colocated-sibling-survived", lambda v: v["scenarios"]["abrupt_primary_loss"]
                ["stateless_siblings_after"][0].update(
                    native_entry_point_instance=v["scenarios"]["abrupt_primary_loss"]
                    ["stateless_siblings_before"][0]["native_entry_point_instance"])),
        ], routes=("client-runtime",))

    def test_cross_field_capacity_recovery_and_close_rollbacks_are_rejected(self):
        def reject_committed_id(value):
            capacity = value["scenarios"]["ledger_capacity_backpressure"]
            original = capacity["old_identity_retry_at_capacity"]["request_id"]
            capacity["capacity_rejection"]["id"] = original
            for attempt in capacity["capacity_rejection"]["attempts"]:
                attempt["reply"]["request_id"] = original

        def lost_from_recovery(value, wrong=False):
            snapshot = value["scenarios"]["abrupt_primary_loss"]["observation"]
            request_id, record = next(iter(value["identified_workload"].items()))
            for rpc in [*(replica["rpc"] for replica in snapshot["replicas"]), snapshot["primary"]["rpc"]]:
                if wrong:
                    rpc["state"]["results"][request_id] = record["sequence"] - 1
                else:
                    rpc["state"]["results"].pop(request_id, None)

        def close_rollback(value):
            snapshot = value["scenarios"]["per_unit_close"]["unrelated_before"]
            last = snapshot["primary"]["rpc"]["state"]["last"] + 1
            for replica in snapshot["replicas"]:
                rpc = replica["rpc"]
                rpc["state"].update(last=last, history_count=last,
                                    retained_bytes=rpc["state"]["retained_bytes"] + 32)
                rpc["state"]["results"]["close-survival-canary"] = last
                rpc["engine"]["progress"]["received"] = last
                if replica["role"] == "Primary":
                    rpc["engine"]["progress"].update(assigned=last, committed=last,
                                                     completed=last, client_completed=last)
                    snapshot["primary"]["rpc"] = copy.deepcopy(rpc)
                else:
                    rpc["engine"]["progress"]["applied"] = last

        self.reject_data_mutations([
            ("capacity-rejects-committed-ID", reject_committed_id),
            ("recovered-providers-omit-lost-ID", lost_from_recovery),
            ("recovered-providers-change-lost-LSN", lambda value: lost_from_recovery(value, True)),
            ("unrelated-main-rollback-across-close", close_rollback),
        ])

    def test_selected_committed_contents_and_new_writes_bind_every_provider(self):
        def mutate(value, scenario, snapshots, field, key, replacement=None, remove=True, primary_only=False):
            for name in snapshots:
                snapshot = value["scenarios"][scenario][name]
                rpcs = [snapshot["primary"]["rpc"]]
                if not primary_only:
                    rpcs += [replica["rpc"] for replica in snapshot["replicas"]]
                for rpc in rpcs:
                    if remove:
                        rpc["state"][field].pop(key, None)
                    else:
                        rpc["state"][field][key] = replacement

        changes = []
        for scenario, snapshots in (
                ("identified_retry", ("observation",)),
                ("planned_move", ("after", "observation")),
                ("lost_reply_dedup", ("after", "observation")),
                ("unavailable_quorum", ("before", "observation")),
                ("abrupt_primary_loss", ("observation",)),
                ("per_unit_close", ("unrelated_after", "observation")),
                ("ledger_capacity_backpressure", ("observation",))):
            for field, key in (("results", "initial-1-0"), ("values", "key-initial-1-0")):
                for remove in (True, False):
                    changes.append((f"{scenario}/{field}/{remove}", lambda value, scenario=scenario,
                                    snapshots=snapshots, field=field, key=key, remove=remove:
                                    mutate(value, scenario, snapshots, field, key,
                                           999 if field == "results" else "changed", remove)))
        changes.append(("baseline-primary-view-content", lambda value:
                        mutate(value, "writes_100", ("observation",), "results", "initial-1-0",
                               primary_only=True)))
        for scenario, writes, prefix in (
                ("planned_move", "post_move_writes", "planned-move-2-"),
                ("abrupt_primary_loss", "post_failure_writes", "abrupt-primary-loss-8-")):
            changes.append((scenario + "/unobserved-new-IDs", lambda value, scenario=scenario, writes=writes:
                            value["scenarios"][scenario][writes].update(
                                ids=["never-observed-" + str(index) for index in range(5)])))
            for field, key in (("results", prefix + "0"), ("values", "key-" + prefix + "0")):
                for remove in (True, False):
                    changes.append((f"{scenario}/new/{field}/{remove}", lambda value, scenario=scenario,
                                    field=field, key=key, remove=remove:
                                    mutate(value, scenario, ("observation",), field, key,
                                           999 if field == "results" else "changed", remove)))
            changes.append((scenario + "/primary-view-only", lambda value, scenario=scenario, prefix=prefix:
                            mutate(value, scenario, ("observation",), "results", prefix + "0",
                                   primary_only=True)))
        self.reject_data_mutations(changes)

    def test_quorum_success_all_completion_lag_and_later_primary_poll_are_valid(self):
        for route, filename in (("client-runtime", "rust-report.json"), ("native-data", "native-data-report.json")):
            directory = self.worker(route)
            path = directory / filename
            value = json.loads(path.read_text())
            for name in ("writes_100", "abrupt_primary_loss"):
                snapshot = value["scenarios"][name]["observation"]
                placed = next(replica["rpc"] for replica in snapshot["replicas"] if replica["role"] == "Primary")
                if placed["engine_kind"] != "rust":
                    continue
                placed["engine"]["progress"]["completed"] -= 1
                snapshot["primary"]["rpc"]["engine"]["progress"]["completed"] -= 1
            # A subsequent HTTP poll can then observe an additional ACK.
            primary = value["scenarios"]["abrupt_primary_loss"]["observation"]["primary"]["rpc"]
            if primary["engine_kind"] == "rust":
                primary["engine"]["progress"]["completed"] += 1
            self.emit(path, value)
            self.assertEqual(self.checking(route, directory), 0, self.last_stdout)

    def test_primary_poll_progress_regression_and_noninteger_counters_are_rejected(self):
        self.reject_data_mutations([
            ("primary-completion-regression", lambda value: value["scenarios"]["abrupt_primary_loss"]
                ["observation"]["primary"]["rpc"]["engine"]["progress"].update(completed=0)),
            ("primary-completion-bool", lambda value: value["scenarios"]["abrupt_primary_loss"]
                ["observation"]["primary"]["rpc"]["engine"]["progress"].update(completed=True)),
        ])

    def test_unavailable_quorum_pre_assignment_rejection_is_valid_without_manufactured_acceptance(self):
        for route, filename, profile in (("client-runtime", "rust-report.json", "rust"),
                                         ("native-data", "native-data-report.json", "native-data")):
            directory = self.worker(route)
            path = directory / filename
            value = json.loads(path.read_text())
            essential, ledger, _ = self.essential_data(profile, reject_quorum=True)
            for case, evidence in essential.items():
                value["scenarios"][case].update(evidence)
            value["identified_workload"] = ledger
            self.emit(path, value)
            self.assertEqual(self.checking(route, directory), 0, self.last_stdout)

    def test_all_declared_suites_pass_local_checks_without_reconnecting(self):
        with patch.object(runtime, "destroy_owned", side_effect=AssertionError("unexpected cleanup")), \
                patch.object(runtime, "Allocation", side_effect=AssertionError("unexpected attach")):
            for route in ci.ROUTES:
                directory = self.worker(route)
                self.assertEqual(self.checking(route, directory), 0, self.last_stdout)
                self.assertFalse((directory / "worker-proof.json").exists())

    def test_native_data_negative_gates_aux_policy_cleanup_and_exact_17_cases(self):
        directory = self.worker("native-data")
        path = directory / "native-data-report.json"
        original = json.loads(path.read_text())
        mutations = [
            lambda v: v.update(profile="mixed"),
            lambda v: v["scenarios"].pop("native_interrupted_copy_epoch"),
            lambda v: v["scenarios"].update(legacy_full={"status": "PASS"}),
            lambda v: v["auxiliary_data_services"][0].update(eligible_nodes=["N0010", "N0020", "N0030"]),
            lambda v: v["auxiliary_data_services"][1]["cleanup"].update(original_routes_retired=False),
            lambda v: v["cleanup"]["image_store_upload"].update(absence_verified=1),
            lambda v: v["scenarios"]["apply_ack_delay"].update(blocked_after_receive=False),
            lambda v: v["scenarios"]["rust_primary_native_secondary"]["replacement_copy"]
                ["destination_copy_ack"].update(negative_observations=True),
            lambda v: v["scenarios"]["native_primary_rust_secondary"]["replacement_copy"]
                ["destination_copy_ack"].update(released=False),
            lambda v: v["scenarios"]["native_primary_rust_secondary"]
                ["post_copy_no_write_moves"][0].pop("actual_fresh_native_ack_frontiers"),
            lambda v: v["scenarios"]["stale_wire_receipts"]["coverage"][0]["receipts"][0]
                ["peer_correlation"]["wire_delivery"].update(classification="sender_admission"),
            lambda v: v["scenarios"]["native_interrupted_copy_epoch"]["live_copy"]
                .update(commits_inside_observed_build_horizon_window=99),
            lambda v: v["provenance"].update(executable_source_revision="f" * 40),
            lambda v: v["cleanup"].update(onebox={"phase": "destroyed"}),
        ]
        for index, mutate in enumerate(mutations):
            value = copy.deepcopy(original)
            mutate(value)
            self.emit(path, value)
            self.assertEqual(self.checking("native-data", directory), 1, index)
        self.emit(path, original)
        self.assertEqual(self.checking("native-data", directory), 0)

    def test_heterogeneous_native_proofs_no_five_fake_pass_statuses(self):
        directory = self.worker("client-runtime")
        for index, file in enumerate(client_validation.NATIVE_FILES):
            path = directory / "client" / file
            original = proof.read(path)
            self.emit(path, {"status": "PASS"})
            self.assertEqual(self.checking("client-runtime", directory), 1)
            self.emit(path, original)
        self.assertEqual(self.checking("client-runtime", directory), 0)

    def test_native_concurrency_requires_three_mixed_calls_and_generation_reuse(self):
        archive = self.built["inputs"]["native_archive"]["sha256"]
        reports = self.native_reports("owned", 1)
        allocation = proof.binding("owned", "a" * 32, "original-cid")
        client_validation.validate_native(reports, archive, allocation, "ci-100-1")
        for file, field, values in [
            (client_validation.NATIVE_FILES[0], "mixed_concurrent_operations", (0, 7, 32, True)),
            (client_validation.NATIVE_FILES[0], "same_generation_after_error", (False, 1)),
            (client_validation.NATIVE_FILES[1], "concurrent_operations", (7, 32, True)),
            (client_validation.NATIVE_FILES[1], "same_generation_after_error", (False, 1)),
        ]:
            for value in values:
                with self.subTest(file=file, field=field, value=value):
                    broken = copy.deepcopy(reports)
                    target = (broken[file]["furpc_management"]
                              if file == client_validation.NATIVE_FILES[0] else broken[file])
                    target[field] = value
                    with self.assertRaises(proof.ProofError):
                        client_validation.validate_native(broken, archive, allocation, "ci-100-1")

    def test_notification_retry_requires_fresh_target_id_and_its_exact_success_ack(self):
        reports = self.native_reports("owned", 1)
        original = reports[client_validation.NATIVE_FILES[4]]["ack_retry"]
        client_validation.validate_notification_retry(original)
        mutations = [
            lambda value: value.pop("dropped_attempt"),
            lambda value: value.update(retry_attempt=None),
            lambda value: value["retry_attempt"].update(
                request_id=value["dropped_attempt"]["request_id"]),
            lambda value: value["forwarded_success_ack"]["request_id"].update(index=3),
            lambda value: value["retry_attempt"]["page_id"].__setitem__(2, 9),
            lambda value: value["dropped_attempt"].update(request_id={"guid": [0] * 16, "index": 0}),
            lambda value: value["retry_attempt"]["request_id"].update(index=True),
            lambda value: value["retry_attempt"]["request_id"].update(index=0x100000000),
            lambda value: value["retry_attempt"]["request_id"].update(guid=[1] * 15),
            lambda value: value.update(duplicate_versions=1),
            lambda value: value.update(unique_delivered_versions=0),
            lambda value: value.update(successful_acks_dropped=True),
            lambda value: value.update(native_page_retries=0),
        ]
        for index, mutate in enumerate(mutations):
            with self.subTest(mutation=index):
                broken = copy.deepcopy(original)
                mutate(broken)
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_notification_retry(broken)

    def test_furpc_notifications_require_independent_sessions_native_updates_and_acks(self):
        original = self.native_reports("owned", 1)[client_validation.NATIVE_FILES[4]]
        self.assertEqual(client_validation.validate_furpc_notifications(original), [1.001, 1.010])
        mutations = [
            lambda value: value.pop("furpc_notifications"),
            lambda value: value["furpc_notifications"].update(session_generations=[2, 2, 3]),
            lambda value: value["furpc_notifications"].update(session_generations=[1, 2, 3]),
            lambda value: value["furpc_notifications"].update(session_generations=[True, 2, 3]),
            lambda value: value["furpc_notifications"].update(sessions_closed=True),
            lambda value: value["furpc_notifications"].update(explicit_filters_unregistered=3),
            lambda value: value["furpc_notifications"].update(initial_updates=[]),
            lambda value: value["furpc_notifications"]["initial_updates"][0].update(endpoints=[]),
            lambda value: value["furpc_notifications"]["initial_updates"][0].update(name="fabric:/foreign"),
            lambda value: value["resolved"][0]["native"]["partition"].update(id=None),
            lambda value: value["furpc_notifications"]["initial_updates"][0]["endpoints"][0].update(
                role="StatefulPrimary"),
            lambda value: value["furpc_notifications"]["empty_invalidations"][0].update(
                endpoints=[{"role": "Stateless", "address": ""}]),
            lambda value: value["furpc_notifications"].update(native_end_ms=1),
            lambda value: value["ack_retry"].update(duplicate_versions=1),
            lambda value: value.update(owned_cleanup_confirmed=False),
        ]
        for index, mutate in enumerate(mutations):
            with self.subTest(mutation=index):
                broken = copy.deepcopy(original)
                mutate(broken)
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_furpc_notifications(broken)

    def test_furpc_names_require_native_errors_generation_and_independent_http(self):
        original = self.native_reports("owned", 1)[client_validation.NATIVE_FILES[2]]
        self.assertEqual(client_validation.validate_furpc_names(original), [1.001, 1.010])
        mutations = [
            lambda value: value.pop("furpc"),
            lambda value: value.update(duplicate_create_code=True),
            lambda value: value.update(missing_delete_code=0),
            lambda value: value.update(owned_cleanup_confirmed=False),
            lambda value: value["furpc"].update(generation=True),
            lambda value: value["furpc"].update(generation=0),
            lambda value: value["furpc"].update(same_generation_after_error=False),
            lambda value: value["furpc"].update(mixed_concurrent_operations=True),
            lambda value: value["furpc"].update(mixed_concurrent_operations=2),
            lambda value: value["furpc"].update(duplicate_error_origin="local"),
            lambda value: value["furpc"].update(missing_error_origin="protocol"),
            lambda value: value["furpc"].update(http_present_after_create=False),
            lambda value: value["furpc"].update(http_present_after_delete=0),
            lambda value: value["furpc"].update(final_http_present=True),
            lambda value: value["furpc"].update(native_start_ms=True),
            lambda value: value["furpc"].update(native_end_ms=1),
        ]
        for index, mutate in enumerate(mutations):
            with self.subTest(mutation=index):
                broken = copy.deepcopy(original)
                mutate(broken)
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_furpc_names(broken)

    def test_native_movement_requires_owned_single_request_and_independent_role_change(self):
        archive = self.built["inputs"]["native_archive"]["sha256"]
        reports = self.native_reports("owned", 1)
        allocation = proof.binding("owned", "a" * 32, "original-cid")
        _, windows = client_validation.validate_native(reports, archive, allocation, "ci-100-1")
        self.assertEqual(windows["native_move_primary"], [1.021, 1.022])
        changes = [
            lambda lists: lists.pop("movement"),
            lambda lists: lists["movement"].update(owner="foreign"),
            lambda lists: lists["movement"].update(application="fabric:/foreign"),
            lambda lists: lists["movement"].update(service=lists["movement"]["application"] + "/Stateless"),
            lambda lists: lists["movement"].update(partition="22222222-2222-4222-8222-222222222222"),
            lambda lists: lists["movement"].update(target=lists["movement"]["old_primary"]),
            lambda lists: lists["movement"]["request"].update(count=2),
            lambda lists: lists["movement"]["request"].update(count=True),
            lambda lists: lists["movement"]["request"].update(native_succeeded=False),
            lambda lists: lists["movement"]["request"].update(constraints="ignored"),
            lambda lists: lists["movement"]["request"].update(force=True),
            lambda lists: lists.update(furpc=None),
            lambda lists: lists["furpc"].update(generation=True),
            lambda lists: lists["movement"].pop("furpc"),
            lambda lists: lists["movement"]["furpc"].update(generation=True),
            lambda lists: lists["movement"]["furpc"].update(generation=2),
            lambda lists: lists["movement"]["furpc"].update(request_generation=True),
            lambda lists: lists["movement"]["furpc"].update(request_generation=2),
            lambda lists: lists["movement"]["furpc"].update(same_generation_after_move=False),
            lambda lists: lists["movement"]["furpc"].update(mixed_concurrent_operations=True),
            lambda lists: lists["movement"]["furpc"].update(mixed_concurrent_operations=2),
            lambda lists: lists["movement"]["target_node_observation"].update(NodeStatus="Down"),
            lambda lists: lists["movement"]["verified_observations"]["after"].update(
                http_replicas=lists["movement"]["verified_observations"]["before"]["http_replicas"]),
            lambda lists: lists["movement"]["verified_observations"]["after"]["native_replicas"][0].update(
                role="Primary"),
            lambda lists: lists["movement"]["verified_observations"]["before"]["native_replicas"][1].update(
                status="InBuild"),
            lambda lists: lists["movement"]["verified_observations"]["after"]["native_replicas"][1].update(
                replica_id=10),
            lambda lists: lists["topology"]["independent_partition_replicas"][0]["partition"][
                "PartitionInformation"].update(Id="22222222-2222-4222-8222-222222222222"),
            lambda lists: lists["deployment_inspection"].update(observations=[]),
            lambda lists: lists["movement"].update(overall_budget_ms=0),
            lambda lists: lists["movement"].update(poll_count=121),
            lambda lists: lists["movement"].update(native_end_unix_ms=1020),
            lambda lists: lists["movement"].update(native_end_unix_ms=122000),
            lambda lists: lists.update(owned_cleanup_confirmed=False),
        ]
        for index, change in enumerate(changes):
            with self.subTest(change=index):
                broken = copy.deepcopy(reports)
                change(broken[client_validation.NATIVE_FILES[3]])
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_native(broken, archive, allocation, "ci-100-1")

    def test_furpc_resolution_requires_all_selectors_refresh_and_independent_endpoints(self):
        original = self.native_reports("owned", 1)[client_validation.NATIVE_FILES[4]]
        self.assertEqual(client_validation.validate_furpc_resolution(original), [1.001, 1.010])
        changes = [
            lambda value: value.pop("furpc_resolution"),
            lambda value: value["furpc_resolution"].update(generation=True),
            lambda value: value["furpc_resolution"].update(same_generation_after_error=False),
            lambda value: value["furpc_resolution"].update(mixed_concurrent_operations=True),
            lambda value: value["furpc_resolution"].update(native_missing_service_code=0),
            lambda value: value["furpc_resolution"].update(native_missing_service_code=-1),
            lambda value: value["furpc_resolution"].update(native_error_origin="local"),
            lambda value: value["furpc_resolution"].update(missing_http_absent=False),
            lambda value: value.update(owned_cleanup_confirmed=False),
            lambda value: value.update(owner="foreign"),
            lambda value: value["resolved"].pop(),
            lambda value: value["resolved"][1]["key"].update(value=9),
            lambda value: value["resolved"][0]["refreshed"].update(name="fabric:/foreign"),
            lambda value: value["resolved"][1]["native"]["partition"].update(low_key=-9),
            lambda value: value["resolved"][0]["native"]["endpoints"].pop(),
            lambda value: value["resolved"][1]["refreshed"]["endpoints"][0].update(role="Stateless"),
            lambda value: value["resolved"][0]["expected_replicas"][0].update(Address="different"),
            lambda value: value["resolved"][0].update(refresh_order="Greater"),
            lambda value: value["named"]["partitions"][0]["refreshed"]["partition"].update(name="green"),
            lambda value: value["named"]["partitions"].pop(),
            lambda value: value["furpc_resolution"].update(native_end_ms=1001),
        ]
        for index, change in enumerate(changes):
            with self.subTest(change=index):
                broken = copy.deepcopy(original)
                change(broken)
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_furpc_resolution(broken)

    def test_furpc_topology_requires_typed_native_results_and_independent_http(self):
        original = self.native_reports("owned", 1)[client_validation.NATIVE_FILES[3]]
        self.assertEqual(client_validation.validate_furpc_topology(original), [1.011, 1.020])
        changes = [
            lambda topology: topology.pop("furpc"),
            lambda topology: topology["furpc"].update(generation=2),
            lambda topology: topology["furpc"].update(generation=True),
            lambda topology: topology["furpc"].update(same_generation_after_error=1),
            lambda topology: topology["furpc"].update(mixed_concurrent_operations=True),
            lambda topology: topology["furpc"].update(native_error_origin="local"),
            lambda topology: topology["furpc"].update(native_end_ms=1010),
            lambda topology: topology.update(native_missing_partition_code=0),
            lambda topology: topology.update(partition_count=True),
            lambda topology: topology.update(replica_instance_count=21),
            lambda topology: topology["independent_partition_replicas"].pop(),
            lambda topology: topology["independent_partition_replicas"][0].pop("native_partition"),
            lambda topology: topology["independent_partition_replicas"][0].update(service="fabric:/foreign"),
            lambda topology: topology["independent_partition_replicas"][0]["native_partition"].update(kind="Stateless"),
            lambda topology: topology["independent_partition_replicas"][0]["native_partition"].update(
                min_replica_set_size=True),
            lambda topology: topology["independent_partition_replicas"][0]["native_partition"]["information"].update(
                low_key=0),
            lambda topology: topology["independent_partition_replicas"][0]["partition"]["PartitionInformation"].update(
                LowKey=str(-(2**63) - 1)),
            lambda topology: topology["independent_partition_replicas"][1]["native_partition"]["information"].update(
                id=topology["independent_partition_replicas"][0]["native_partition"]["information"]["id"]),
            lambda topology: topology["independent_partition_replicas"][0].update(native_replicas=[]),
            lambda topology: topology["independent_partition_replicas"][0]["native_replicas"][0].update(id=True),
            lambda topology: topology["independent_partition_replicas"][0]["native_replicas"][0].update(id="10"),
            lambda topology: topology["independent_partition_replicas"][0]["native_replicas"][0].update(address="wrong"),
            lambda topology: topology["independent_partition_replicas"][0]["native_replicas"][0].update(role="Unknown"),
            lambda topology: topology["independent_partition_replicas"][0]["native_replicas"][0].update(
                last_in_build_duration_in_seconds=True),
        ]
        for index, change in enumerate(changes):
            with self.subTest(change=index):
                broken = copy.deepcopy(original)
                change(broken["topology"])
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_furpc_topology(broken)

    def test_furpc_deployments_require_independent_fields_and_original_generation(self):
        original = self.native_reports("owned", 1)[client_validation.NATIVE_FILES[3]]
        self.assertEqual(client_validation.validate_furpc_deployments(original), [1.021, 1.022])
        changes = [
            lambda value: value["deployment_inspection"].pop("furpc"),
            lambda value: value["deployment_inspection"]["furpc"].update(generation=2),
            lambda value: value["deployment_inspection"]["furpc"].update(same_generation_after_error=1),
            lambda value: value["deployment_inspection"]["furpc"].update(mixed_concurrent_operations=True),
            lambda value: value["deployment_inspection"]["furpc"].update(native_end_ms=1020),
            lambda value: value["deployment_inspection"].update(native_missing_node_codes=[-2147017795] * 2),
            lambda value: value["deployment_inspection"].update(native_error_origins=["local"] * 3),
            lambda value: value["topology"].update(deployment_native_continuation_followed=False),
            lambda value: value["topology"]["independent_deployments"][0].pop("native_applications"),
            lambda value: value["topology"]["independent_deployments"][0]["native_applications"][0].update(health_state=True),
            lambda value: value["deployment_inspection"]["observations"][0]["native_service_packages"][0].update(status=True),
            lambda value: value["deployment_inspection"]["observations"][0]["native_code_packages"][0].update(host_type=2),
            lambda value: value["deployment_inspection"]["observations"][0]["native_code_packages"][0]["main_entry_point"].update(
                process_id="123"),
            lambda value: value["deployment_inspection"]["observations"][0]["native_code_packages"][0]["main_entry_point"][
                "statistics"].update(last_activation_time=0),
            lambda value: value["deployment_inspection"]["observations"][0]["native_code_packages"][0]["main_entry_point"][
                "statistics"].update(last_activation_time=116_444_736_000_010_000),
            lambda value: value["deployment_inspection"]["observations"][0]["native_replicas"][0].update(host_process_id=True),
            lambda value: value["deployment_inspection"]["observations"][0]["native_replicas"][0].update(service_name="fabric:/foreign"),
            lambda value: value["deployment_inspection"]["observations"][0]["native_replicas"][0][
                "reconfiguration_information"].update(reconfiguration_phase=2),
            lambda value: value["deployment_inspection"]["observations"][0].update(native_replicas=[]),
            lambda value: value["deployment_inspection"].update(replica_count=21),
        ]
        for index, change in enumerate(changes):
            with self.subTest(change=index):
                broken = copy.deepcopy(original)
                change(broken)
                with self.assertRaises(proof.ProofError):
                    client_validation.validate_furpc_deployments(broken)

    def test_native_movement_observation_must_belong_to_current_execution(self):
        directory = self.worker("client-runtime")
        path = directory / "client" / client_validation.NATIVE_FILES[3]
        original = proof.read(path)
        changed = copy.deepcopy(original)
        changed["movement"].update(native_start_unix_ms=1000, native_end_unix_ms=1001)
        self.emit(path, changed)
        self.assertEqual(self.checking("client-runtime", directory), 1)
        self.emit(path, original)
        self.assertEqual(self.checking("client-runtime", directory), 0)

    def test_source_eos_variants_require_typed_payloads_bound_to_actual_held_copy(self):
        directory = self.worker("native-data")
        path = directory / "native-data-report.json"
        original = json.loads(path.read_text())
        for case in data.MIXED_SCENARIOS[:2]:
            changes = [
                lambda gate: gate.update(source_eos={"kind": False}),
                lambda gate: gate.update(source_eos={"kind": "unknown"}),
                lambda gate: gate["source_eos"].pop(
                    "peer" if case.startswith("rust_primary") else "observation"),
                lambda gate: gate["held_operation"].update(boundary=True),
                lambda gate: gate["completed_native_replica"]["rpc"]["copy_ack_hold"].update(sequence=13),
            ]
            if case.startswith("rust_primary"):
                changes.extend((
                    lambda gate: gate["source_eos"]["peer"].update(copy_received=True),
                    lambda gate: gate["source_eos"]["peer"].update(replica=43),
                    lambda gate: gate["source_eos"]["peer"].update(copy_applied=12),
                    lambda gate: gate["source_eos"]["peer"].update(building=False),
                ))
            else:
                changes.extend((
                    lambda gate: gate["source_eos"]["observation"].update(requested_horizon=11),
                    lambda gate: gate["source_eos"]["observation"].update(enumeration_end=1),
                    lambda gate: gate["source_eos"]["observation"].update(items=False),
                    lambda gate: gate["source_eos"]["observation"].update(end_count=14),
                    lambda gate: gate["source_eos"]["observation"].update(begin_count=12),
                    lambda gate: gate["source_eos"]["observation"].update(end_count=1),
                    lambda gate: gate["source_eos"]["observation"].update(callback_count=1),
                ))
            for index, change in enumerate(changes):
                broken = copy.deepcopy(original)
                change(broken["scenarios"][case]["replacement_copy"]["destination_copy_ack"])
                self.emit(path, broken)
                self.assertEqual(self.checking("native-data", directory), 1, (case, index))
        self.emit(path, original)
        self.assertEqual(self.checking("native-data", directory), 0)

    def test_each_archived_native_digest_and_essential_boolean_is_enforced(self):
        directory = self.worker("client-runtime")
        for index, file in enumerate(client_validation.NATIVE_FILES[1:]):
            path = directory / "client" / file
            original = proof.read(path)
            broken = copy.deepcopy(original)
            broken["archive_sha256"] = "f" * 64
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
            self.emit(path, original)
        path = directory / "client" / client_validation.NATIVE_FILES[0]
        original = proof.read(path)
        for index, value in enumerate((False, 1, "true")):
            broken = copy.deepcopy(original)
            broken["furpc_management"]["same_generation_after_error"] = value
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
        for change in (
            lambda clear: clear.pop("furpc_ping"),
            lambda clear: clear["furpc_ping"].update(operation_count=True),
            lambda clear: clear["furpc_ping"]["gateway"].update(node_id="different"),
        ):
            broken = copy.deepcopy(original)
            change(broken)
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
        self.emit(path, original)

    def test_furpc_methods_require_independent_nodes_paging_and_native_error_reuse(self):
        directory = self.worker("client-runtime")
        path = directory / "client" / client_validation.NATIVE_FILES[0]
        original = proof.read(path)
        for change in (
            lambda value: value.update(existing_name=1),
            lambda value: value.update(absent_name=0),
            lambda value: value.update(mixed_concurrent_operations=True),
            lambda value: value.update(page_lengths=[True, 2, 2]),
            lambda value: value.update(server_token_count=True),
            lambda value: value.update(native_error_code=0),
            lambda value: value.update(native_error_code=True),
            lambda value: value.update(same_generation_after_error=False),
            lambda value: value.update(native_observation_start_unix_ms=True),
            lambda value: value["native_nodes"][0].update(node_instance=True),
            lambda value: value["native_nodes"][0].update(node_id="ffff"),
            lambda value: value["native_nodes"][0].update(name="different"),
        ):
            broken = copy.deepcopy(original)
            change(broken["furpc_management"])
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
        broken = copy.deepcopy(original)
        broken.pop("furpc_management")
        self.emit(path, broken)
        self.assertEqual(self.checking("client-runtime", directory), 1)
        self.emit(path, original)
        self.assertEqual(self.checking("client-runtime", directory), 0)

    def test_furpc_lists_require_native_fields_real_paging_and_generation_reuse(self):
        directory = self.worker("client-runtime")
        path = directory / "client" / client_validation.NATIVE_FILES[3]
        original = proof.read(path)
        for change in (
            lambda value: value["furpc"].update(generation=True),
            lambda value: value["furpc"].update(application_page_lengths=[True, 1]),
            lambda value: value["furpc"].update(service_page_lengths=[[1, 1]]),
            lambda value: value.update(native_services=[]),
            lambda value: value["native_applications"][0].update(type_name="different"),
            lambda value: value["furpc"].update(native_missing_application_code=0),
            lambda value: value["furpc"].update(native_missing_application_code=True),
            lambda value: value["furpc"].update(native_error_origin="local"),
            lambda value: value["furpc"].update(same_generation_after_error=False),
            lambda value: value["furpc"].update(native_start_ms=True),
        ):
            broken = copy.deepcopy(original)
            change(broken)
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
        broken = copy.deepcopy(original)
        broken.pop("furpc")
        self.emit(path, broken)
        self.assertEqual(self.checking("client-runtime", directory), 1)
        self.emit(path, original)
        self.assertEqual(self.checking("client-runtime", directory), 0)

    def test_furpc_health_requires_all_policy_cases_and_native_health_fields(self):
        directory = self.worker("client-runtime")
        path = directory / "client" / client_validation.NATIVE_FILES[1]
        original = proof.read(path)
        for change in (
            lambda value: value.update(generation=True),
            lambda value: value["cases"].pop(),
            lambda value: value["cases"][0]["native"].update(node_name="different"),
            lambda value: value["cases"][0]["native"].update(aggregated_health_state=True),
            lambda value: value.update(unknown_node_code=True),
            lambda value: value.update(native_error_origin="local"),
            lambda value: value.update(same_generation_after_error=False),
            lambda value: value["healthy_reuse_after_error"].update(aggregated_health_state=3),
            lambda value: value["cases"][0].update(native_start_ms=True),
        ):
            broken = copy.deepcopy(original)
            change(broken)
            self.emit(path, broken)
            self.assertEqual(self.checking("client-runtime", directory), 1)
        broken = copy.deepcopy(original)
        broken.pop("generation")
        self.emit(path, broken)
        self.assertEqual(self.checking("client-runtime", directory), 1)
        self.emit(path, original)
        self.assertEqual(self.checking("client-runtime", directory), 0)

    def test_native_health_events_match_full_independent_http_fields(self):
        stamp = "1970-01-01T00:00:00.000Z"
        absent = "0001-01-01T00:00:00.000Z"
        ticks = "116444736000000000"
        observed_event = {
            "SourceId": "owned", "Property": "property", "Description": "warning",
            "SequenceNumber": "7", "HealthState": "Warning",
            "TimeToLiveInMilliSeconds": "PT1.0000001S",
            "SourceUtcTimestamp": stamp, "LastModifiedUtcTimestamp": stamp,
            "IsExpired": False, "RemoveWhenExpired": True,
            "LastOkTransitionAt": absent, "LastWarningTransitionAt": stamp,
            "LastErrorTransitionAt": absent,
        }
        native_event = {
            "source_id": "owned", "property": "property", "description": "warning",
            "sequence_number": "7", "health_state": 2, "time_to_live_ticks": "10000001",
            "source_utc_timestamp": ticks, "last_modified_utc_timestamp": ticks,
            "is_expired": False, "remove_when_expired": True,
            "last_ok_transition_at": "0", "last_warning_transition_at": ticks,
            "last_error_transition_at": "0",
        }
        observed = {
            "Name": "N0020", "AggregatedHealthState": "Error", "HealthEvents": [observed_event],
            "UnhealthyEvaluations": [{"HealthEvaluation": {
                "Kind": "Event", "Description": "evaluation", "ConsiderWarningAsError": True,
                "AggregatedHealthState": "Error", "UnhealthyEvent": copy.deepcopy(observed_event),
            }}],
        }
        native = {
            "node_name": "N0020", "aggregated_health_state": 3, "health_events": [native_event],
            "unhealthy_evaluations": [{
                "kind": "Event", "description": "evaluation", "consider_warning_as_error": True,
                "aggregated_health_state": 3, "unhealthy_event": copy.deepcopy(native_event),
            }],
        }
        client_validation.health_against_http(native, observed, 10)
        for field, value in (
            ("health_state", True), ("time_to_live_ticks", "10000000"), ("sequence_number", "8"),
            ("is_expired", 0), ("last_error_transition_at", "1"),
            ("source_utc_timestamp", str(int(ticks) + 10_000)),
            ("last_modified_utc_timestamp", str(int(ticks) + 110_001)),
        ):
            broken = copy.deepcopy(native)
            broken["health_events"][0][field] = value
            with self.subTest(field=field), self.assertRaises(proof.ProofError):
                client_validation.health_against_http(broken, observed, 10)
        native["health_events"][0]["last_modified_utc_timestamp"] = str(int(ticks) + 100_000)
        client_validation.health_against_http(native, observed, 10)
        for event in (observed_event, observed["UnhealthyEvaluations"][0]["HealthEvaluation"]["UnhealthyEvent"]):
            event["TimeToLiveInMilliSeconds"] = "P10675199DT2H48M5.4775807S"
        for event in (native_event, native["unhealthy_evaluations"][0]["unhealthy_event"]):
            event["time_to_live_ticks"] = str(2**63 - 1)
        client_validation.health_against_http(native, observed, 10)

class BoundedParserTests(fixtures.ProjectFiles):
    def test_selected_content_digest_is_canonical_local_strict_and_bounded(self):
        path = self.root / "contents.json"
        selected = {"initial-1": 1, "planned-move-2": 2}
        spec = {"results": proof.DigestSpec(proof.PrefixSpec(("initial-", "planned-move-"), True))}
        for records in (selected, dict(reversed(list(selected.items())))):
            path.write_text(json.dumps({"results": {**records, "discarded": "x" * 1000}}))
            self.assertEqual(proof.read(path, proof.REPORT, spec), {"results": proof.content_digest(selected)})
        # A supplied hash is not an attestation; the parser computes over the
        # selected entries itself and cannot fabricate the missing identities.
        path.write_text(json.dumps({"results": proof.content_digest(selected)}))
        self.assertNotEqual(proof.read(path, proof.REPORT, spec)["results"], proof.content_digest(selected))
        for body in ('{"results":[]}', '{"results":{"discarded":{"x":1,"x":2}}}',
                     '{"results":{"initial-1":1,"initial-1":2}}'):
            path.write_text(body)
            with self.assertRaises(proof.ProofError):
                proof.read(path, proof.REPORT, spec)
        path.write_text(json.dumps({"results": {"initial-1": "x" * proof.SMALL}}))
        with self.assertRaises(proof.ProofError):
            proof.read(path, proof.REPORT, spec)

    def test_lost_reply_prefix_projection_retains_real_attempts_not_the_full_identity_ledger(self):
        path = self.root / "workload.json"
        lost = {"id": "lost-reply-6", "sequence": 106, "committed": True, "attempts": [
            {"outcome": "ambiguous_transport", "reply_intentionally_unread": True}]}
        discarded = {str(index): {"payload": "x" * 1000} for index in range(4096)}
        path.write_text(json.dumps({"identified_workload": {**discarded, "lost-reply-6": lost}}))
        projected = proof.read(path, proof.REPORT, {"identified_workload": data_validation.DATA_SPEC["identified_workload"]})
        self.assertEqual(projected, {"identified_workload": {"lost-reply-6": lost}})
        self.assertLess(len(proof.encode(projected)), 1024)
        path.write_text('{"identified_workload":{"discarded":{"id":1,"id":2},"lost-reply-6":{}}}')
        with self.assertRaises(proof.ProofError):
            proof.read(path, proof.REPORT, data_validation.DATA_SPEC)
        path.write_text('{"identified_workload":[]}')
        with self.assertRaises(proof.ProofError):
            proof.read(path, proof.REPORT, data_validation.DATA_SPEC)

    def test_scalars_crossing_stream_chunks_do_not_truncate_numeric_prefixes(self):
        path = self.root / "chunks.json"
        for token in ("1.25", "1.25e-3", "-12.0E+4", "true", "null", '"escaped\\\\\\"text"'):
            for split in range(1, len(token)):
                prefix = '{"value":'
                path.write_text(" " * (65536 - len(prefix) - split) + prefix + token + "}")
                with self.subTest(token=token, split=split):
                    self.assertEqual(proof.read(path), json.loads('{"value":' + token + "}"))

    def test_projection_discards_large_arrays_but_detects_nested_duplicates(self):
        path = self.root / "large.json"
        path.write_text('{"keep":{"passed":true},"discard":['
                        + ",".join('{"large":"' + "x" * 1000 + '"}' for _ in range(3000)) + "]}")
        self.assertEqual(proof.read(path, proof.REPORT, {"keep": True}), {"keep": {"passed": True}})
        path.write_text('{"keep":true,"discard":{"x":1,"x":2}}')
        with self.assertRaises(proof.ProofError):
            proof.read(path, proof.REPORT, {"keep": True})

    def test_bounds_symlink_nonregular_duplicates_nonfinite_and_bad_structure(self):
        with self.assertRaises(proof.ProofError):
            proof.Projection(io.StringIO('{"grow":"' + "x" * 100 + '"}'), limit=32).value(True)
        path = self.root / "proof.json"
        for value in ('{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}', '{"x":1}garbage',
                      '{"x":01}', '{"x":', '{"x":true,}', '[]'):
            path.write_text(value)
            with self.subTest(value=value), self.assertRaises((proof.ProofError, ValueError)):
                proof.read(path)
        path.write_text('{"x":"' + "a" * proof.SMALL + '"}')
        with self.assertRaises(proof.ProofError):
            proof.read(path)
        with self.assertRaises(proof.ProofError):
            proof.read(self.root)
        path.write_text("{}")
        link = self.root / "link.json"
        try:
            link.symlink_to(path)
        except OSError:
            self.skipTest("symlinks unavailable")
        with self.assertRaises(proof.ProofError):
            proof.read(link)
        oversize = self.root / "oversize.json"
        with oversize.open("wb") as file:
            file.truncate(proof.REPORT + 1)
        with self.assertRaises(proof.ProofError):
            proof.read(oversize, proof.REPORT)


if __name__ == "__main__":
    unittest.main()
