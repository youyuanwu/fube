"""Reject incomplete or contradictory transaction observations before recording success."""

import copy
import fcntl
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from tests.onebox import txn
from tests.onebox.shared import bundle, deployment, polling, runtime
from tests.onebox.shared.commands import CommandError
from tests.offline.onebox.native_data.test_fube_data_test import DYNAMIC, executable, observation


def make_bundle(directory, head):
    shutil.copytree(txn.PKG, directory / "pkg")
    shutil.copyfile(txn.PKG.parent / "launch.py", directory / "launch.py")
    for name in (txn.APP, txn.OBSERVER):
        binary = directory / name
        binary.write_bytes(executable("txn-" + name))
        binary.chmod(0o755)
    metadata = {"head": head, "dirty": False, "source_sha256": "c" * 64,
                "graph": "rust-txn-app v0.1.0\n fube-txn v0.1.0",
                "sha256": {name: runtime.digest(directory / name) for name in txn.FILES}}
    (directory / "receipt.json").write_text(json.dumps(metadata))
    return metadata


def workload_result(build, start):
    """Model a complete transaction execution for the independent CI receipt tests."""
    application = "fabric:/Owned"
    service = application + "/Transactions"
    stages, calls, markers = {}, [], {}
    processes, actions = [], []
    nodes = [1, 2, 3]

    def observe(label, epoch, tail, unlocks, pending=None):
        replicas = []
        for index, node in enumerate(nodes):
            role = "Primary" if not index else "ActiveSecondary"
            address = f"http://127.0.0.1:{2000 + node}/txn/{node}/service"
            rpc = {"profile": "fube-txn-v2", "service": service, "partition": "partition",
                   "node": str(node), "replica": node, "role": role, "host": f"host-{node}", "pid": 100 + node,
                   "service_address": address, "readable": True, "writable": not index, "pending": pending,
                   "settings": {"provider_operations": 1, "memory_bytes": 8 * 1024 * 1024,
                                "checkpoint_mb": 1, "min_log_mb": 1},
                   "epoch": [1, epoch << 32], "stable": tail - 2 if pending else tail, "tail": tail,
                   "provider": {"id": 7, "markers": copy.deepcopy(markers), "unlocks": unlocks,
                                "checkpoints": 2, "copies": int(node >= 5), "streams": int(label == "held_copy")}}
            replicas.append({"node": str(node), "replica": node, "role": role, "status": "Ready",
                             "address": address, "rpc": rpc, "service_http_status": 503 if index else 200,
                             "deployed": {"service_type_name": "RustTxnType", "host_process_id": rpc["pid"]}})
        stages[label] = {"observer": "fube-client", "service": service, "partition": "partition",
                         "native_partition": {"target": 3, "minimum": 2, "status": "Ready",
                                              "epoch": {"data_loss": 1, "configuration": epoch << 32}},
                         "replicas": replicas, "primary": {"resolver": "fube-client", "endpoint": replicas[0]["address"],
                                                          "native_pid": replicas[0]["rpc"]["pid"],
                                                          "rpc": copy.deepcopy(replicas[0]["rpc"])}}
        if label in ("deployment", "replacement_copy", "post_failover"):
            for r in replicas[1:] if label == "replacement_copy" else replicas:
                rpc = r["rpc"]
                captured = {"pid": rpc["pid"], "host": rpc["host"], "start_ticks": 1000 + rpc["pid"],
                            "action": "inspect", "classification": "native-free",
                            "executable_sha256": build["sha256"][txn.APP], "launcher_sha256": build["sha256"]["launch.py"],
                            "native_libraries": dict.fromkeys(("fabricruntime", "fabriccommon", "fabricclient"), False)}
                processes.append({"native_pid": rpc["pid"], "host": rpc["host"], "node": r["node"],
                                  "application": application, "kind": "rust", "engine_name": txn.APP,
                                  "launcher_name": "launch.py", "engine_sha256": captured["executable_sha256"],
                                  "launcher_sha256": captured["launcher_sha256"], "captured": captured})
        return replicas

    def call(action, reply, *writes):
        calls.append({"action": action, "reply": reply, "time": start + 0.5,
                      "endpoint": stages[next(reversed(stages))]["primary"]["endpoint"],
                      "outcome": "committed" if writes else "accepted"})
        for key, lsn in writes:
            markers[str(key)] = [lsn, reply["commit"]]

    observe("deployment", 2, 2, 0)
    call("register", {"commit": 3, "transaction": 1})
    call("write/1", {"commit": 5, "transaction": 2}, (1, 5))
    call("begin/2", {"pending": 3, "tail": 8})
    call("write/4", {"commit": 10, "transaction": 4}, (4, 10))
    call("commit", {"commit": 12, "transaction": 3}, (2, 7), (3, 8))
    observe("interleaved", 2, 14, 4)
    nodes[:] = [2, 1, 3]
    observe("no_write_promotion", 3, 15, 4)
    for key in range(5, 21):
        call(f"large/{key}", {"transaction": key, "commit": key + 12}, (key, key + 12))
    observe("pressure", 3, 48, 20)
    call("hold-copy", {"command": "hold-copy"})
    nodes[-1] = 4
    destination = observe("held_copy", 3, 48, 20)[-1]
    destination.update(status="InBuild", role="IdleSecondary")
    idle = destination["rpc"]
    idle.update(readable=False, writable=False, role="IdleSecondary")
    call("release-copy", {"command": "release-copy"})
    nodes[-1] = 5
    observe("replacement_copy", 3, 48, 20)
    for action in ("pause", "resume"):
        for item in processes[3:5]:
            actions.append({"action": action, "pid": item["native_pid"], "start_ticks": item["captured"]["start_ticks"]})
    call("write/210", {"transaction": 21, "commit": 50}, (210, 50))
    observe("quorum_restored", 3, 51, 21)
    held = copy.deepcopy(stages["quorum_restored"]["primary"]["rpc"])
    held["stable"], held["provider"]["unlocks"] = 49, 20
    call("begin/220", {"pending": 22, "tail": 53})
    observe("pending", 3, 53, 21, 22)
    nodes[:] = [5, 1, 6]
    observe("pending_failover", 4, 56, 21)
    call("write/222", {"transaction": 23, "commit": 59}, (222, 59))
    observe("post_failover", 4, 60, 22)
    return {"application": application, "container": "original-cid", "started": start, "finished": start + 1,
            "status": "PASS", "errors": [], "sf_version": "11.8.121.4", "observations": stages, "calls": calls,
            "move": {"request": "MovePrimary", "partition": "partition", "target": "2", "constraints": "enforced",
                     "native_request_completed": True},
            "access_loss": {"outcome": "not-writable", "http_status": 503,
                            "endpoint": stages["interleaved"]["primary"]["endpoint"]},
            "held_destination": {"rpc": idle, "deployed": {"partition_id": "partition", "replica_id": 4,
                                                         "host_process_id": idle["pid"], "address": idle["service_address"]}},
            "processes": processes, "quorum_actions": actions, "without_quorum": held,
            "pending_without_quorum_seconds": 0.5, "harness_sha256": bundle.digest(Path(txn.__file__)),
            **bundle.script_digests(bundle.SHARED_SCRIPTS), "build": build, "deployment_outcomes": {"create": "accepted"},
            "original_application_identity": {"native_application_id": "Owned_App1", "creation_capability": "private"},
            "deployment_versions": {"1.0": {"outcomes": {"provision": "accepted"},
                                             "original_type": {"native_generation": [1, 2, 3]}}},
            "cleanup": {"safe_owner_cleanup": True, "independent_absence": {
                "application": True, "types": {"1.0": True}, "uploads": {"1.0": True}},
                "image_store_uploads": {"1.0": {"path": "upload", "absence_verified": True,
                                                "native_response": {"status": 404, "body": None}}}}}


class TransactionBundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.args = SimpleNamespace(name="owned", owner_file=self.root / "owner", report=self.root / "report",
                                    bundle=self.root / "bundle", workload=txn.Workload)
        self.args.owner_file.write_text("a" * 32)
        self.metadata = make_bundle(self.args.bundle, "b" * 40)
        self.manifest = self.args.bundle / "receipt.json"

    def test_invalid_receipt_or_extra_file_rejected_before_allocation(self):
        for case in ({"head": "dirty"}, {"dirty": 0}, {"source_sha256": "bad"},
                     {"graph": "fube-txn v1\n mssf-core"},
                     {"graph": 'fube-txn v1\n fube-data feature "qualification"'},
                     {"extra": True}, {"sha256": {**self.metadata["sha256"], "extra": "d" * 64}}):
            with self.subTest(case=case), patch.object(runtime, "Allocation") as allocation:
                self.manifest.write_text(json.dumps(self.metadata | case))
                with self.assertRaises(RuntimeError):
                    txn.qualify(self.args)
                allocation.assert_not_called()
        self.manifest.write_text(json.dumps(self.metadata))
        (self.args.bundle / "unlisted").touch()
        with patch.object(runtime, "Allocation") as allocation, self.assertRaises(RuntimeError):
            txn.qualify(self.args)
        allocation.assert_not_called()

    def test_matching_hash_does_not_authorize_a_symlinked_observer(self):
        binary = self.args.bundle / txn.OBSERVER
        moved = binary.rename(self.root / "observer")
        binary.symlink_to(moved)
        with patch.object(runtime, "Allocation") as allocation, self.assertRaises(RuntimeError):
            txn.qualify(self.args)
        allocation.assert_not_called()

    def test_store_restart_requires_tstore_and_changes_only_the_deployment_copy(self):
        with patch.object(bundle, "run", return_value=DYNAMIC), patch.object(runtime, "Allocation") as allocation:
            for scenario in (txn.StoreRestart, txn.StoreSwap, txn.StoreFailover):
                self.args.workload = scenario
                with self.assertRaisesRegex(RuntimeError, "TStore bundle"):
                    txn.qualify(self.args)
            allocation.assert_not_called()
        result = {"build": self.metadata, "type_name": "OwnedType"}
        for scenario in (txn.Workload, txn.StoreRestart, txn.StoreSwap, txn.StoreFailover):
            folder = txn.package(self.args.bundle, self.root / scenario.__name__, result,
                                 persisted=scenario.persisted, gate_relaunch=scenario.gate_relaunch)
            manifest = folder / "RustRuntimeService/ServiceManifest.xml"
            self.assertIn(f'HasPersistedState="{str(scenario.persisted).lower()}"', manifest.read_text())
            self.assertEqual("--gate-relaunch" in manifest.read_text(), scenario is txn.StoreFailover)
            self.assertEqual("ReplicaRestartWaitDurationSeconds" in (folder / "ApplicationManifest.xml").read_text(),
                             scenario is txn.StoreFailover)
        self.assertEqual(self.metadata["sha256"], {name: runtime.digest(self.args.bundle / name) for name in txn.FILES})

    def test_consumer_checks_both_native_free_executables_without_rebuilding(self):
        with patch.object(runtime, "run", side_effect=AssertionError("no build fallback")), \
             patch.object(bundle, "run", side_effect=[DYNAMIC, DYNAMIC + "libFabricClient.so"]) as readelf, \
             patch.object(runtime, "Allocation") as allocation:
            with self.assertRaisesRegex(RuntimeError, "native-free ELF"):
                txn.qualify(self.args)
            self.assertEqual([call.args for call in readelf.call_args_list],
                             [("readelf", "-d", str(self.args.bundle / name)) for name in (txn.APP, txn.OBSERVER)])
            allocation.assert_not_called()

    def test_failover_gate_releases_original_launcher_on_interruption(self):
        launcher = self.args.bundle / "launch.py"
        expected = {"native_entry_point": str(launcher), "launcher_sha256": runtime.digest(launcher)}
        popen = subprocess.Popen

        def local(command, **kwargs):
            return popen([sys.executable, *command[command.index("-c"):]], **kwargs)

        with patch.object(txn.subprocess, "Popen", side_effect=local), launcher.open("rb") as probe:
            with self.assertRaisesRegex(RuntimeError, "failed observation"):
                with txn.hold_relaunch(MagicMock(), expected):
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    raise RuntimeError("failed observation")
            fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)

    def test_source_change_during_packaging_withdraws_receipt(self):
        output = self.root / "new-bundle"
        def source():
            return {"head": "a" * 40 if (output / "receipt.json").exists() else "b" * 40,
                    "dirty": False, "source_sha256": "c" * 64}

        messages = "\n".join(json.dumps({"executable": str(self.args.bundle / name), "target": {"name": name}})
                             for name in (txn.OBSERVER, txn.APP))
        with patch.object(txn, "source", side_effect=source), \
             patch.object(runtime, "run", side_effect=[self.metadata["graph"], messages]), \
             patch.object(bundle, "run", return_value=DYNAMIC):
            with self.assertRaisesRegex(RuntimeError, "source changed"):
                txn.build(output)
        self.assertFalse((output / "receipt.json").exists())

    def test_lost_create_response_cannot_authorize_cleanup_by_name(self):
        allocation = MagicMock(owner="a" * 32, container_id="cid")
        allocation.name = "owned"
        allocation.verify.return_value = "cid"
        upload = deployment.UploadOwnership("/var/lib/sf-node/fube-data-" + "c" * 32,
                                            "cid", (1, 2), (1, 3), (1, 4), "d" * 64)

        def sf(*args, **kwargs):
            if args[:2] == ("application", "create"):
                raise TimeoutError("lost create response")
            return '{"items":[]}'

        allocation.sf.side_effect = sf
        args = self.args
        with patch.object(bundle, "run", return_value=DYNAMIC):
            with patch.object(runtime, "Allocation", return_value=allocation), \
                 patch.object(deployment, "reserve_upload", return_value=upload), \
                 patch.object(deployment, "check_upload") as check, \
                 patch.object(deployment, "transfer_upload", return_value={}), \
                 patch.object(deployment, "verify_image_store_upload_absent", return_value={}), \
                 patch.object(deployment, "native_type_generation", return_value=None), \
                 patch.object(deployment, "native_type_identity", side_effect=lambda _, expected, **kw:
                              deployment.replace(expected, native_generation=(1, 2, 3))), \
                 self.assertRaisesRegex(TimeoutError, "lost create response"):
                txn.qualify(args)
            report = json.loads(args.report.read_text())
            self.assertEqual(report["status"], "FAIL")
            self.assertEqual(report["deployment_outcomes"]["create"], "ambiguous")
            self.assertIsNone(report["cleanup"]["retained_for_recovery"]["original_native_application_id"])
            self.assertFalse(any(call.args[:2] in {("application", "delete"), ("application", "unprovision")}
                                 for call in allocation.sf.call_args_list))
            check.assert_called_with(allocation, upload, "remove")
            self.assertEqual(self.metadata["sha256"], {name: runtime.digest(args.bundle / name) for name in txn.FILES})


class TransactionEvidenceTests(unittest.TestCase):

    def snapshot(self):
        value = observation(False)
        for replica in value["replicas"]:
            replica["deployed"]["service_type_name"] = "RustTxnType"
            replica["rpc"].update(profile="fube-txn-v2", readable=True, tail=12, stable=11,
                                  epoch=[1, (2 << 32) + 3],
                                  service=value["service"],
                                  settings={"provider_operations": 1, "memory_bytes": 8 * 1024 * 1024,
                                            "checkpoint_mb": 1, "min_log_mb": 1},
                                  writable=replica["role"] == "Primary",
                                  provider={"id": 8, "unlocks": 2, "markers": {"1": [7, 10], "2": [8, 10]}})
        value["primary"]["rpc"] = copy.deepcopy(value["replicas"][0]["rpc"])
        return value

    def test_all_replicas_must_match_the_callers_commit_not_just_each_other(self):
        value = self.snapshot()
        commits = {"1": 10, "2": 10}
        txn.validate(value, value["service"], commits)
        with self.assertRaises(RuntimeError):
            txn.validate(value, value["service"], {"1": 11, "2": 11})
        for change in ({"writable": True}, {"profile": "fube-data-v1"}, {"tail": 9},
                       {"provider": {"id": 8, "markers": {"1": [7, 10]}}},
                       {"provider": {"id": 8, "markers": {"1": [7, 10], "2": [9, 10]}}}):
            invalid = copy.deepcopy(value)
            invalid["replicas"][1]["rpc"].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                txn.validate(invalid, value["service"], commits)

    def store_snapshot(self):
        before = self.snapshot()
        commits = {"1": 7, "2": 10}
        for replica in before["replicas"]:
            rpc = replica["rpc"]
            rpc["settings"].pop("memory_bytes")
            rpc["settings"]["storage"] = "ktl"
            rpc["provider"] = {"open": "New", "id": 8, "rows": commits}
        before["primary"]["rpc"] = copy.deepcopy(before["replicas"][0]["rpc"])
        return before, commits

    def test_store_restart_requires_same_replica_new_process_and_exact_recovery_prefix(self):
        before, commits = self.store_snapshot()
        victim = before["replicas"][1]
        after = copy.deepcopy(before)
        restarted = after["replicas"][1]
        restarted["rpc"].update(pid=321, host="replacement-host", incarnation=2001)
        restarted["deployed"]["host_process_id"] = 321
        restarted["rpc"]["provider"].update(open="Existing", rebuilds=1, rebuilt={"1": 7}, replayed={"2": 10})
        txn.StoreRestart.validate(after, before["service"], commits)
        self.assertIs(txn.StoreRestart.reopened(before, victim, after, commits), restarted)
        for change in ({"open": "New"}, {"rebuilds": 2}, {"rebuilt": {}}, {"replayed": {}},
                       {"rebuilt": {"1": 7, "2": 10}}, {"replayed": {"2": 11}},
                       {"rebuilt": {"2": 10}, "replayed": {"1": 7}}):
            invalid = copy.deepcopy(after)
            invalid["replicas"][1]["rpc"]["provider"].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                txn.StoreRestart.reopened(before, victim, invalid, commits)
        changed = copy.deepcopy(after)
        changed["replicas"][2]["rpc"]["pid"] += 1
        with self.assertRaisesRegex(RuntimeError, "surviving replicas"):
            txn.StoreRestart.reopened(before, victim, changed, commits)
        restarted["replica"] += 100
        with self.assertRaisesRegex(RuntimeError, "original persisted secondary"):
            txn.StoreRestart.reopened(before, victim, after, commits)

    def test_store_swap_requires_live_demotion_without_rebuild_or_data_loss(self):
        before = self.snapshot()
        for replica in before["replicas"]:
            replica["rpc"]["provider"] = {"id": 8, "open": "New", "rows": {"1": 7}, "rebuilds": 1}
        before["primary"]["rpc"] = copy.deepcopy(before["replicas"][0]["rpc"])
        moved = copy.deepcopy(before)
        old, new = moved["replicas"][:2]
        old.update(role="ActiveSecondary", service_http_status=503)
        old["rpc"].update(role="ActiveSecondary", writable=False)
        new.update(role="Primary", service_http_status=200)
        new["rpc"].update(role="Primary", writable=True, stable=13, tail=13, epoch=[1, 3 << 32])
        moved["native_partition"]["epoch"]["configuration"] = 3 << 32
        moved["primary"].update(endpoint=new["address"], native_pid=new["rpc"]["pid"], rpc=new["rpc"])
        self.assertIs(txn.StoreSwap.demoted(before, moved), old)
        for reason, change in (
            ("replacement", lambda v: v["replicas"][2]["rpc"].update(pid=900)),
            ("rebuild", lambda v: v["replicas"][0]["rpc"]["provider"].update(rebuilds=2)),
            ("writable", lambda v: v["replicas"][0]["rpc"].update(writable=True)),
            ("data loss", lambda v: v["native_partition"]["epoch"].update(data_loss=2)),
            ("same epoch", lambda v: v["native_partition"]["epoch"].update(configuration=2 << 32)),
            ("no barrier", lambda v: v["primary"]["rpc"].update(stable=12)),
        ):
            invalid = copy.deepcopy(moved)
            change(invalid)
            with self.subTest(reason=reason), self.assertRaises(RuntimeError):
                txn.StoreSwap.demoted(before, invalid)

    def test_store_failover_requires_original_survivors_while_old_primary_is_down(self):
        before, commits = self.store_snapshot()
        victim = before["replicas"][0]
        elected = copy.deepcopy(before)
        old, new, peer = elected["replicas"]
        old.update(status="Down", role="None", address="")
        del old["rpc"]
        new.update(role="Primary", service_http_status=200)
        new["rpc"].update(role="Primary", writable=True, stable=13, tail=13, epoch=[1, 3 << 32])
        elected["native_partition"]["epoch"]["configuration"] = 3 << 32
        elected["primary"].update(endpoint=new["address"], native_pid=new["rpc"]["pid"], rpc=new["rpc"])

        def check(value):
            txn.StoreFailover.validate(value, before["service"], commits, down=victim)
            txn.StoreFailover.promoted(before, victim, value)

        check(elected)
        with self.assertRaises(polling.NotReady):
            txn.StoreRestart.validate(elected, before["service"], commits)
        for reason, change in (
            ("already up", lambda v: v["replicas"][0].update(status="Standby")),
            ("replacement", lambda v: v["replicas"][0].update(replica=99)),
            ("peer restarted", lambda v: v["replicas"][2]["rpc"].update(host="different")),
            ("data loss", lambda v: v["native_partition"]["epoch"].update(data_loss=2)),
            ("no stability", lambda v: v["primary"]["rpc"].update(stable=12)),
        ):
            invalid = copy.deepcopy(elected)
            change(invalid)
            with self.subTest(reason=reason), self.assertRaises(RuntimeError):
                check(invalid)
        commits["3"] = 14
        new["rpc"]["provider"]["rows"] = commits.copy()
        new["rpc"].update(stable=14, tail=15)
        with self.assertRaises(polling.NotReady):
            check(elected)
        peer["rpc"]["provider"]["rows"] = commits.copy()
        peer["rpc"]["tail"] = 15
        check(elected)

    def test_wait_retries_lag_but_does_not_hide_changed_apply_history(self):
        initial = self.snapshot()
        workload = txn.Workload(None, Path("bundle"), {
            "application": initial["service"].rsplit("/", 1)[0], "observations": {}})
        workload.service = initial["service"]
        workload.commits = {"1": 10, "2": 10}
        lagging = copy.deepcopy(initial)
        del lagging["replicas"][1]["rpc"]["provider"]["markers"]["2"]
        changed = copy.deepcopy(initial)
        changed["replicas"][1]["rpc"]["provider"]["markers"]["2"] = [9, 10]
        with patch.object(polling.time, "sleep") as sleep, \
             patch.object(workload, "snapshot", side_effect=[CommandError("not connected"), lagging, changed, initial]):
            with self.assertRaisesRegex(RuntimeError, "Apply traces differ"):
                workload.wait("convergence")
            self.assertEqual(sleep.call_count, 2)
            self.assertNotIn("convergence", workload.result["observations"])

    def test_poll_rejects_an_observation_that_finishes_past_the_deadline(self):
        with patch.object(polling.time, "monotonic", side_effect=[0, 0, 6]):
            with self.assertRaisesRegex(RuntimeError, "after deadline"):
                polling.wait_condition(lambda: True, "held Apply", 5)

    def test_matching_replicas_still_have_to_preserve_transaction_boundaries(self):
        for markers in ({"1": [7, 8]}, {"1": [7, 10], "2": [10, 10]},
                        {"1": [7, 10], "2": [7, 10]}):
            value = self.snapshot()
            for rpc in [value["primary"]["rpc"], *(r["rpc"] for r in value["replicas"])]:
                rpc["provider"]["markers"] = markers
            with self.subTest(markers=markers), self.assertRaises(RuntimeError):
                txn.validate(value, value["service"], {key: pair[1] for key, pair in markers.items()})

    def test_primary_cannot_unlock_an_applied_marker_before_quorum(self):
        before = self.snapshot()["primary"]["rpc"]
        held = copy.deepcopy(before)
        held["tail"] = 14
        held["provider"]["markers"]["210"] = [13, 13]
        txn.validate_held_apply(before, held)
        held["provider"]["unlocks"] += 1
        with self.assertRaises(RuntimeError):
            txn.validate_held_apply(before, held)

    def test_role_change_cannot_replace_the_provider_or_rewrite_earlier_apply_lsns(self):
        value = self.snapshot()
        commits = {"1": 10, "2": 10}
        previous = copy.deepcopy(value["primary"]["rpc"]["provider"])
        for change in ({"id": 9}, {"markers": {"1": [6, 10], "2": [8, 10]}}):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                txn.validate(value, value["service"], commits, previous | change)
