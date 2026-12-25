"""Reject incomplete or contradictory transaction observations before recording success."""

import copy
import json
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from tests.onebox import txn
from tests.onebox.shared import bundle, deployment, polling, runtime
from tests.onebox.shared.commands import CommandError
from tests.offline.onebox.native_data.test_fube_data_test import DYNAMIC, executable, observation


class TransactionBundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.args = SimpleNamespace(name="owned", owner_file=self.root / "owner", report=self.root / "report",
                                    bundle=self.root / "bundle")
        self.args.owner_file.write_text("a" * 32)
        shutil.copytree(txn.PKG, self.args.bundle / "pkg")
        shutil.copyfile(txn.PKG.parent / "launch.py", self.args.bundle / "launch.py")
        for name in (txn.APP, txn.OBSERVER):
            binary = self.args.bundle / name
            binary.write_bytes(executable(name))
            binary.chmod(0o755)
        self.metadata = {"head": "b" * 40, "dirty": False, "source_sha256": "c" * 64,
                         "graph": "rust-txn-app v0.1.0\n fube-txn v0.1.0",
                         "sha256": {name: runtime.digest(self.args.bundle / name) for name in txn.FILES}}
        self.manifest = self.args.bundle / "receipt.json"
        self.manifest.write_text(json.dumps(self.metadata))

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

    def test_consumer_checks_both_native_free_executables_without_rebuilding(self):
        with patch.object(runtime, "run", side_effect=AssertionError("no build fallback")), \
             patch.object(bundle, "run", side_effect=[DYNAMIC, DYNAMIC + "libFabricClient.so"]) as readelf, \
             patch.object(runtime, "Allocation") as allocation:
            with self.assertRaisesRegex(RuntimeError, "native-free ELF"):
                txn.qualify(self.args)
            self.assertEqual([call.args for call in readelf.call_args_list],
                             [("readelf", "-d", str(self.args.bundle / name)) for name in (txn.APP, txn.OBSERVER)])
            allocation.assert_not_called()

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
