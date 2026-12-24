"""Reject incomplete or contradictory transaction observations before recording success."""

import copy
import unittest

from tests.onebox import txn
from tests.offline.onebox.native_data.test_fube_data_test import observation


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
