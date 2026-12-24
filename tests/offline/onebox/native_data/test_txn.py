"""Reject incomplete or contradictory A2 observations before recording success."""

import copy
import unittest

from tests.onebox import txn
from tests.offline.onebox.native_data.test_fube_data_test import observation


class TransactionEvidenceTests(unittest.TestCase):
    def test_all_replicas_must_match_the_callers_commit_not_just_each_other(self):
        value = observation(False)
        for replica in value["replicas"]:
            replica["deployed"]["service_type_name"] = "RustTxnType"
            replica["rpc"].update(profile="fube-txn-v2", readable=True, tail=12,
                                  service=value["service"],
                                  settings={"provider_operations": 1, "memory_bytes": 8 * 1024 * 1024,
                                            "checkpoint_mb": 1, "min_log_mb": 1},
                                  writable=replica["role"] == "Primary",
                                  provider={"id": 8, "markers": {"1": [7, 10], "2": [8, 10]}})
        value["primary"]["rpc"] = copy.deepcopy(value["replicas"][0]["rpc"])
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
