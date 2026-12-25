"""Partition-scoped onebox ownership, readiness, diagnostics and teardown."""

import os
from copy import copy
import re
import shutil
import sys
import time

from tests import suites
from tests.onebox.shared import ci, evidence, runtime

PHASES = ("validate", "create", "ready", "suites", "diagnostics", "destroy")


def validate_inputs(args):
    for path in (args.report_dir, args.config_dir, args.github_output):
        if path is not None:
            evidence.outside_bundle(path, args.prebuilt)
    for private in (args.config_dir, args.github_output):
        if private is not None:
            evidence.require(private != args.report_dir and args.report_dir not in private.parents,
                       "private config/output must be outside uploaded evidence")
    if args.config_dir is not None:
        evidence.require(not args.config_dir.exists(), "NEW private fixture config directory required")
    command = ["validate", "--route", args.partition, "--receipt", str(args.producer),
               "--bundle-tar", str(args.bundle_tar), "--bundle-dir", str(args.prebuilt),
               "--out", str(args.report_dir / "validated-input.json")]
    if args.archive is not None:
        command.extend(["--archive", str(args.archive)])
    evidence.require(ci.main(command) == 0, "partition input validation failed")
    return evidence.read(args.report_dir / "validated-input.json")


def diagnostics(args, owner):
    from scripts import linux_cluster_diagnostics

    with runtime.owned_cluster(args.name, owner) as cluster:
        cluster.resources(require_volumes=False)
        report = linux_cluster_diagnostics.collect(
            args.name, runtime.onebox_ctl.STATE_ROOT, project_prefix=cluster.project_prefix)
    with evidence.reserve(args.report_dir / "diagnostics.json", args.prebuilt) as output:
        evidence.write(output, report)
    evidence.require(report["errors"] == [], "owned onebox diagnostics failed")


def cleanup_owned(args, owner):
    return ci.main(["cleanup", "--name", args.name, "--owner", owner, "--route", args.partition,
                    "--producer", str(args.producer), "--report", str(args.report_dir / "cleanup.json")])


def run(selected, args, execute):
    evidence.require(re.fullmatch(r"[a-z][a-z0-9-]{0,39}", args.name) is not None, "allocation name")
    if args.owner is not None:
        evidence.binding(args.name, args.owner)
    for suite in selected.values():
        if suite["kind"] == "nextest":
            evidence.require(all(value is not None for value in (args.archive, args.config_dir, args.fixture_owner)),
                       "native-client archive, private config directory and fixture owner required")
    # Normalize before enforcing private/public path separation.
    for name in ("prebuilt", "bundle_tar", "producer", "archive", "report_dir", "config_dir", "github_output"):
        path = getattr(args, name)
        if path is not None:
            setattr(args, name, evidence.safe_path(path))
    scope = copy(args)
    evidence.outside_bundle(scope.report_dir, scope.prebuilt)
    scope.report_dir.mkdir(parents=True, exist_ok=False)
    reused, original = scope.owner is not None, scope.owner
    result = {
        "version": 1, "kind": "onebox-fixture", "route": args.partition, "status": "FAIL", "errors": [],
        "context": None, "producer_sha256": None, "allocation": None,
        "ownership": "reused" if reused else "none", "outcomes": dict.fromkeys(PHASES, "skipped"),
        "started_at": time.time(), "ready_at": None, "finished_at": None,
    }

    def failed(phase, error):
        result["outcomes"][phase] = "failure"
        detail = str(error) if isinstance(error, evidence.ProofError) else type(error).__name__
        message = phase + " failed: " + detail
        result["errors"].append(message)
        print("onebox fixture: " + message, file=sys.stderr)

    def allocated(owner):
        nonlocal original
        evidence.require(not reused and original is None and evidence.sha(owner, 32),
                   "immutable original creation capability")
        original, args.owner = owner, owner
        result["ownership"] = "created"
        result["allocation"] = evidence.binding(scope.name, owner)
        if scope.github_output is not None:
            runtime.onebox_ctl.ctl.publish_owner(scope.github_output, owner)

    try:
        phase = "validate"
        try:
            validated = validate_inputs(scope)
            result.update(context=validated["context"], producer_sha256=validated["producer_sha256"])
            result["outcomes"]["validate"] = "success"
            phase = "create"
            if reused:
                result["allocation"] = evidence.binding(scope.name, original)
                result["outcomes"]["create"] = "reused"
            else:
                returned = runtime.create_owned(scope.name, on_allocated=allocated)
                evidence.require(original is not None and returned == original, "create returned a different owner")
                result["outcomes"]["create"] = "success"
            phase = "ready"
            allocation = runtime.Allocation(scope.name, original)
            result["allocation"] = evidence.binding(scope.name, original, allocation.container_id)
            result["ready_at"] = time.time()
            result["outcomes"]["ready"] = "success"
            phase = "suites"
            evidence.require(execute(selected, args, suites.digest()) == 0, "partition suites failed")
            ci.check_suites(selected, scope, result["allocation"], result["ready_at"], time.time())
            result["outcomes"]["suites"] = "success"
        except (Exception, KeyboardInterrupt) as error:
            failed(phase, error)
        finally:
            if original is not None:
                if result["errors"] and (not reused or result["outcomes"]["validate"] == "success"):
                    try:
                        diagnostics(scope, original)
                        result["outcomes"]["diagnostics"] = "success"
                    except (Exception, KeyboardInterrupt) as error:
                        failed("diagnostics", error)
                if reused:
                    result["outcomes"]["destroy"] = "retained"
                else:
                    try:
                        evidence.require(cleanup_owned(scope, original) == 0, "original allocation cleanup failed")
                        cleanup = evidence.read(scope.report_dir / "cleanup.json")
                        resources = ci.validate_destroy(cleanup, successful=result["ready_at"] is not None)
                        if result["ready_at"] is not None:
                            evidence.require(resources["container"] == [result["allocation"]["container_id"]],
                                       "cleanup must remove the original container")
                        result["outcomes"]["destroy"] = "success"
                        if scope.github_output is not None:
                            with scope.github_output.open("a", encoding="utf-8") as github:
                                github.write("cleaned=true\n")
                                github.flush()
                                os.fsync(github.fileno())
                    except (Exception, KeyboardInterrupt) as error:
                        failed("destroy", error)
                        if result["outcomes"]["diagnostics"] == "skipped":
                            try:
                                diagnostics(scope, original)
                                result["outcomes"]["diagnostics"] = "success"
                            except (Exception, KeyboardInterrupt) as diagnostic_error:
                                failed("diagnostics", diagnostic_error)
            expected = {phase: "success" for phase in PHASES}
            expected["diagnostics"] = "skipped"
            if reused:
                expected.update(create="reused", destroy="retained")
            if not result["errors"] and result["outcomes"] == expected:
                result["status"] = "PASS"
            result["finished_at"] = time.time()
            if result["status"] != "PASS":
                with evidence.reserve(scope.report_dir / "fixture.json", scope.prebuilt) as output:
                    evidence.write(output, result)
    finally:
        if result["status"] == "PASS":
            shutil.rmtree(scope.report_dir)
    print("partition=" + scope.partition + " outcome=" + result["status"], flush=True)
    return 0 if result["status"] == "PASS" else 1
