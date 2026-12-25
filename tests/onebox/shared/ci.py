#!/usr/bin/env python3
"""Build-input verification and local onebox qualification checks.

This adapter does not create allocations or build inputs. Cleanup always uses
the caller's original capability, including when input validation has failed.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import time

from tests import suites
from tests.onebox import txn, txn_validation
from tests.onebox.client_runtime.client_validation import validate_native
from tests.onebox.client_runtime.runtime_validation import LEGACY_SPEC, validate_legacy
from tests.onebox.native_data.validation import DATA_SPEC, validate_data
from tests.onebox.shared import data, provenance, runtime
from tests.onebox.shared.evidence import (
    REPORT, SMALL, ProofError, binding, encode, exact, identity, interval, read, require, reserve,
    safe_path, same, text, true_fields, write,
)


ROUTES = tuple(suites.MANIFEST.partitions)


def legacy(args):
    current = provenance.context()
    built = provenance.producer(args.producer, current)
    bundle = data.load_bundle(safe_path(args.prebuilt))
    require(bundle.source_revision == current["source"]
            and bundle.manifest_sha256 == built["inputs"]["manifest"]["sha256"]
            and same(identity(bundle.directory / "legacy/build-info.json"), built["inputs"]["nested_manifest"]),
            "legacy outer/nested producer binding")
    original = binding(args.name, args.owner)
    require(same(provenance.context(), current), "source changed before legacy execution")
    allocation = runtime.Allocation(args.name, args.owner)
    result = {"version": 1, "kind": "legacy", "profile": "legacy", "status": "FAIL", "errors": [],
              "scenarios": {"legacy_full": {"status": "MISSING"}}}
    data.legacy_full(allocation, bundle, result)
    result.update(context=current, producer_sha256=identity(args.producer, SMALL)["sha256"],
                  allocation={**original, "container_id": allocation.container_id},
                  provenance=data.provenance(bundle))
    if result["errors"] == [] and result["scenarios"]["legacy_full"].get("status") == "PASS":
        try:
            validate_legacy(result, built)
            result["status"] = "PASS"
        except Exception:
            result["errors"].append("actual hardened legacy policy proof validation failed")
    return result


def transactional(args):
    current = provenance.context()
    built = provenance.producer(args.producer, current)
    receipt, inputs = provenance.txn_inputs(args.prebuilt, current["source"])
    require(all(same(built["inputs"][key], value) for key, value in inputs.items()),
            "transaction producer binding")
    require(same(provenance.context(), current), "source changed before transaction execution")
    allocation = runtime.Allocation(args.name, args.owner)
    raw = txn.execute(allocation, args.prebuilt, receipt)
    require(raw["status"] == "PASS" and raw["errors"] == [], "transaction execution failed")
    result = {"version": 1, "kind": "txn", "status": "PASS", "errors": [], "context": current,
              "allocation": binding(args.name, args.owner, allocation.container_id),
              "producer_sha256": identity(args.producer, SMALL)["sha256"],
              "manifest_sha256": inputs["txn_manifest"]["sha256"],
              "qualification": txn_validation.public_result(raw)}
    txn_validation.validate_txn(result, built)
    return result


def cleanup(args):
    errors, current = [], None
    original = binding(args.name, args.owner)
    started = time.time()
    try:
        current = provenance.context()
        provenance.producer(args.producer, current)
        producer_digest = identity(args.producer, SMALL)["sha256"]
    except Exception:
        errors.append("producer/context validation failed")
        producer_digest = None
    try:
        destroyed = runtime.destroy_owned(args.name, args.owner)
    except (Exception, KeyboardInterrupt) as error:
        errors.append("original-capability destroy failed: " + type(error).__name__)
        destroyed = None
    result = {"context": current, "producer_sha256": producer_digest, "route": args.route,
              "allocation": original, "destroy": destroyed, "started_at": started,
              "finished_at": time.time(), "errors": errors}
    if destroyed is not None:
        try:
            validate_destroy(result, successful=False)
        except Exception:
            errors.append("independent original absence proof invalid")
    return result


def validate_destroy(value, successful=True):
    destroy = value.get("destroy")
    exact(destroy, {"name", "phase", "data_deleted", "independent_absence", "absence_verified"},
          "original destroy receipt schema")
    require(destroy["name"] == value["allocation"]["name"] and destroy["phase"] == "destroyed",
            "original allocation destruction identity/phase")
    true_fields(destroy, ("data_deleted", "absence_verified"))
    inventories = destroy["independent_absence"]
    exact(inventories, {"container", "volume", "network"}, "original absence inventory")
    for kind, entries in inventories.items():
        require(type(entries) is list and all(text(entry) for entry in entries)
                and len(entries) == len(set(entries)) and len(entries) <= 4,
                "original resource identity inventory")
        if successful:
            require(len(entries) == 1, "successful worker requires one original resource per kind")
    if successful:
        require(inventories["volume"] == ["sf-onebox-" + value["allocation"]["name"] + "_data"],
                "original volume/allocation binding")
    interval(value)
    return inventories


def check_suites(selected, args, allocation, started_at, finished_at):
    current = provenance.context()
    built = provenance.producer(args.producer, current)
    producer_digest = identity(args.producer, SMALL)["sha256"]
    for name, suite in selected.items():
        kind = suite["kind"]
        if kind == "nextest":
            reports = {Path(file).name: read(args.report_dir / file, REPORT) for file in suite["reports"]}
            _, timing = validate_native(reports, built["inputs"]["native_archive"]["sha256"],
                                        allocation, args.fixture_owner)
        else:
            if kind == "data":
                report = read(args.report_dir / suite["report"], REPORT, DATA_SPEC)
                summary = validate_data(report, suite["profile"], built)
            elif kind in ("legacy", "txn"):
                report = read(args.report_dir / suite["report"], REPORT, LEGACY_SPEC if kind == "legacy" else True)
                require(report.get("status") == "PASS" and same(report.get("context"), current)
                        and report.get("producer_sha256") == producer_digest, f"{kind} input binding")
                summary = (validate_legacy(report, built) if kind == "legacy"
                           else txn_validation.validate_txn(report, built))
            else:
                raise ProofError("unsupported onebox suite kind")
            require(same(summary["allocation"], allocation), "suite original allocation binding")
            timing = summary["timing"]
        windows = [timing] if type(timing) is list else timing.values()
        require(all(started_at <= start <= end <= finished_at for start, end in windows),
                "suite observations must belong to this execution")
        print("suite=" + name + " validation=success", flush=True)


COMMANDS = {
    "produce": provenance.produce,
    "verify-artifact": provenance.verify_artifact,
    "validate": provenance.validate,
    "legacy": legacy,
    "txn": transactional,
    "cleanup": cleanup,
}


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    commands = result.add_subparsers(dest="command", required=True)
    for command in COMMANDS:
        sub = commands.add_parser(command)
        if command in ("produce", "validate"):
            sub.add_argument("--bundle-tar", required=True, type=Path)
            sub.add_argument("--bundle-dir", required=True, type=Path)
            sub.add_argument("--archive", required=command == "produce", type=Path)
        if command == "produce":
            sub.add_argument("--standalone-bundle", required=True, type=Path)
        if command == "verify-artifact":
            sub.add_argument("--input", required=True, choices=("native_archive", "standalone_bundle"))
            sub.add_argument("--file", required=True, type=Path)
        if command == "validate":
            sub.add_argument("--receipt", required=True, type=Path)
        if command in ("verify-artifact", "legacy", "txn", "cleanup"):
            sub.add_argument("--producer", required=True, type=Path)
        if command in ("legacy", "txn", "cleanup"):
            sub.add_argument("--name", required=True)
            sub.add_argument("--owner", required=True)
            sub.add_argument("--report", required=True, type=Path)
        else:
            sub.add_argument("--out", required=True, type=Path)
        if command in ("validate", "cleanup"):
            sub.add_argument("--route", choices=ROUTES, required=True)
        if command in ("legacy", "txn"):
            sub.add_argument("--prebuilt", required=True, type=Path)
    return result


def main(argv=None):
    args = parser().parse_args(argv)
    kind = {"produce": "producer", "validate": "validated-input"}.get(args.command, args.command)
    result = {"version": 1, "kind": kind, "status": "FAIL", "errors": []}
    destination = args.report if args.command in ("legacy", "txn", "cleanup") else args.out
    file, reservation_error = None, False
    try:
        file = reserve(destination, getattr(args, "prebuilt", getattr(args, "bundle_dir", None)))
    except Exception:
        reservation_error = True
        result["errors"].append("NEW output reservation failed")
    try:
        if not reservation_error or args.command == "cleanup":
            value = COMMANDS[args.command](args)
            result.update(value)
            result["status"] = "FAIL" if result["errors"] or reservation_error else "PASS"
    except (Exception, KeyboardInterrupt) as error:
        result["errors"].append(str(error) if isinstance(error, ProofError)
                                else "proof operation failed: " + type(error).__name__)
    if reservation_error:
        result["status"] = "FAIL"
        if "NEW output reservation failed" not in result["errors"]:
            result["errors"].append("NEW output reservation failed")
    if file is not None:
        try:
            write(file, result, REPORT if args.command == "legacy" else SMALL)
        except Exception:
            result["status"] = "FAIL"
            result["errors"] = ["evidence publication failed"]
        finally:
            file.close()
    # Never print report bodies, raw errors, owner capabilities or runtime logs.
    print(encode({"kind": kind, "status": result["status"],
                  "errors": [] if result["status"] == "PASS" else ["qualification proof failed"]}))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
