"""Bind immutable bundle and archive inputs to the selected CI checkout and producer."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import stat
import subprocess
import tarfile
import time

from tests import ROOT, suites
from tests.onebox import txn
from tests.onebox.shared import data, runtime
from tests.onebox.shared.evidence import (
    INPUT, SMALL, exact, identity, integer, number, read, regular, require, safe_path, same, sha, text,
)


def git(*args):
    result = subprocess.run(["git", *args], cwd=ROOT, text=True, capture_output=True,
                            timeout=30, check=True)
    require(len(result.stdout) <= SMALL, "git evidence byte bound")
    return result.stdout.strip()


def context():
    require(not git("status", "--porcelain", "--untracked-files=normal"), "checkout must be clean")
    source, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    checkout = os.environ.get("GITHUB_SHA")
    head = os.environ.get("FUBE_CI_HEAD") or checkout
    merge = os.environ.get("FUBE_CI_MERGE") or None
    run, attempt = os.environ.get("GITHUB_RUN_ID"), os.environ.get("GITHUB_RUN_ATTEMPT")
    require(all(sha(value, 40) for value in (source, tree, checkout, head))
            and source == checkout, "actual checkout/source SHA mismatch")
    require(merge is None or (sha(merge, 40) and merge == checkout), "merge must be actual checkout")
    require(type(run) is str and re.fullmatch(r"[1-9][0-9]{0,19}", run)
            and type(attempt) is str and re.fullmatch(r"[1-9][0-9]{0,9}", attempt),
            "positive current run and attempt required")
    if os.environ.get("FUBE_CI_RUN_ID"):
        require(os.environ["FUBE_CI_RUN_ID"] == run, "CI run labels disagree")
    return {"source": source, "tree": tree, "checkout": checkout, "head": head,
            "merge": merge, "run_id": run, "attempt": attempt, "clean": True}


def tar_matches(path, directory, names):
    expected = {name: identity(directory / name) for name in names}
    directories = {parent.as_posix() for name in expected for parent in Path(name).parents
                   if parent != Path(".")}
    seen, seen_dirs, total = set(), set(), 0
    with tarfile.open(regular(path, INPUT), mode="r|*") as archive:
        for index, member in enumerate(archive):
            require(index < 160, "tar inventory bound")
            name = member.name
            while name.startswith("./"):
                name = name[2:]
            if name in ("", "."):
                require(member.isdir(), "tar root must be a directory")
                continue
            require(not name.startswith("/") and ".." not in name.split("/"), "tar path rejected")
            name = name.rstrip("/") if member.isdir() else name
            if member.isdir():
                require(name in directories and name not in seen_dirs, "tar directory inventory")
                seen_dirs.add(name)
                continue
            require(member.isfile() and name in expected and name not in seen, "tar file inventory")
            seen.add(name)
            item = expected[name]
            require(member.size == item["bytes"] and member.mode == stat.S_IMODE((directory / name).stat().st_mode),
                    "tar member size/mode mismatch")
            total += member.size
            require(total <= INPUT, "tar expanded byte bound")
            with archive.extractfile(member) as file:
                require(hashlib.file_digest(file, "sha256").hexdigest() == item["sha256"],
                        "tar member content mismatch")
    require(seen == set(expected), "tar incomplete bundle")


def bundle_identity(tar, directory, archive=None):
    directory = safe_path(directory)
    require({entry.name for entry in directory.iterdir()} == {"data", "txn"}, "onebox bundle inventory")
    bundle = data.load_bundle(directory / "data")
    _, transaction = txn_inputs(directory / "txn", bundle.source_revision)
    names = {f"data/{name}" for name in (*data.expected_files(), "build-info.json")}
    names.update(f"txn/{name}" for name in (*txn.FILES, "receipt.json"))
    tar_matches(tar, directory, names)
    inputs = {
        **transaction,
        "bundle_tar": identity(tar), "manifest": identity(bundle.directory / "build-info.json"),
        "nested_manifest": identity(bundle.directory / "legacy/build-info.json"),
        "app": identity(bundle.directory / "bin/rust-runtime-app"),
        "observer": identity(bundle.directory / "bin/runtime_observer"),
        "native_oracle": identity(bundle.directory / "bin/native-replicator-oracle"),
        **{name: identity(path) for name, path in data.SCRIPT_PATHS.items()},
        "suite_manifest": identity(suites.PATH),
    }
    if archive is not None:
        inputs["native_archive"] = identity(archive)
    return bundle, inputs


TXN_FILES = {"txn_manifest": "receipt.json", "txn_app": txn.APP,
             "txn_observer": txn.OBSERVER, "txn_launcher": "launch.py"}


def txn_inputs(directory, revision):
    directory = safe_path(directory)
    receipt = txn.load_bundle(directory)
    require(receipt["head"] == revision and not receipt["dirty"]
            and txn.source() == {key: receipt[key] for key in ("head", "dirty", "source_sha256")},
            "transaction bundle source mismatch")
    inputs = {key: identity(directory / filename) for key, filename in TXN_FILES.items()}
    inputs["txn_harness"] = identity(Path(txn.__file__))
    return receipt, inputs


def receipt(path, kind, current):
    value = read(path)
    require(type(value.get("version")) is int and value["version"] == 1
            and value.get("kind") == kind and value.get("status") == "PASS"
            and value.get("errors") == [] and same(value.get("context"), current),
            "receipt kind/status/current context mismatch")
    return value


def attempt_context(current, attempt):
    require(type(attempt) is str and re.fullmatch(r"[1-9][0-9]{0,9}", attempt)
            and int(attempt) <= int(current["attempt"]), "invalid or future execution attempt")
    return {**current, "attempt": attempt}


def producer(path, current):
    selected = attempt_context(
        current, os.environ.get("FUBE_CI_PRODUCER_ATTEMPT", current["attempt"]))
    value = receipt(path, "producer", selected)
    exact(value, {"version", "kind", "status", "errors", "context", "inputs", "build", "created_at"},
          "producer receipt schema")
    exact(value["inputs"], {"bundle_tar", "manifest", "nested_manifest", "app", "observer",
                           "native_oracle", "native_archive", *data.SCRIPT_PATHS,
                           *TXN_FILES, "txn_harness",
                           "suite_manifest", "standalone_bundle"},
          "producer input inventory")
    for item in value["inputs"].values():
        exact(item, {"sha256", "bytes"}, "input identity schema")
        require(sha(item["sha256"]) and integer(item["bytes"], 1) and item["bytes"] <= INPUT,
                "input identity hash/size")
    require(same(value["inputs"]["suite_manifest"], identity(suites.PATH)), "suite manifest changed")
    build = value["build"]
    exact(build, {"target", "profile", "rustc", "cargo", "nextest", "cargo_lock", "toolchain"},
          "Rust build metadata")
    require(build["target"] == "x86_64-unknown-linux-gnu" and build["profile"] == "debug"
            and all(text(build[key]) for key in ("rustc", "cargo", "nextest"))
            and same(build["cargo_lock"], identity(ROOT / "Cargo.lock"))
            and same(build["toolchain"], identity(ROOT / "rust-toolchain.toml")),
            "Rust build target/toolchain/lockfile mismatch")
    require(number(value["created_at"], 1), "producer timestamp")
    return value


def build_metadata():
    return {
        "target": "x86_64-unknown-linux-gnu", "profile": "debug",
        "rustc": runtime.run("rustc", "--version"),
        "cargo": runtime.run("cargo", "--version"),
        "nextest": runtime.run("cargo-nextest", "nextest", "--version"),
        "cargo_lock": identity(ROOT / "Cargo.lock"), "toolchain": identity(ROOT / "rust-toolchain.toml"),
    }


def produce(args):
    current = context()
    bundle, inputs = bundle_identity(args.bundle_tar, args.bundle_dir, args.archive)
    inputs["standalone_bundle"] = identity(args.standalone_bundle)
    build = build_metadata()
    require(bundle.source_revision == current["source"], "bundle is not actual checkout source")
    require(same(context(), current), "source changed during input verification")
    return {"context": current, "inputs": inputs, "build": build, "created_at": time.time()}


def verify_artifact(args):
    current = context()
    built = producer(args.producer, current)
    require(same(identity(args.file), built["inputs"][args.input]), "producer/artifact mismatch")
    require(same(context(), current), "source changed during artifact verification")
    return {"context": current, "input": args.input, "identity": built["inputs"][args.input]}


def validate(args):
    current = context()
    built = producer(args.receipt, current)
    kinds = {suite["kind"] for suite in suites.MANIFEST.selected(args.route).values()}
    require("nextest" not in kinds or args.archive is not None, "native-client suite requires archive")
    bundle, inputs = bundle_identity(args.bundle_tar, args.bundle_dir, args.archive)
    require(bundle.source_revision == current["source"], "bundle source mismatch")
    require(all(same(built["inputs"][key], value) for key, value in inputs.items()), "producer/input mismatch")
    require(same(context(), current), "source changed during input verification")
    return {"route": args.route, "context": current, "inputs": built["inputs"],
            "producer_sha256": identity(args.receipt, SMALL)["sha256"], "validated_at": time.time()}


def source_provenance(value, built):
    """Validate against the selected build, even when replaying outside CI."""
    current, inputs = built["context"], built["inputs"]
    require(value.get("executable_source_revision") == current["source"]
            and value.get("bundle_manifest_sha256") == inputs["manifest"]["sha256"]
            and value.get("ci_run_id") == current["run_id"]
            and value.get("ci_head") == current.get("head")
            and value.get("ci_merge") == current["merge"]
            and all(value.get(name + "_sha256") == inputs[name]["sha256"] for name in data.SCRIPT_PATHS),
            "suite executable/source/CI provenance binding")
