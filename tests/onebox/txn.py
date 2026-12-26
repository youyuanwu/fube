"""Deploy a volatile or persisted Rust transactional service on an owned, ready onebox."""

import argparse
from collections import Counter
import concurrent.futures
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import tempfile
import time
from urllib.parse import urlsplit
import uuid
import xml.etree.ElementTree as ET

from tests.onebox.shared import bundle as bundles, deployment, observer, process, runtime
from tests.onebox.shared.commands import require, strict_json
from tests.onebox.shared.polling import ready, wait_condition


APP = "rust-txn-app"
OBSERVER = "runtime_observer"
PKG = runtime.ROOT / "crates/samples" / APP / "pkg"
FILES = (APP, OBSERVER, "launch.py", "pkg/ApplicationManifest.xml", "pkg/RustRuntimeService/ServiceManifest.xml")


def source():
    paths = runtime.run("git", "ls-files", "-co", "--exclude-standard", "-z", "--",
                        "crates/libs", f"crates/samples/{APP}", "Cargo.toml", "Cargo.lock",
                        ".cargo/config.toml", "rust-toolchain.toml").split("\0")
    tree = hashlib.sha256()
    for path in sorted(filter(None, paths)):
        tree.update((path + "\0" + runtime.digest(runtime.ROOT / path)).encode())
    return {"head": runtime.run("git", "rev-parse", "HEAD").strip(),
            "dirty": bool(runtime.run("git", "status", "--porcelain").strip()),
            "source_sha256": tree.hexdigest()}


def validate_graph(graph: str) -> None:
    bundles.native_free_graph(graph)
    require("fube-txn " in graph and 'fube-data feature "qualification"' not in graph,
            "expected public transactional service without qualification hooks")


def load_bundle(directory: Path) -> dict:
    receipt = bundles.read_manifest(directory, set(FILES), filename="receipt.json")
    require(set(receipt) == {"head", "dirty", "source_sha256", "graph", "sha256"}
            and isinstance(receipt["head"], str) and re.fullmatch(r"[a-f0-9]{40}", receipt["head"])
            and type(receipt["dirty"]) is bool and isinstance(receipt["source_sha256"], str)
            and re.fullmatch(r"[a-f0-9]{64}", receipt["source_sha256"]), "invalid transaction build receipt")
    validate_graph(receipt["graph"])
    bundles.verify_hashes(directory, receipt["sha256"], set(FILES), {APP, OBSERVER})
    bundles.check_template(directory / "pkg/ApplicationManifest.xml")
    for name in (APP, OBSERVER):
        bundles.elf_identity(directory / name, "native-free")
    return receipt


def build(bundle: Path) -> None:
    before = source()
    graph = runtime.run("cargo", "tree", "--locked", "-p", APP, "-e", "normal,features")
    validate_graph(graph)
    built = runtime.run("cargo", "build", "--locked", "--message-format=json", "-j", "1",
                        "-p", APP, "-p", "fube-client", "--bin", APP, "--example", OBSERVER, timeout=900)
    binaries = [Path(record["executable"]) for record in map(json.loads, built.splitlines())
                if record.get("executable") and record["target"]["name"] in (APP, OBSERVER)]
    require(len(binaries) == 2 and {path.name for path in binaries} == {APP, OBSERVER}, "missing transaction build output")
    require(before == source(), "source changed during build")
    bundle.mkdir(parents=True, exist_ok=False)
    bundles.copy_files(bundle, {
        **{binary.name: binary for binary in binaries},
        **{name: PKG.parent / name for name in FILES if name not in (APP, OBSERVER)},
    })
    for name in FILES:
        (bundle / name).chmod(0o755 if name in (APP, OBSERVER) else 0o644)
    receipt = dict(before, graph=graph, sha256={name: runtime.digest(bundle / name) for name in FILES})
    with bundles.publish(bundle / "receipt.json", receipt):
        load_bundle(bundle)
        require(before == source(), "source changed during transaction packaging")


def package(bundle, directory, result, *, persisted=False, gate_relaunch=False):
    source = directory / "pkg"
    for filename in FILES:
        if filename == OBSERVER:
            continue
        executable = filename in {APP, "launch.py"}
        target = source / "RustRuntimeService/Code" / filename if executable else directory / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(bundle / filename, target)
        target.chmod(0o755 if executable else 0o644)
        require(runtime.digest(target) == result["build"]["sha256"][filename], "transaction package drift")
    manifest = source / "ApplicationManifest.xml"
    tree = ET.parse(manifest)
    tree.getroot().set("ApplicationTypeName", result["type_name"])
    if gate_relaunch:
        service = tree.find(f".//{{{bundles.NS}}}StatefulService")
        require(persisted and service is not None and service.get("ServiceTypeName") == "RustTxnType",
                "failover requires the persisted transaction service")
        # Allow the failed replica to rejoin rather than placing a new one
        # after the onebox's five-second replacement interval.
        service.set("ReplicaRestartWaitDurationSeconds", "120")
    tree.write(manifest, encoding="utf-8", xml_declaration=True)
    if persisted:
        manifest = source / "RustRuntimeService/ServiceManifest.xml"
        tree = ET.parse(manifest)
        types = tree.findall(f".//{{{bundles.NS}}}StatefulServiceType")
        require(len(types) == 1 and types[0].get("ServiceTypeName") == "RustTxnType"
                and types[0].get("HasPersistedState") == "false", "unexpected transaction service template")
        types[0].set("HasPersistedState", "true")
        if gate_relaunch:
            host = tree.find(f".//{{{bundles.NS}}}ExeHost")
            require(host is not None and host.findtext(f"{{{bundles.NS}}}Program") == "launch.py"
                    and host.find(f"{{{bundles.NS}}}Arguments") is None, "unexpected transaction launcher")
            arguments = ET.Element(f"{{{bundles.NS}}}Arguments")
            arguments.text = "--gate-relaunch"
            host.insert(1, arguments)
        tree.write(manifest, encoding="utf-8", xml_declaration=True)
    return source


def post(endpoint, action, expected=200):
    url = urlsplit(endpoint)
    require(url.scheme == "http" and url.hostname and url.port and not url.username and not url.password
            and not url.query and not url.fragment and re.fullmatch(r"/txn/[a-f0-9-]{36}/service", url.path),
            "not an observed transaction service endpoint")
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=25)
    try:
        connection.request("POST", url.path.removesuffix("service") + action, body=b"")
        response = connection.getresponse()
        body = response.read(16385)
        require(len(body) <= 16384, "oversized transaction reply")
        reply = strict_json(body.decode())
        require(response.status == expected, f"{action}: HTTP {response.status}: {reply}")
        if expected != 200:
            reply["http_status"] = response.status
        return reply
    finally:
        connection.close()


def validate_markers(markers, commits):
    # The probe records every operation in each transaction. A single write
    # commits at Begin; a multi-write End never goes to provider Apply.
    require(set(markers) == set(commits), "missing or extra markers")
    sizes = Counter(commits.values())
    positions = set()
    for key, commit in commits.items():
        pair = markers[key]
        require(isinstance(pair, list) and len(pair) == 2 and pair[1] == commit
                and type(pair[0]) is int and 0 < pair[0] <= commit and pair[0] not in positions,
                "invalid or repeated provider Apply LSN")
        valid_position = pair[0] == commit if sizes[commit] == 1 else pair[0] not in sizes
        require(valid_position,
                "provider Apply does not match the transaction boundary")
        positions.add(pair[0])


def validate_held_apply(before, held):
    require(held["host"] == before["host"] and held["replica"] == before["replica"]
            and held["role"] == "Primary" and held["provider"]["id"] == before["provider"]["id"],
            "primary changed during ACK interruption")
    probe = held["provider"]
    apply, commit = probe["markers"]["210"]
    require(held["stable"] < apply == commit <= held["tail"]
            and probe["unlocks"] == before["provider"]["unlocks"],
            "primary advanced stability or unlocked a write without quorum")


def validate_placement(value, service, down=None):
    require(value["observer"] == "fube-client" and value["service"] == service, "service drift")
    partition = value["native_partition"]
    ready((partition["target"], partition["minimum"], partition["status"]) == (3, 2, "Ready"),
          "native 3/2 partition not ready")
    replicas = value["replicas"]
    roles = ["ActiveSecondary", "ActiveSecondary", "Primary"]
    if down is not None:
        failed = [r for r in replicas if r["replica"] == down["replica"]]
        require(len(failed) == 1 and failed[0]["node"] == down["node"],
                "failed primary was replaced during quorum observation")
        ready(failed[0]["status"] == "Down" and not failed[0].get("rpc"), "former primary is not down")
        replicas = [r for r in replicas if r["replica"] != down["replica"]]
        roles = ["ActiveSecondary", "Primary"]
    ready(sorted(r["role"] for r in replicas) == roles
          and all(r["status"] == "Ready" and r.get("rpc") for r in replicas), "incomplete native replica set")
    require(len({r["node"] for r in value["replicas"]}) == 3
            and len({r["replica"] for r in value["replicas"]}) == 3
            and len({r["rpc"]["pid"] for r in replicas}) == len(roles), "duplicate native placement or process")
    primary = value["primary"]
    # FM reports the primary epoch, not the full configuration epoch.
    loss, configuration = primary["rpc"]["epoch"]
    require(primary["resolver"] == "fube-client" and primary["native_pid"] == primary["rpc"]["pid"],
            "primary resolver or process mismatch")
    ready(primary["rpc"]["writable"] and (loss, configuration & ~0xFFFFFFFF) == observer.epoch_of(value),
          "no authoritative primary")
    settings = primary["rpc"]["settings"]
    require(settings["provider_operations"] == 1 and settings["checkpoint_mb"] == settings["min_log_mb"] == 1,
            "unexpected transaction settings")
    for replica in replicas:
        rpc = replica["rpc"]
        is_primary = replica["role"] == "Primary"
        require(rpc["profile"] == "fube-txn-v2" and rpc["partition"] == value["partition"]
                and rpc["settings"] == settings and rpc["service"] == service
                and rpc["service_address"] == replica["address"]
                and replica["deployed"]["service_type_name"] == "RustTxnType"
                and replica["deployed"]["host_process_id"] == rpc["pid"]
                and rpc["replica"] == replica["replica"] and rpc["node"] == replica["node"]
                and 0 <= rpc["stable"] <= rpc["tail"], "transaction replica identity or progress mismatch")
        ready(rpc["role"] == replica["role"] and rpc["readable"] and rpc["writable"] is is_primary
              and replica["service_http_status"] == (200 if is_primary else 503)
              and (replica["address"] == primary["endpoint"]) == is_primary,
              "native and transactional roles or access disagree")
    return settings, replicas


def validate(value, service, commits, previous=None):
    settings, replicas = validate_placement(value, service)
    require(settings["memory_bytes"] == 8 * 1024 * 1024, "unexpected transaction storage profile")
    reference = value["primary"]["rpc"]["provider"]
    if commits is not None:
        ready(reference is not None, "primary provider not ready")
        require(reference["id"] > 0, "invalid primary provider ID")
        validate_markers(reference["markers"], commits)
        if previous is not None:
            require(previous["id"] == reference["id"] and all(
                reference["markers"].get(key) == pair for key, pair in previous["markers"].items()
            ), "provider identity or previously observed Apply history changed")
        for replica in replicas:
            rpc = replica["rpc"]
            probe = rpc["provider"]
            ready(probe is not None, "replica provider not ready")
            require(probe["id"] == reference["id"] and all(
                reference["markers"].get(key) == pair for key, pair in probe["markers"].items()
            ), "provider identities or Apply traces differ")
            ready(probe["markers"] == reference["markers"] and rpc["tail"] >= max(commits.values(), default=0),
                  "replica has not applied all committed markers")
    return value


class Workload:
    validate = staticmethod(validate)
    persisted = False
    gate_relaunch = False
    final_stage = "post_failover"

    def __init__(self, allocation, bundle, result):
        self.allocation = allocation
        self.observer = bundle / OBSERVER
        self.service = result["application"] + "/Transactions"
        self.result = result
        self.commits = None
        self.previous_provider = None

    def snapshot(self):
        self.allocation.verify()
        require(runtime.digest(self.observer) == self.result["build"]["sha256"][OBSERVER], "observer drift")
        value = observer.snapshot(self.observer, self.service)
        self.result["last_observation"] = value
        return value

    def wait(self, label, accept=lambda _: True, *, timeout=180, **validation):
        def check():
            value = self.validate(self.snapshot(), self.service, self.commits, self.previous_provider, **validation)
            return value if accept(value) else False
        value = wait_condition(check, label, timeout)
        self.result["observations"][label] = value
        self.previous_provider = value["primary"]["rpc"]["provider"]
        print(label, value["primary"]["rpc"]["node"], value["primary"]["rpc"]["tail"], flush=True)
        return value

    def command(self, endpoint, action, markers=()):
        attempt = {"endpoint": endpoint, "action": action, "time": time.time(), "outcome": "unknown"}
        self.result["calls"].append(attempt)
        reply = post(endpoint, action)
        attempt.update(reply=reply, outcome="accepted")
        if markers:
            require(reply["commit"] > max(self.commits.values(), default=0) and reply["transaction"] > 0,
                    "missing or non-advancing commit receipt")
            for marker in markers:
                require(str(marker) not in self.commits, "marker reused")
                self.commits[str(marker)] = reply["commit"]
            attempt["outcome"] = "committed"
        return reply

    def process(self, replica):
        package = process.deployed_code_package(self.allocation, self.service, replica)
        hashes = self.result["build"]["sha256"]
        expected = process.expected(self.service, replica, package, kind="rust", engine=APP,
                                    engine_sha256=hashes[APP], launcher="launch.py",
                                    launcher_sha256=hashes["launch.py"])
        expected["captured"] = process.inspect_process(self.allocation, expected)
        self.result["processes"].append(expected)
        return expected

    def remove(self, value, replica):
        observer.remove_replica(self.allocation, self.service, value, replica)
        observer.wait_absent(self.observer, self.service, replica["node"], replica["replica"])

    def move(self, before):
        target = next(r["node"] for r in before["replicas"] if r["role"] == "ActiveSecondary")
        old = before["primary"]["endpoint"]
        self.result["move"] = observer.move_primary(self.observer, self.service, before, target)
        after = self.wait("no_write_promotion", lambda v:
                          v["primary"]["rpc"]["node"] == target and observer.epoch_of(v) > observer.epoch_of(before)
                          and v["primary"]["rpc"]["stable"] > before["primary"]["rpc"]["tail"])
        require(any(r["address"] == old and r["role"] == "ActiveSecondary" for r in after["replicas"]),
                "former primary was replaced rather than demoted")
        rejected = post(old, "large/250" if self.persisted else "write/250", expected=503)
        require(rejected["outcome"] == "not-writable", "former primary did not fence writes")
        self.result["access_loss"] = {**rejected, "endpoint": old}
        return after

    def interrupted_copy(self, before):
        endpoint = before["primary"]["endpoint"]
        streams = before["primary"]["rpc"]["provider"]["streams"]
        original = {r["replica"] for r in before["replicas"]}
        victim = next(r for r in before["replicas"] if r["role"] == "ActiveSecondary")
        self.command(endpoint, "hold-copy")
        try:
            self.remove(before, victim)
            def building():
                value = self.snapshot()
                if value["primary"]["endpoint"] != endpoint or value["primary"]["rpc"]["provider"]["streams"] <= streams:
                    return False
                for replica in value["replicas"]:
                    if replica["status"] != "InBuild" or replica["replica"] in original:
                        continue
                    # FM can leave the address empty throughout InBuild. Require
                    # the independent RA deployment and the actual idle route.
                    inventory = observer.deployed(self.observer, self.service, replica["node"], timeout=10)
                    for deployed in inventory["deployed"]:
                        if (deployed["replica_id"] != replica["replica"]
                                or deployed["partition_id"] != value["partition"] or not deployed["address"]):
                            continue
                        status, rpc = observer.request(deployed["address"], "diagnostics")
                        require(status == 200 and rpc["replica"] == replica["replica"]
                                and rpc["node"] == replica["node"] and rpc["pid"] == deployed["host_process_id"]
                                and rpc["role"] == "IdleSecondary" and not rpc["writable"] and not rpc["readable"],
                                "replacement is not fenced in IdleSecondary")
                        self.result["held_destination"] = {"deployed": deployed, "rpc": rpc}
                        return value, replica
                return False
            value, interrupted = wait_condition(building, "held Full copy", 15)
            self.result["observations"]["held_copy"] = value
            self.remove(value, interrupted)
        finally:
            self.command(endpoint, "release-copy")
        return self.wait("replacement_copy", lambda v: any(
            r["replica"] not in original and r["replica"] != interrupted["replica"]
            and r["rpc"]["provider"]["copies"] > 0 for r in v["replicas"]))

    def quorum(self, before):
        endpoint = before["primary"]["endpoint"]
        secondaries = [self.process(r) for r in before["replicas"] if r["role"] == "ActiveSecondary"]
        actions = self.result["quorum_actions"] = []
        paused = process.PausedProcesses(self.allocation)
        def record(response):
            actions.append({key: response[key] for key in ("action", "pid", "start_ticks")})

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            try:
                for expected in secondaries:
                    record(paused.pause(expected))
                future = pool.submit(self.command, endpoint, "write/210", [210])
                def applied():
                    status, rpc = observer.request(endpoint, "diagnostics")
                    return rpc if status == 200 and "210" in rpc["provider"]["markers"] else False
                rpc = wait_condition(applied, "Apply without quorum", 5)
                started = time.monotonic()
                done, _ = concurrent.futures.wait([future], timeout=0.5)
                require(not done, "write completed without quorum")
                self.result["pending_without_quorum_seconds"] = time.monotonic() - started
                validate_held_apply(before["primary"]["rpc"], rpc)
                self.result["without_quorum"] = rpc
            finally:
                for response in paused.resume():
                    if "error" in response:
                        self.result["errors"].append("process resume: " + response["error"])
                    else:
                        record(response)
                require(not paused.pending, "owned process resume not confirmed")
            future.result(timeout=25)
        after = self.wait("quorum_restored", lambda v: v["primary"]["rpc"]["stable"] >= self.commits["210"])
        require({r["rpc"]["host"] for r in before["replicas"]} == {r["rpc"]["host"] for r in after["replicas"]},
                "quorum test replaced a paused process")
        restored = after["primary"]["rpc"]
        require(restored["host"] == rpc["host"] and restored["provider"]["unlocks"] == rpc["provider"]["unlocks"] + 1
                and restored["provider"]["markers"] == rpc["provider"]["markers"],
                "restored quorum did not unlock the original Apply exactly once")
        return after

    def run(self):
        initial = self.wait("deployment")
        for replica in initial["replicas"]:
            self.process(replica)
        endpoint = initial["primary"]["endpoint"]
        registration = self.command(endpoint, "register")
        require(registration["commit"] > 0, "provider registration did not commit")
        self.commits = {}
        self.command(endpoint, "write/1", [1])
        pending = self.command(endpoint, "begin/2")
        middle = self.command(endpoint, "write/4", [4])
        end = self.command(endpoint, "commit", [2, 3])
        require(end["transaction"] == pending["pending"] and pending["tail"] < middle["commit"] < end["commit"],
                "transactions did not interleave")
        ordinary = self.wait("interleaved", lambda v: all(
            r["rpc"]["tail"] == v["primary"]["rpc"]["stable"] for r in v["replicas"]))
        markers = ordinary["primary"]["rpc"]["provider"]["markers"]
        require(markers["2"][0] < markers["3"][0] < middle["commit"] and all(
            r["rpc"]["provider"]["unlocks"] == 4 for r in ordinary["replicas"]), "Apply/Unlock mismatch")
        moved = self.move(ordinary)
        endpoint = moved["primary"]["endpoint"]
        for marker in range(5, 21):
            self.command(endpoint, f"large/{marker}", [marker])
        pressure = self.wait("pressure", lambda v: v["primary"]["rpc"]["provider"]["checkpoints"] >= 2)
        copied = self.interrupted_copy(pressure)
        recovered = self.quorum(copied)
        endpoint = recovered["primary"]["endpoint"]
        pending = self.command(endpoint, "begin/220")
        before = self.wait("pending", lambda v: v["primary"]["rpc"]["pending"] == pending["pending"]
                           and all(r["rpc"]["tail"] >= pending["tail"] for r in v["replicas"]))
        victim = next(r for r in before["replicas"] if r["role"] == "Primary")
        self.remove(before, victim)
        after = self.wait("pending_failover", lambda v: observer.epoch_of(v) > observer.epoch_of(before)
                          and v["primary"]["endpoint"] != endpoint and v["primary"]["rpc"]["stable"] > pending["tail"])
        self.command(after["primary"]["endpoint"], "write/222", [222])
        final = self.wait("post_failover")
        for replica in final["replicas"]:
            self.process(replica)


class StoreRestart(Workload):
    persisted = True
    final_stage = "post_restart"

    @staticmethod
    def identities(value, exclude=None, *, include_roles=True):
        return {(r["node"], r["replica"], r["address"], r["role"] if include_roles else None,
                 r["rpc"]["incarnation"], r["rpc"]["host"], r["rpc"]["pid"])
                for r in value["replicas"] if r["replica"] != exclude}

    @staticmethod
    def validate(value, service, commits, previous=None, *, down=None):
        settings, replicas = validate_placement(value, service, down)
        require(settings.get("storage") == "ktl" and "memory_bytes" not in settings,
                "expected persisted KTL service")
        primary = value["primary"]["rpc"]["provider"]
        placed = next(r["rpc"] for r in replicas if r["role"] == "Primary")
        require(all(placed[k] == value["primary"]["rpc"][k]
                    for k in ("node", "replica", "incarnation", "host", "pid", "partition", "role")),
                "resolved TStore primary differs from native placement")
        for replica in replicas:
            rpc = replica["rpc"]
            store = rpc["provider"]
            if commits is None:
                require(store["open"] == "New" and store["id"] is None and not store["rows"],
                        "expected fresh persisted replica")
                continue
            ready(store["id"] is not None, "store not registered")
            require(type(store["id"]) is int and store["id"] > 0 and store["id"] == primary["id"]
                    and (not previous or previous["id"] is None or previous["id"] == store["id"]),
                    "TStore identity changed")
            require(all(commits.get(k) == lsn for k, lsn in store["rows"].items()),
                    "unexpected TStore row or commit LSN")
            ready(store["rows"] == commits and rpc["tail"] >= max(commits.values()),
                  "TStore snapshot has not converged")
        if commits:
            ready(primary["rows"] == commits and value["primary"]["rpc"]["stable"] >= max(commits.values()),
                  "primary has not stabilized TStore commits")
        return value

    @staticmethod
    def reopened(before, victim, value, commits):
        current = next((r for r in value["replicas"] if r["replica"] == victim["replica"]), None)
        require(current and current["node"] == victim["node"] and current["role"] == "ActiveSecondary",
                "replacement is not the original persisted secondary")
        require(value["partition"] == before["partition"]
                and value["primary"]["endpoint"] == before["primary"]["endpoint"]
                and StoreRestart.identities(value, victim["replica"]) == StoreRestart.identities(before, victim["replica"]),
                "partition or surviving replicas changed during rejoin")
        rpc, old = current["rpc"], victim["rpc"]
        require(rpc["pid"] != old["pid"] and rpc["host"] != old["host"], "expected a new ExeHost")
        store = rpc["provider"]
        require(rpc["incarnation"] > old["incarnation"] and old["provider"]["open"] == "New"
                and store["open"] == "Existing"
                and store["id"] == old["provider"]["id"], "missing Existing reopen of the same store")
        rebuilt, replayed = store["rebuilt"], store["replayed"]
        require(type(store["rebuilds"]) is int and store["rebuilds"] == 1 and rebuilt and replayed
                and rebuilt.keys().isdisjoint(replayed)
                and max(rebuilt.values()) < min(replayed.values()) and (rebuilt | replayed) == commits,
                "checkpoint Rebuild and recovery redo do not match caller receipts")
        return current

    def seed(self, label):
        initial = self.wait("deployment")
        for replica in initial["replicas"]:
            self.process(replica)
        endpoint = initial["primary"]["endpoint"]
        require(self.command(endpoint, "register")["commit"] > 0, "TStore registration did not commit")
        self.commits = {}
        for marker in range(1, 9):
            self.command(endpoint, f"large/{marker}", [marker])
        before = self.wait(label)
        require(before["partition"] == initial["partition"] and self.identities(before) == self.identities(initial),
                "initial deployment changed during TStore writes")
        return before

    def restart(self, before, victim):
        require(victim in before["replicas"] and victim["role"] == "ActiveSecondary"
                and not victim["rpc"]["writable"], "restart requires an observed secondary")
        expected = self.process(victim)
        killed = process.inspect_process(self.allocation, expected, "kill")
        require(killed["old_process_exit_confirmed"] is True, "secondary process exit not confirmed")
        self.result["secondary_exit"] = killed
        after = self.wait("secondary_reopen")
        restarted = self.reopened(before, victim, after, self.commits)
        self.process(restarted)
        marker = len(self.commits) + 1
        self.command(after["primary"]["endpoint"], f"large/{marker}", [marker])
        final = self.wait("post_restart")
        require(final["partition"] == after["partition"] and self.identities(final) == self.identities(after),
                "reopened secondary did not retain the live write")
        return restarted

    def run(self):
        before = self.seed("before_restart")
        self.restart(before, next(r for r in before["replicas"] if r["role"] == "ActiveSecondary"))


class StoreSwap(StoreRestart):
    @classmethod
    def demoted(cls, before, moved):
        require(before["partition"] == moved["partition"]
                and cls.identities(before, include_roles=False) == cls.identities(moved, include_roles=False),
                "planned swap replaced a TStore replica or process")
        old = before["primary"]["endpoint"]
        require(observer.epoch_of(moved)[0] == observer.epoch_of(before)[0]
                and observer.epoch_of(moved) > observer.epoch_of(before)
                and moved["primary"]["rpc"]["stable"] > before["primary"]["rpc"]["tail"],
                "planned swap did not establish a new primary without data loss")
        for replica in moved["replicas"]:
            store = replica["rpc"]["provider"]
            previous = next(r["rpc"]["provider"] for r in before["replicas"] if r["replica"] == replica["replica"])
            require(store == previous, "planned swap rebuilt or changed TStore state")
        former = next(r for r in moved["replicas"] if r["address"] == old)
        require(former["role"] == "ActiveSecondary" and not former["rpc"]["writable"],
                "former TStore primary was not demoted")
        return former

    def run(self):
        before = self.seed("before_swap")
        moved = self.move(before)
        former = self.demoted(before, moved)
        receipt = self.command(moved["primary"]["endpoint"], "large/9", [9])
        require(receipt["commit"] > moved["primary"]["rpc"]["stable"], "write predates the promotion barrier")
        replicated = self.wait("before_restart")
        require(replicated["partition"] == moved["partition"] and self.identities(replicated) == self.identities(moved),
                "replica changed after the TStore swap")
        victim = next(r for r in replicated["replicas"] if r["replica"] == former["replica"])
        restarted = self.restart(replicated, victim)
        require(restarted["rpc"]["provider"]["replayed"].get("9") == receipt["commit"],
                "demoted replica did not replay the new primary's write")


# The lock belongs to a separate, bounded docker exec, not the process we
# terminate. EOF, an expired deadline or helper exit releases it automatically.
RELAUNCH_GATE = r"""
import fcntl, hashlib, os, select, sys
from pathlib import Path
path = Path(sys.argv[1])
if not path.is_absolute() or path.name != "launch.py" or path.is_symlink() or not path.is_file():
    raise SystemExit("invalid deployed launcher")
with path.open("rb") as launcher:
    if hashlib.sha256(launcher.read()).hexdigest() != sys.argv[2]:
        raise SystemExit("deployed launcher changed")
    fcntl.flock(launcher, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print("held", flush=True)
    if not select.select([sys.stdin], [], [], 90)[0] or sys.stdin.readline() != "release\n":
        raise SystemExit("relaunch gate expired or disconnected")
    if not os.path.samestat(os.fstat(launcher.fileno()), path.stat()):
        raise SystemExit("deployed launcher replaced during failover")
print("released")
"""


@contextmanager
def hold_relaunch(allocation, expected):
    with subprocess.Popen(
        ["docker", "exec", "-i", allocation.verify(), "python3", "-c", RELAUNCH_GATE,
         expected["native_entry_point"], expected["launcher_sha256"]],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as gate:
        try:
            require(select.select([gate.stdout], [], [], 10)[0] and gate.stdout.readline() == b"held\n",
                    "could not hold the original launcher's relaunch gate")
            yield
        finally:
            try:
                out, err = gate.communicate(b"release\n", timeout=10)
            except subprocess.TimeoutExpired:
                gate.kill()
                gate.communicate()
                raise
            require(gate.returncode == 0 and out == b"released\n", f"unconfirmed relaunch gate: {err[:512]!r}")


class StoreFailover(StoreRestart):
    gate_relaunch = True
    final_stage = "post_rejoin"

    @classmethod
    def promoted(cls, before, victim, value):
        require(value["partition"] == before["partition"]
                and observer.epoch_of(value)[0] == observer.epoch_of(before)[0],
                "partition or data-loss number changed during failover")
        require(cls.identities(value, victim["replica"], include_roles=False)
                == cls.identities(before, victim["replica"], include_roles=False),
                "failover did not retain both original secondary processes")
        ready(observer.epoch_of(value) > observer.epoch_of(before)
              and value["primary"]["rpc"]["stable"] > before["primary"]["rpc"]["tail"],
              "surviving quorum has not established a new primary")
        return True

    def run(self):
        before = self.seed("before_failure")
        victim = next(r for r in before["replicas"] if r["role"] == "Primary")
        expected = self.process(victim)
        prefix = self.commits.copy()
        with hold_relaunch(self.allocation, expected):
            killed = process.inspect_process(self.allocation, expected, "kill")
            require(killed["old_process_exit_confirmed"] is True, "primary process exit not confirmed")
            self.result["primary_exit"] = killed
            elected = self.wait("survivor_promotion", lambda v: self.promoted(before, victim, v),
                                down=victim, timeout=40)
            endpoint = elected["primary"]["endpoint"]
            receipt = self.command(endpoint, "large/9", [9])
            require(receipt["commit"] > elected["primary"]["rpc"]["stable"], "write predates failover")
            quorum = self.wait("survivor_commit", down=victim, timeout=20)
            require(quorum["partition"] == before["partition"]
                    and observer.epoch_of(quorum) == observer.epoch_of(elected)
                    and self.identities(quorum, victim["replica"]) == self.identities(elected, victim["replica"]),
                    "surviving quorum changed during commit")
        after = self.wait("primary_rejoin")
        # Only the pre-failure prefix can come from local recovery. Key 9
        # must already be visible in the live snapshot through catch-up.
        restarted = self.reopened(quorum, victim, after, prefix)
        self.process(restarted)
        self.command(endpoint, "large/10", [10])
        final = self.wait("post_rejoin")
        require(final["partition"] == after["partition"] and self.identities(final) == self.identities(after),
                "replicas changed after former primary rejoin")


def qualify(args):
    require(re.fullmatch(r"[a-z][a-z0-9-]{0,39}", args.name), "invalid onebox name")
    receipt = load_bundle(args.bundle)
    if args.workload.persisted:
        require("fube-store " in receipt["graph"], "persisted workload needs a TStore bundle")
    if args.workload.gate_relaunch:
        require(receipt["sha256"]["launch.py"] == runtime.digest(PKG.parent / "launch.py"),
                "failover needs the matching gate-aware launcher")
    owner = args.owner_file.read_text().strip().removeprefix("owner=")
    require(re.fullmatch(r"[a-f0-9]{32}", owner), "invalid allocation capability")
    allocation = runtime.Allocation(args.name, owner)
    with args.report.open("x") as report:
        execute(allocation, args.bundle, receipt, report=report, workload=args.workload)


def execute(allocation, directory: Path, receipt: dict, *, report=None, workload=Workload) -> dict:
    token = uuid.uuid4().hex
    result = {"status": "FAIL", "build": receipt, "run_id": token, "sf_version": "11.8.121.4",
              "application": "fabric:/FubeTxn" + token, "type_name": "FubeTxn" + token + "Type",
              "version": "1.0", "container": allocation.container_id, "started": time.time(),
              "harness_sha256": runtime.digest(Path(__file__)),
              **bundles.script_digests(bundles.SHARED_SCRIPTS),
              "observations": {}, "processes": [], "calls": [], "errors": [], "cleanup": {}}
    installed = deployment.Deployment(result["version"])
    with tempfile.TemporaryDirectory() as tmp:
        try:
            staged = package(directory, Path(tmp), result, persisted=workload.persisted,
                             gate_relaunch=workload.gate_relaunch)
            installed.install(allocation, staged, result)
            workload(allocation, directory, result).run()
        except (Exception, KeyboardInterrupt) as error:
            result["errors"].append(f"{type(error).__name__}: {error}")
            if getattr(error, "__notes__", None):
                result["qualification_recovery_notes"] = list(error.__notes__)
            raise
        finally:
            installed.cleanup(allocation, result)
            result["finished"] = time.time()
            if installed.cleanup_complete and not result["errors"] and workload.final_stage in result["observations"]:
                result["status"] = "PASS"
            if report is not None:
                json.dump(result, report, indent=2)
    require(result["status"] == "PASS", str(result["errors"]))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    producer = commands.add_parser("build")
    producer.add_argument("bundle", type=Path)
    run = commands.add_parser("run")
    run.add_argument("bundle", type=Path)
    run.add_argument("--name", required=True)
    run.add_argument("--owner-file", type=Path, required=True)
    run.add_argument("--report", type=Path, required=True)
    run.set_defaults(workload=Workload)
    scenarios = run.add_mutually_exclusive_group()
    scenarios.add_argument("--store-restart", dest="workload", action="store_const", const=StoreRestart,
                           help="restart a persisted TStore secondary instead of running the volatile scenarios")
    scenarios.add_argument("--store-swap", dest="workload", action="store_const", const=StoreSwap,
                           help="move a persisted TStore primary and restart the demoted replica")
    scenarios.add_argument("--store-failover", dest="workload", action="store_const", const=StoreFailover,
                           help="terminate the TStore primary and commit on the two survivors before rejoin")
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "build":
        build(args.bundle)
    else:
        qualify(args)


if __name__ == "__main__":
    main()
