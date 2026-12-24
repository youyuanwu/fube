"""Deploy a volatile Rust transactional service on an owned, ready onebox."""

import argparse
from collections import Counter
import concurrent.futures
from contextlib import ExitStack
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
from urllib.parse import urlsplit
import uuid
import xml.etree.ElementTree as ET

from tests.onebox.shared import data, runtime
from tests.onebox.shared.data import require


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


def build(bundle):
    before = source()
    graph = runtime.run("cargo", "tree", "--locked", "-p", APP, "-e", "normal,features")
    data.native_free_graph(graph)
    require("fube-txn " in graph and 'fube-data feature "qualification"' not in graph,
            "expected public transactional service without qualification hooks")
    built = runtime.run("cargo", "build", "--locked", "--message-format=json", "-j", "1",
                        "-p", APP, "-p", "fube-client", "--bin", APP, "--example", OBSERVER, timeout=900)
    binaries = [Path(record["executable"]) for record in map(json.loads, built.splitlines())
                if record.get("executable") and record["target"]["name"] in (APP, OBSERVER)]
    require(len(binaries) == 2 and {path.name for path in binaries} == {APP, OBSERVER}, "missing transaction build output")
    require(before == source(), "source changed during build")
    bundle.mkdir(parents=True, exist_ok=False)
    shutil.copytree(PKG, bundle / "pkg")
    shutil.copy2(PKG.parent / "launch.py", bundle / "launch.py")
    for binary in binaries:
        data.elf_identity(binary, "native-free")
        shutil.copy2(binary, bundle / binary.name)
    receipt = dict(before, graph=graph, sha256={name: runtime.digest(bundle / name) for name in FILES})
    (bundle / "receipt.json").write_text(json.dumps(receipt, indent=2))


def deploy(allocation, bundle, result, attempts):
    run_id, app, name = result["run_id"], result["application"], result["type_name"]
    remote = "/var/lib/sf-node/fube-rust-runtime-" + run_id
    allocation.sf("cluster", "select", "--endpoint", "http://127.0.0.1:19080")
    for kind, expected in (("list", app), ("type-list", name)):
        require(not any(v["name"] == expected for v in runtime.items(allocation.sf("application", kind))),
                "minted transaction identity collision")
    with tempfile.TemporaryDirectory() as tmp:
        package = Path(tmp) / "pkg"
        for filename in FILES:
            if filename == OBSERVER:
                continue
            executable = filename in {APP, "launch.py"}
            target = (package / "RustRuntimeService/Code" / filename if executable else Path(tmp) / filename)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(bundle / filename, target)
            target.chmod(0o755 if executable else 0o644)
            require(runtime.digest(target) == result["build"]["sha256"][filename], "transaction package drift")
        manifest = package / "ApplicationManifest.xml"
        tree = ET.parse(manifest)
        tree.getroot().set("ApplicationTypeName", name)
        tree.write(manifest, encoding="utf-8", xml_declaration=True)
        result["upload_paths"] = [remote]
        runtime.run("docker", "cp", str(package), f"{allocation.verify()}:{remote}")
    allocation.sf("application", "upload", "--path", remote)
    attempts["provision"] = True
    allocation.sf("application", "provision", "--application-type-build-path", remote.rsplit("/", 1)[1])
    attempts["provision_completed"] = True
    attempts["create"] = True
    allocation.sf("application", "create", "--app-name", app, "--app-type", name,
                  "--app-version", result["version"])
    attempts["create_completed"] = True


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
        reply = data.strict_json(body.decode())
        require(response.status == expected, f"{action}: HTTP {response.status}: {reply}")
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


def validate(value, service, commits, previous=None):
    require(value["observer"] == "fube-client" and value["service"] == service, "service drift")
    partition = value["native_partition"]
    require((partition["target"], partition["minimum"], partition["status"]) == (3, 2, "Ready"),
            "native 3/2 partition not ready")
    replicas = value["replicas"]
    require(sorted(r["role"] for r in replicas) == ["ActiveSecondary", "ActiveSecondary", "Primary"]
            and all(r["status"] == "Ready" for r in replicas)
            and len({r["node"] for r in replicas}) == 3
            and len({r["replica"] for r in replicas}) == 3
            and all(r.get("rpc") for r in replicas)
            and len({r["rpc"]["pid"] for r in replicas}) == 3, "incomplete native replica set")
    primary = value["primary"]
    # FM reports the primary epoch, not the full configuration epoch.
    loss, configuration = primary["rpc"]["epoch"]
    require(primary["resolver"] == "fube-client" and primary["rpc"]["writable"]
            and (loss, configuration & ~0xFFFFFFFF) == runtime.epoch_of(value)
            and primary["native_pid"] == primary["rpc"]["pid"], "no authoritative primary")
    settings = primary["rpc"]["settings"]
    require(settings["provider_operations"] == 1 and settings["checkpoint_mb"] == settings["min_log_mb"] == 1
            and settings["memory_bytes"] == 8 * 1024 * 1024, "unexpected transaction storage profile")
    reference = primary["rpc"]["provider"]
    if commits is not None:
        require(reference is not None and reference["id"] > 0, "primary provider not ready")
        validate_markers(reference["markers"], commits)
        if previous is not None:
            require(previous["id"] == reference["id"] and all(
                reference["markers"].get(key) == pair for key, pair in previous["markers"].items()
            ), "provider identity or previously observed Apply history changed")
    for replica in replicas:
        rpc = replica["rpc"]
        is_primary = replica["role"] == "Primary"
        require(rpc["profile"] == "fube-txn-v2" and rpc["partition"] == value["partition"]
                and rpc["settings"] == settings and rpc["service"] == service
                and rpc["service_address"] == replica["address"]
                and replica["deployed"]["service_type_name"] == "RustTxnType"
                and replica["deployed"]["host_process_id"] == rpc["pid"]
                and rpc["replica"] == replica["replica"] and rpc["role"] == replica["role"]
                and 0 <= rpc["stable"] <= rpc["tail"]
                and rpc["node"] == replica["node"] and rpc["readable"]
                and rpc["writable"] is is_primary
                and replica["service_http_status"] == (200 if is_primary else 503)
                and (replica["address"] == primary["endpoint"]) == is_primary,
                "native and transactional roles or access disagree")
        if commits is not None:
            probe = rpc["provider"]
            require(probe is not None and probe["id"] == reference["id"]
                    and probe["markers"] == reference["markers"],
                    "provider identities or Apply traces differ")
            require(rpc["tail"] >= max(commits.values(), default=0), "commit beyond replica tail")
    return value


class Workload:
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
        value = runtime.stateful_observe(self.service, observer=self.observer)
        self.result["last_observation"] = value
        return value

    def wait(self, label, accept=lambda _: True):
        def check():
            value = validate(self.snapshot(), self.service, self.commits, self.previous_provider)
            return value if accept(value) else False
        value = runtime.wait_condition(check, label, 180)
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
        package = data.deployed_code_package(self.allocation, self.service, replica)
        digest = self.result["build"]["sha256"][APP]
        expected = {"native_pid": replica["rpc"]["pid"],
                    "native_entry_point": package["MainEntryPoint"]["EntryPointLocation"],
                    "host": replica["rpc"]["host"], "node": replica["node"],
                    "application": self.result["application"], "kind": "rust",
                    "engine_name": APP, "engine_sha256": digest, "launcher_name": "launch.py",
                    "launcher_sha256": self.result["build"]["sha256"]["launch.py"]}
        expected["captured"] = data.inspect_process(self.allocation, expected)
        self.result["processes"].append(expected)
        return expected

    def remove(self, value, replica):
        require(replica in value["replicas"] and replica["replica"] > 0 and value["service"] == self.service,
                "unbound replica removal")
        self.allocation.sf("replica", "remove", "--node-name", replica["node"],
                           "--partition-id", value["partition"], "--replica-id", str(replica["replica"]))
        runtime.wait_native_replica_absent(self.observer, self.service, replica["node"], replica["replica"])

    def move(self, before):
        target = next(r["node"] for r in before["replicas"] if r["role"] == "ActiveSecondary")
        old = before["primary"]["endpoint"]
        self.result["move"] = data.strict_json(runtime.run(
            str(self.observer), "127.0.0.1:19000", self.service, "--move-primary", target, timeout=75))
        after = self.wait("no_write_promotion", lambda v:
                          v["primary"]["rpc"]["node"] == target and runtime.epoch_of(v) > runtime.epoch_of(before)
                          and v["primary"]["rpc"]["stable"] > before["primary"]["rpc"]["tail"])
        require(any(r["address"] == old and r["role"] == "ActiveSecondary" for r in after["replicas"]),
                "former primary was replaced rather than demoted")
        rejected = post(old, "write/250", expected=503)
        require(rejected["outcome"] == "not-writable", "former primary did not fence writes")
        self.result["access_loss"] = rejected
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
                    inventory = data.strict_json(runtime.run(
                        str(self.observer), "127.0.0.1:19000", self.service,
                        "--deployed-replicas", replica["node"], timeout=10))
                    for deployed in inventory["deployed"]:
                        if (deployed["replica_id"] != replica["replica"]
                                or deployed["partition_id"] != value["partition"] or not deployed["address"]):
                            continue
                        status, rpc = data.request(deployed["address"], "diagnostics")
                        require(status == 200 and rpc["replica"] == replica["replica"]
                                and rpc["node"] == replica["node"] and rpc["pid"] == deployed["host_process_id"]
                                and rpc["role"] == "IdleSecondary" and not rpc["writable"] and not rpc["readable"],
                                "replacement is not fenced in IdleSecondary")
                        self.result["held_destination"] = {"deployed": deployed, "rpc": rpc}
                        return value, replica
                return False
            value, interrupted = runtime.wait_condition(building, "held Full copy", 15)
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
        def signal(expected, action):
            response = data.inspect_process(self.allocation, expected, action)
            actions.append({"action": action, "pid": response["pid"], "start_ticks": response["start_ticks"]})

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            with ExitStack() as cleanup:
                for expected in secondaries:
                    cleanup.callback(signal, expected, "resume")
                    signal(expected, "pause")
                future = pool.submit(self.command, endpoint, "write/210", [210])
                def applied():
                    status, rpc = data.request(endpoint, "diagnostics")
                    return rpc if status == 200 and "210" in rpc["provider"]["markers"] else False
                rpc = runtime.wait_condition(applied, "Apply without quorum", 5)
                done, _ = concurrent.futures.wait([future], timeout=0.5)
                require(not done, "write completed without quorum")
                validate_held_apply(before["primary"]["rpc"], rpc)
                self.result["without_quorum"] = rpc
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
        after = self.wait("pending_failover", lambda v: runtime.epoch_of(v) > runtime.epoch_of(before)
                          and v["primary"]["endpoint"] != endpoint and v["primary"]["rpc"]["stable"] > pending["tail"])
        self.command(after["primary"]["endpoint"], "write/222", [222])
        final = self.wait("post_failover")
        for replica in final["replicas"]:
            self.process(replica)


def qualify(args):
    require(re.fullmatch(r"[a-z][a-z0-9-]{0,39}", args.name), "invalid onebox name")
    receipt = data.strict_json((args.bundle / "receipt.json").read_text())
    for name in FILES:
        require(runtime.digest(args.bundle / name) == receipt["sha256"][name], "bundle drift")
    owner = args.owner_file.read_text().strip().removeprefix("owner=")
    require(re.fullmatch(r"[a-f0-9]{32}", owner), "invalid allocation capability")
    allocation = runtime.Allocation(args.name, owner)
    token = uuid.uuid4().hex
    result = {"status": "FAIL", "build": receipt, "run_id": token, "sf_version": "11.8.121.4",
              "application": "fabric:/FubeTxn" + token, "type_name": "FubeTxn" + token + "Type",
              "version": "1.0", "container": allocation.container_id, "started": time.time(),
              "harness_sha256": runtime.digest(Path(__file__)),
              "observations": {}, "processes": [], "calls": [], "errors": [], "cleanup": {}}
    attempts = dict.fromkeys(("provision", "provision_completed", "create", "create_completed"), False)
    with args.report.open("x") as report:
        try:
            deploy(allocation, args.bundle, result, attempts)
            Workload(allocation, args.bundle, result).run()
        except Exception as error:
            result["errors"].append(str(error))
            raise
        finally:
            runtime.cleanup_deployment(allocation, result, attempts)
            result["finished"] = time.time()
            if not result["errors"] and "post_failover" in result["observations"]:
                result["status"] = "PASS"
            json.dump(result, report, indent=2)
    require(result["status"] == "PASS", str(result["errors"]))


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
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "build":
        build(args.bundle)
    else:
        qualify(args)


if __name__ == "__main__":
    main()
