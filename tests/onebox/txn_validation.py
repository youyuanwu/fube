"""Check the transaction workload against caller receipts and native observations."""

from tests.onebox import txn
from tests.onebox.shared import bundle, observer
from tests.onebox.shared.evidence import absence, exact, integer, interval, number, require, same, text


STAGES = ("deployment", "interleaved", "no_write_promotion", "pressure", "held_copy", "replacement_copy",
          "quorum_restored", "pending", "pending_failover", "post_failover")


def public_result(raw):
    """Keep deployment capabilities and private recovery records out of worker artifacts."""
    result = {key: raw[key] for key in (
        "application", "container", "started", "finished", "sf_version", "observations", "calls",
        "move", "access_loss", "held_destination", "quorum_actions", "without_quorum",
        "pending_without_quorum_seconds", "harness_sha256")}
    result["processes"] = [
        {**{k: p[k] for k in ("application", "node", "kind", "engine_name", "launcher_name", "native_pid",
                               "host", "engine_sha256", "launcher_sha256")},
         "captured": {k: p["captured"][k] for k in ("pid", "host", "start_ticks", "action", "classification",
                                                    "executable_sha256", "launcher_sha256", "native_libraries")}}
        for p in raw["processes"]]
    result.update({key + "_sha256": raw[key + "_sha256"] for key in bundle.SHARED_SCRIPTS})
    version = raw["deployment_versions"]["1.0"]
    result.update(source=raw["build"]["head"], binaries=raw["build"]["sha256"],
                  generation=version["original_type"]["native_generation"],
                  provision=version["outcomes"]["provision"], create=raw["deployment_outcomes"]["create"],
                  application_id=raw["original_application_identity"]["native_application_id"],
                  cleanup={key: raw["cleanup"][key] for key in (
                      "safe_owner_cleanup", "independent_absence", "image_store_uploads")})
    return result


def validate_processes(value, built):
    snapshots = value["observations"]
    secondary = [r for r in snapshots["replacement_copy"]["replicas"] if r["role"] == "ActiveSecondary"]
    replicas = snapshots["deployment"]["replicas"] + secondary + snapshots["post_failover"]["replicas"]
    inputs = built["inputs"]
    for expected, replica in zip(value["processes"], replicas, strict=True):
        captured, rpc = expected["captured"], replica["rpc"]
        require(expected["application"] == value["application"] and expected["node"] == replica["node"]
                and expected["kind"] == "rust" and expected["engine_name"] == txn.APP
                and expected["launcher_name"] == "launch.py"
                and captured["pid"] == expected["native_pid"] == rpc["pid"]
                and captured["host"] == expected["host"] == rpc["host"]
                and integer(captured["start_ticks"], 1) and captured["action"] == "inspect"
                and captured["classification"] == "native-free"
                and captured["executable_sha256"] == expected["engine_sha256"] == inputs["txn_app"]["sha256"]
                and captured["launcher_sha256"] == expected["launcher_sha256"] == inputs["txn_launcher"]["sha256"]
                and same(captured["native_libraries"], {"fabricruntime": False, "fabriccommon": False,
                                                       "fabricclient": False}), "transaction process identity")
    paused = {(p["captured"]["pid"], p["captured"]["start_ticks"]) for p in value["processes"][3:5]}
    actions = value["quorum_actions"]
    require(len(paused) == 2 and [a["action"] for a in actions] == ["pause", "pause", "resume", "resume"]
            and all({(a["pid"], a["start_ticks"]) for a in pair} == paused
                    for pair in (actions[:2], actions[2:])), "quorum interruption must resume the same processes")


def validate_behavior(value):
    stages = value["observations"]
    exact(stages, STAGES, "transaction observation inventory")
    service = value["application"] + "/Transactions"
    partition = stages["deployment"]["partition"]
    primary = {key: stage["primary"] for key, stage in stages.items()}
    require(text(partition) and all(v["service"] == service and v["partition"] == partition
                                    for v in stages.values()), "transaction partition drift")
    started, finished = interval(value, "started", "finished")
    require(len(value["calls"]) == 26, "transaction call inventory")
    calls = iter(value["calls"])
    commits = {}
    previous = None

    def call(stage, action, *markers):
        item = next(calls, None)
        require(item and item["action"] == action and item["endpoint"] == primary[stage]["endpoint"]
                and started <= item["time"] <= finished
                and item["outcome"] == ("committed" if markers else "accepted"), "transaction caller receipt")
        reply = item["reply"]
        if markers:
            require(integer(reply["transaction"], 1) and integer(reply["commit"], 1)
                    and reply["commit"] > max(commits.values(), default=0), "non-advancing caller commit")
            commits.update({str(m): reply["commit"] for m in markers})
        return reply

    def check(stage):
        nonlocal previous
        txn.validate(stages[stage], service, commits if stage != "deployment" else None, previous)
        rpc = primary[stage]["rpc"]
        placed = next(r["rpc"] for r in stages[stage]["replicas"] if r["role"] == "Primary")
        require(all(placed[k] == rpc[k] for k in ("node", "replica", "host", "pid", "partition", "role")),
                "resolved transaction primary mismatch")
        previous = rpc["provider"]
        return rpc

    check("deployment")
    registration = call("deployment", "register")
    first = call("deployment", "write/1", 1)
    opened = call("deployment", "begin/2")
    middle = call("deployment", "write/4", 4)
    end = call("deployment", "commit", 2, 3)
    ordinary = check("interleaved")
    markers = ordinary["provider"]["markers"]
    require(integer(registration["commit"], 1) and registration["commit"] < first["commit"]
            and opened["pending"] == end["transaction"] and opened["tail"] < middle["commit"] < end["commit"]
            and markers["2"][0] < markers["3"][0] < middle["commit"]
            and all(r["rpc"]["provider"]["unlocks"] == 4 and r["rpc"]["tail"] == ordinary["stable"]
                    for r in stages["interleaved"]["replicas"]), "interleaved Apply/commit/Unlock evidence")
    moved = check("no_write_promotion")
    move = value["move"]
    require(move["request"] == "MovePrimary" and move["native_request_completed"] is True
            and move["partition"] == partition and move["target"] == moved["node"] != ordinary["node"]
            and move["constraints"] == "enforced" and moved["stable"] > ordinary["tail"]
            and observer.epoch_of(stages["no_write_promotion"]) > observer.epoch_of(stages["interleaved"])
            and any(r["role"] == "ActiveSecondary" and r["address"] == primary["interleaved"]["endpoint"]
                    for r in stages["no_write_promotion"]["replicas"])
            and value["access_loss"]["outcome"] == "not-writable", "no-write promotion or access loss")
    for marker in range(5, 21):
        call("no_write_promotion", f"large/{marker}", marker)
    pressure = check("pressure")
    require(integer(pressure["provider"]["checkpoints"], 2), "transaction checkpoint pressure")
    for command in ("hold-copy", "release-copy"):
        require(call("pressure", command)["command"] == command, "copy control receipt")
    idle, deployed = value["held_destination"]["rpc"], value["held_destination"]["deployed"]
    original = {r["replica"] for r in stages["pressure"]["replicas"]}
    require(primary["held_copy"]["endpoint"] == primary["pressure"]["endpoint"]
            and primary["held_copy"]["rpc"]["provider"]["streams"] > pressure["provider"]["streams"]
            and any(r["status"] == "InBuild" and r["replica"] == idle["replica"] and r["node"] == idle["node"]
                    for r in stages["held_copy"]["replicas"])
            and idle["replica"] == deployed["replica_id"] and idle["replica"] not in original
            and idle["partition"] == deployed["partition_id"] == partition and idle["pid"] == deployed["host_process_id"]
            and idle["service"] == service and idle["service_address"] == deployed["address"]
            and idle["role"] == "IdleSecondary" and idle["readable"] is False and idle["writable"] is False,
            "interrupted copy destination not fenced")
    copied = check("replacement_copy")
    require(any(r["replica"] not in original | {idle["replica"]} and r["rpc"]["provider"]["copies"] > 0
                for r in stages["replacement_copy"]["replicas"]), "replacement copy missing")
    call("replacement_copy", "write/210", 210)
    held = value["without_quorum"]
    txn.validate_held_apply(copied, held)
    restored = check("quorum_restored")
    require(restored["host"] == held["host"] and restored["stable"] >= commits["210"]
            and restored["provider"]["unlocks"] == held["provider"]["unlocks"] + 1
            and same(restored["provider"]["markers"], held["provider"]["markers"])
            and {r["rpc"]["host"] for r in stages["replacement_copy"]["replicas"]}
            == {r["rpc"]["host"] for r in stages["quorum_restored"]["replicas"]}, "quorum restoration")
    pending = call("quorum_restored", "begin/220")
    before, after = check("pending"), check("pending_failover")
    require(integer(pending["pending"], 1) and before["pending"] == pending["pending"]
            and integer(pending["tail"], restored["tail"] + 1)
            and all(r["rpc"]["tail"] >= pending["tail"] for r in stages["pending"]["replicas"])
            and observer.epoch_of(stages["pending_failover"]) > observer.epoch_of(stages["pending"])
            and after["host"] != before["host"] and after["stable"] > pending["tail"]
            and after["pending"] is None
            and all(r["replica"] != before["replica"] for r in stages["pending_failover"]["replicas"]),
            "pending transaction failover")
    call("pending_failover", "write/222", 222)
    check("post_failover")
    require(next(calls, None) is None and len(commits) == 22, "unexpected transaction workload")


def validate_txn(report, built):
    require(type(report["version"]) is int and report["version"] == 1 and report["kind"] == "txn" and report["status"] == "PASS"
            and report["errors"] == [], "transaction receipt status")
    value = report["qualification"]
    inputs = built["inputs"]
    require(value["source"] == built["context"]["source"] and value["sf_version"] == "11.8.121.4"
            and value["container"] == report["allocation"]["container_id"]
            and report["manifest_sha256"] == inputs["txn_manifest"]["sha256"]
            and value["harness_sha256"] == inputs["txn_harness"]["sha256"]
            and all(value[key + "_sha256"] == inputs[key]["sha256"] for key in bundle.SHARED_SCRIPTS)
            and all(value["binaries"][name] == inputs[key]["sha256"] for name, key in (
                (txn.APP, "txn_app"), (txn.OBSERVER, "txn_observer"), ("launch.py", "txn_launcher"))),
            "transaction producer or allocation mismatch")
    clean = value["cleanup"]
    generation = value["generation"]
    require(value["create"] == value["provision"] == "accepted" and text(value["application_id"])
            and len(generation) == 3 and integer(generation[0]) and integer(generation[1], 1) and integer(generation[2], -1)
            and clean["safe_owner_cleanup"] is True and same(clean["independent_absence"], {
                "application": True, "types": {"1.0": True}, "uploads": {"1.0": True}}),
            "transaction deployment and independent cleanup")
    absence(clean["image_store_uploads"]["1.0"])
    require(value["access_loss"]["http_status"] == 503
            and value["access_loss"]["endpoint"] == value["observations"]["interleaved"]["primary"]["endpoint"]
            and number(value["pending_without_quorum_seconds"], 0.5), "old primary or pending caller evidence")
    validate_behavior(value)
    validate_processes(value, built)
    return {"allocation": report["allocation"], "timing": interval(value, "started", "finished"),
            "assertions": ["txn/volatile"]}
