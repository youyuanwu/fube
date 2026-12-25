"""V1 service placement, native observations and identified write ledger."""
from __future__ import annotations

import http.client
import json
import threading
import time
from typing import TYPE_CHECKING
import uuid
from urllib.parse import quote

from tests.onebox.shared import observer, process as processes
from tests.onebox.shared.commands import MAX_RESPONSE, require
from tests.onebox.shared.polling import TRANSIENT, NotReady, ready as require_ready

if TYPE_CHECKING:
    from tests.onebox.shared.data import Bundle


NODE_ENGINES = {
    "N0010": "native-classic-v1", "N0020": "rust", "N0030": "native-classic-v1",
    "N0040": "rust", "N0050": "rust",
}
MIXED_NODES = ("N0010", "N0020", "N0030")


def service_description(application: str, service: str, nodes: tuple[str, ...],
                        target: int = 3, minimum: int = 2) -> dict:
    require(service.startswith(application + "/") and all(node in NODE_ENGINES for node in nodes)
            and bool(nodes) and 1 <= minimum <= target <= len(nodes), "owned service placement")
    return {
        "ServiceKind": "Stateful", "ApplicationName": application, "ServiceName": service,
        "ServiceTypeName": "RustStatefulRuntimeType",
        # Azure SDK StatefulServiceDescription serializes byte[] as JSON integers.
        "InitializationData": list(b"fube-data-v1"),
        "PartitionDescription": {"PartitionScheme": "Singleton"},
        "HasPersistedState": False, "TargetReplicaSetSize": target, "MinReplicaSetSize": minimum,
        "ServicePackageActivationMode": "SharedProcess",
        "PlacementConstraints": " || ".join(f"NodeName == {node}" for node in nodes),
    }


POST_SERVICE = r"""
import json,sys,urllib.request
body=sys.argv[2].encode("utf-8")
request=urllib.request.Request("http://127.0.0.1:19080"+sys.argv[1],data=body,
    headers={"Content-Type":"application/json"},method="POST")
with urllib.request.urlopen(request,timeout=30) as response:
    if response.status!=202: raise RuntimeError("service create expected HTTP 202")
    data=response.read(65537)
    if len(data)>65536: raise RuntimeError("management response bound")
    print(json.dumps({"http_status":response.status,"body":data.decode()}))
"""


def create_data_service(allocation, application: str, service: str, nodes: tuple[str, ...],
                        target: int = 3, minimum: int = 2) -> dict:
    sid = application.removeprefix("fabric:/").replace("/", "~")
    description = service_description(application, service, nodes, target, minimum)
    result = json.loads(allocation.execute("python3", "-c", POST_SERVICE,
        f"/Applications/{quote(sid, safe='')}/$/GetServices/$/Create?api-version=6.0",
        json.dumps(description), timeout=40))
    return {"request": description, "response": result}


def native_uuid(value: str) -> str:
    require(type(value) is str, "native UUID must be a string")
    parsed = uuid.UUID(value)
    require(parsed.int != 0 and str(parsed) == value.lower(), "canonical nonzero native UUID required")
    return str(parsed)


def native_snapshot(bundle: Bundle, service: str) -> dict:
    return observer.snapshot(bundle.observer, service, limit=MAX_RESPONSE)


def identity(replica: dict) -> tuple:
    rpc = replica["rpc"]
    return replica["node"], replica["replica"], rpc["incarnation"], rpc["engine_incarnation"], rpc["host"], rpc["pid"]


def assert_data(value: dict, service: str, mixed: bool, target: int = 3, minimum: int = 2,
                *, require_full: bool = True) -> dict:
    require(value.get("observer") == "fube-client" and value.get("service") == service,
            "native data service identity")
    native = value["native_partition"]
    require_ready(native["target"] == target and native["minimum"] == minimum and native["status"] == "Ready",
                  "native partition is not ready at its actual requested size")
    ready = [replica for replica in value["replicas"] if replica["status"] == "Ready"]
    require_ready((len(ready) == target if require_full else minimum <= len(ready) <= target)
                  and sum(r["role"] == "Primary" for r in ready) == 1, "native role/placement cardinality")
    require(len({r["node"] for r in ready}) == len(ready)
            and len({r["replica"] for r in ready}) == len(ready), "duplicate native placement")
    kinds = set()
    for replica in ready:
        rpc, deployed = replica["rpc"], replica["deployed"]
        require_ready(replica["role"] in {"Primary", "ActiveSecondary"}, "inactive ready data replica")
        role = replica["role"]
        kind = NODE_ENGINES.get(replica["node"]) if mixed else "rust"
        require(kind is not None and (not mixed or replica["node"] in MIXED_NODES), "unexpected engine placement")
        kinds.add(kind)
        require(rpc.get("profile") == "fube-data-v1" and rpc.get("engine_kind") == kind
                and rpc["partition"] == value["partition"] and rpc["replica"] == replica["replica"]
                and rpc["node"] == replica["node"] and rpc["pid"] == deployed["host_process_id"]
                and rpc["service_address"] == replica["address"]
                and deployed["service_type_name"] == "RustStatefulRuntimeType"
                and rpc.get("host") and rpc.get("engine_incarnation"), "native deployment/data HTTP identity mismatch")
        require_ready(rpc["role"] == rpc["current_role"] == role, "native and service roles have not converged")
        if "service" in rpc:
            require(rpc["service"] == service, "HTTP service mismatch")
        epoch = rpc["native_epoch"]
        if kind == "native-classic-v1" and role == "ActiveSecondary":
            # This is the last PUBLIC provider callback, not the native
            # replicator's current epoch. Initial same-epoch replication need
            # never call UpdateEpoch; later callbacks may lag FM until a barrier.
            # Preserve null/older observations; never invent a current epoch.
            if epoch is not None:
                require(isinstance(epoch, dict) and type(epoch.get("data_loss_number")) is int
                        and type(epoch.get("configuration_number")) is int
                        and epoch["data_loss_number"] >= 0 and epoch["configuration_number"] >= 0
                        and (epoch["data_loss_number"], epoch["configuration_number"] & ~0xFFFFFFFF)
                        <= (native["epoch"]["data_loss"], native["epoch"]["configuration"]),
                        "native provider callback epoch is invalid or ahead of authority")
        else:
            require_ready(isinstance(epoch, dict) and type(epoch.get("data_loss_number")) is int
                          and type(epoch.get("configuration_number")) is int
                          and (epoch["data_loss_number"], epoch["configuration_number"] & ~0xFFFFFFFF)
                          == observer.epoch_of(value), "native projected/full epoch mismatch")
        require(not rpc["engine"]["fault"] and not rpc["pump_fault"], "data provider/engine faulted")
        require_ready(not rpc["state"]["copy_in_progress"] and rpc["engine"]["copy_done"]
                      and not rpc["engine"]["closed"], "data provider/engine not ready")
        if kind == "rust":
            require_ready(rpc["replicator_role"] == role, "Rust replicator role has not converged")
            require(isinstance(rpc["replication_address"], str)
                    and not rpc["replication_address"].startswith("http")
                    and rpc["replication_address"] != replica["address"], "Rust data/control separation")
        else:
            # Native EndOpen belongs to RA. Null is honest; opening twice is not.
            require(rpc["replicator_role"] is None and rpc["replication_address"] is None,
                    "native fixture invented a public EndOpen observation")
            settings, requested = rpc["native_settings"], rpc["requested_native_settings"]
            require(isinstance(settings, dict) and not rpc["native_settings_error"]
                    and settings["require_service_ack"] in (True, 1)
                    and requested["require_service_ack"] is True
                    and type(requested["require_service_ack_flag"]) is int
                    and requested["require_service_ack_flag"] > 0
                    and settings["flags"] & requested["require_service_ack_flag"]
                        == requested["require_service_ack_flag"], "effective native RequireServiceAck flag missing")
        if role == "Primary":
            require_ready(replica["service_http_status"] == 200 and rpc["read_status"] == "Granted"
                          and rpc["write_status"] == "Granted", "native primary access is not granted")
        else:
            require_ready(replica["service_http_status"] == 503, "secondary serves authoritative reads")
    require(not require_full or not mixed or target != 3 or kinds == {"rust", "native-classic-v1"},
            "actual partition is not mixed")
    primary = value["primary"]
    placed = next(r for r in ready if r["role"] == "Primary")
    require(primary["resolver"] == "fube-client", "unexpected primary resolver")
    require_ready(primary["endpoint"] == placed["address"] and primary["native_pid"] == placed["rpc"]["pid"]
                  and all(primary["rpc"][key] == placed["rpc"][key]
                          for key in ("partition", "replica", "incarnation", "node", "host", "pid")),
                  "native primary resolver/deployed code/data identity mismatch")
    return value


class Ledger:
    """Keep accepted identities/sequences even when their HTTP result is lost."""
    def __init__(self):
        self.records: dict[str, dict] = {}

    def mutation(self, request_id: str) -> dict:
        if request_id not in self.records:
            self.records[request_id] = {
                "id": request_id, "key": "key-" + request_id, "value": "value-" + request_id,
                "sequence": None, "committed": False, "attempts": [],
            }
        return self.records[request_id]

    def reply(self, record: dict, status: int, reply: dict) -> str:
        require(reply.get("request_id") == record["id"], "write response ID mismatch")
        outcome = reply.get("outcome")
        require((status, outcome) in {(200, "committed"), (202, "ambiguous"), (503, "rejected")},
                "write HTTP status/outcome mismatch")
        sequence = reply.get("sequence")
        require((outcome == "rejected" and sequence is None) or
                (outcome != "rejected" and type(sequence) is int and sequence > 0),
                "accepted nonzero write sequence/rejection mismatch")
        if sequence is not None:
            require(record["sequence"] in (None, sequence), "identified retry changed its accepted sequence")
            require(not any(other["id"] != record["id"] and other["sequence"] == sequence
                            for other in self.records.values()), "different IDs share a sequence")
            record["sequence"] = sequence
        record["committed"] |= outcome == "committed"
        record["attempts"].append({"at": time.monotonic(), "http_status": status, "reply": reply})
        return outcome

    def coherent(self, value: dict) -> bool:
        try:
            self.compare(value)
        except NotReady:
            return False
        return True

    def compare(self, value: dict, *, allow_extra: bool = False) -> dict:
        snapshots = [replica["rpc"]["state"] for replica in value["replicas"] if replica["status"] == "Ready"]
        require(bool(snapshots), "no independently observed providers")
        results = snapshots[0]["results"]
        for record in self.records.values():
            observed = results.get(record["id"])
            if record["sequence"] is not None:
                require_ready(observed is not None, "accepted/acknowledged ledger ID missing")
                require(observed == record["sequence"], "accepted/acknowledged ledger sequence changed")
            elif observed is not None:
                require(type(observed) is int and observed > 0, "observed accepted sequence")
                record["sequence"] = observed
        ordered = sorted((r for r in self.records.values() if r["sequence"] is not None),
                         key=lambda r: r["sequence"])
        expected_results = {r["id"]: r["sequence"] for r in ordered}
        expected_values = {r["key"]: r["value"] for r in ordered}
        require(len({r["sequence"] for r in ordered}) == len(ordered), "nonunique accepted sequences")
        for snapshot in snapshots:
            require_ready(not snapshot["copy_in_progress"] and snapshot["results"] == results
                          and snapshot["values"] == snapshots[0]["values"]
                          and snapshot["last"] == snapshots[0]["last"], "provider maps/ledgers/progress differ")
            if not allow_extra:
                require(snapshot["results"] == expected_results and snapshot["values"] == expected_values,
                        "independent provider map/ledger differs from identified workload")
        return {"successful": sum(r["committed"] for r in ordered), "accepted": len(ordered),
                "last": snapshots[0]["last"], "results": expected_results, "values": expected_values}


class Client:
    def __init__(self, bundle: Bundle, service: str, mixed: bool, ledger: Ledger,
                 target: int = 3, minimum: int = 2):
        self.bundle, self.service, self.mixed, self.ledger = bundle, service, mixed, ledger
        self.target, self.minimum = target, minimum
        self.endpoint: str | None = None

    def refresh(self) -> dict:
        observed = assert_data(native_snapshot(self.bundle, self.service), self.service, self.mixed,
                               self.target, self.minimum, require_full=False)
        self.endpoint = observed["primary"]["endpoint"]
        return observed

    def write(self, request_id: str, timeout: float = 40, stop: threading.Event | None = None) -> dict:
        record = self.ledger.mutation(request_id)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            require(stop is None or not stop.is_set(), "owned write workload cancelled")
            if self.endpoint is None:
                try:
                    self.refresh()
                except TRANSIENT as error:
                    record["attempts"].append({"at":time.monotonic(),"outcome":"observation_unavailable",
                                               "error":str(error)})
                    time.sleep(.1)
                    continue
            try:
                status, reply = observer.request(self.endpoint, "write",
                                        {key: record[key] for key in ("id", "key", "value")})
                outcome = self.ledger.reply(record, status, reply)
                if outcome == "committed":
                    return record
                if outcome == "rejected" and record["sequence"] is None:
                    # Only definite pre-admission rejection allows a fresh attempt.
                    self.endpoint = None
                else:
                    # An accepted operation is never undone. Same ID/sequence only.
                    time.sleep(0.1)
                    self.endpoint = None
            except (OSError, http.client.HTTPException) as error:
                record["attempts"].append({"at": time.monotonic(), "outcome": "ambiguous_transport",
                                           "error": str(error)})
                self.endpoint = None
        last = record["attempts"][-1] if record["attempts"] else None
        raise RuntimeError(f"identified write remains unresolved: {request_id}, "
                           f"sequence={record['sequence']}, last_attempt={last}")


def process_expected(allocation, bundle: Bundle, service: str, replica: dict, mixed: bool) -> dict:
    package_info = processes.deployed_code_package(allocation, service, replica)
    kind = NODE_ENGINES[replica["node"]] if mixed else "rust"
    engine = bundle.binary(kind)
    launcher_name = "launch-mixed.py" if mixed else engine.name
    artifacts = bundle.metadata["artifacts"]
    return {
        **processes.expected(service, replica, package_info, kind=kind, engine=engine.name,
                             engine_sha256=artifacts["bin/" + engine.name]["sha256"], launcher=launcher_name,
                             launcher_sha256=artifacts[("launchers/" if mixed else "bin/") + launcher_name]["sha256"]),
        "native_entry_point_instance": package_info["MainEntryPoint"]["InstanceId"],
        "native_code_version": package_info["Version"], "native_query": package_info,
    }


class MissingEvidence(RuntimeError):
    """Executed work is retained, but a required independent observation is absent."""


def stable_data(before: dict, after: dict) -> None:
    require(before["service"] == after["service"] and before["partition"] == after["partition"]
            and before["native_partition"] == after["native_partition"],
            "negative probe changed native service/partition/full epoch/configuration")
    original = {identity(replica): replica for replica in before["replicas"]}
    current = {identity(replica): replica for replica in after["replicas"]}
    require(original.keys() == current.keys(), "negative probe replaced a native/engine identity")
    for key, replica in original.items():
        other = current[key]
        require(all(replica[field] == other[field] for field in ("role", "status", "address"))
                and replica["rpc"]["native_epoch"] == other["rpc"]["native_epoch"],
                "negative probe changed a native role/route/full epoch")
        require(replica["rpc"]["state"] == other["rpc"]["state"]
                and replica["rpc"]["engine"]["progress"] == other["rpc"]["engine"]["progress"],
                "negative probe changed actual provider contents/ledger/progress or engine progress")
