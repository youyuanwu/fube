"""V1 auxiliary service ownership, native data-loss operations and provider reconciliation."""
from __future__ import annotations

import concurrent.futures
import http.client
import sys
import time
from typing import TYPE_CHECKING
from urllib.parse import quote, urlencode, urlsplit
import uuid

from tests.onebox.native_data.client import (
    MIXED_NODES, NODE_ENGINES, Client, Ledger, assert_data, create_data_service, identity, native_uuid, stable_data,
)
from tests.onebox.shared import deployment, observer, runtime
from tests.onebox.shared.commands import require, strict_json
from tests.onebox.shared.polling import wait_condition

if TYPE_CHECKING:
    from tests.onebox.native_data.workload import Qualification


NATIVE_MANAGEMENT = r"""
import json,sys,urllib.error,urllib.request
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        raise RuntimeError("native management redirect refused")
method,path=sys.argv[1:]
request=urllib.request.Request("http://127.0.0.1:19080"+path,
    data=b"" if method=="POST" else None,method=method)
try:
    response=urllib.request.build_opener(NoRedirect).open(request,timeout=10)
except urllib.error.HTTPError as error:
    response=error
with response:
    body=response.read(4194305)
    if len(body)>4194304: raise RuntimeError("native management response bound")
    try:
        value=json.loads(body) if body else None
    except (ValueError,UnicodeError):
        value={"non_json_body":body[:4096].decode("utf-8",errors="replace")}
    print(json.dumps({"http_status":response.code,"body":value}))
"""


def native_management(allocation, method: str, path: str) -> dict:
    require(method in {"GET", "POST"} and path.startswith("/") and not path.startswith("//")
            and not urlsplit(path).netloc and not urlsplit(path).fragment,
            "bounded local native management request")
    reply = strict_json(allocation.execute("python3", "-c", NATIVE_MANAGEMENT, method, path, timeout=15))
    require(type(reply) is dict and set(reply) == {"http_status", "body"}
            and type(reply["http_status"]) is int, "native management response schema")
    return reply


def native_success(reply: dict, status: int, description: str):
    require(reply["http_status"] == status,
            f"required native {description} API failed: HTTP {reply['http_status']}: {reply['body']}")
    return reply["body"]


def service_path(service: str) -> str:
    require(service.startswith("fabric:/") and len(service) > len("fabric:/"), "native service URI required")
    return "/Services/" + quote(service.removeprefix("fabric:/").replace("/", "~"), safe="")


def fas_path(service: str, partition: str, operation_id: str, action: str) -> str:
    require(action in {"StartDataLoss", "GetDataLossProgress", "Cancel"}, "unsupported native FAS action")
    parameters = {"api-version": "6.0", "OperationId": native_uuid(operation_id)}
    if action == "Cancel":
        parameters["Force"] = "false"
        prefix = "/Faults/$/Cancel"
    else:
        prefix = "/Faults" + service_path(service) + "/$/GetPartitions/" + native_uuid(partition) + "/$/" + action
        if action == "StartDataLoss":
            parameters["DataLossMode"] = "PartialDataLoss"
    return prefix + "?" + urlencode(parameters)


FAS_TERMINAL = {"Completed", "Faulted", "Cancelled", "ForceCancelled"}


def fas_state(body: dict, operation: dict, *, completed_required: bool = True) -> str:
    # Native httpgateway/InvokeDataLossProgress.h and management/FaultAnalysisService/
    # InvokeDataLossResult.h, SelectedPartition.h, TestCommandProgressState.h at
    # service-fabric 51a7703a1f83749a9234d3ceb4296d8622e42cca define this JSON.
    require(type(body) is dict and body.get("State") in FAS_TERMINAL | {"Running", "RollingBack"},
            "required native FAS progress schema/state unavailable")
    state = body["State"]
    if state == "Completed":
        result = body.get("InvokeDataLossResult")
        require(type(result) is dict and type(result.get("ErrorCode")) is int and result["ErrorCode"] == 0,
                "native FAS completed with a missing/nonzero result ErrorCode")
        selected = result.get("SelectedPartition")
        require(type(selected) is dict and selected.get("ServiceName") == operation["service"]
                and native_uuid(selected.get("PartitionId")) == operation["partition"],
                "native FAS result selected a different owned service/partition")
    if completed_required:
        require(state not in FAS_TERMINAL - {"Completed"}, f"required native FAS operation ended {state}: {body}")
    require(state != "ForceCancelled", "native FAS force cancellation cannot establish transport cleanup")
    return state


def poll_fas(allocation, operation: dict, *, timeout: float = 240, cancelling: bool = False) -> dict:
    require(0 < timeout <= 300, "bounded native FAS polling timeout")
    deadline = time.monotonic() + timeout
    samples = operation.setdefault("progress", [])
    for _ in range(301):
        if time.monotonic() >= deadline:
            break
        reply = native_management(allocation, "GET", fas_path(
            operation["service"], operation["partition"], operation["operation_id"], "GetDataLossProgress"))
        body = native_success(reply, 200, "GetDataLossProgress")
        samples.append({"at": time.time(), "reply": reply})
        require(len(samples) <= 610, "bounded native FAS progress inventory")
        state = fas_state(body, operation, completed_required=False)
        operation["state"] = state
        if not cancelling:
            fas_state(body, operation)
        if state in FAS_TERMINAL:
            operation["native_cleanup_terminal"] = True
            return body
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise RuntimeError("required native FAS operation did not reach a cleanup-terminal state within bounded polling")


def cancel_fas(allocation, operation: dict) -> None:
    if operation.get("native_cleanup_terminal"):
        return
    # The UUID was minted and recorded before StartDataLoss; cancellation never
    # targets a command discovered by name or another user's command inventory.
    try:
        reply = native_management(allocation, "GET", fas_path(
            operation["service"], operation["partition"], operation["operation_id"], "GetDataLossProgress"))
        operation["cleanup_query"] = reply
        if reply["http_status"] == 404 and isinstance(reply["body"], dict) and (
                reply["body"].get("Error", {}).get("Code") == "FABRIC_E_TEST_COMMAND_OPERATION_ID_NOT_FOUND"):
            require(operation.get("start_http_status") != 202, "accepted native FAS operation disappeared before cleanup")
            operation.update(state="Absent", native_cleanup_terminal=True)
            return
        body = native_success(reply, 200, "GetDataLossProgress cleanup")
        state = fas_state(body, operation, completed_required=False)
        operation["state"] = state
        if state in FAS_TERMINAL:
            operation["native_cleanup_terminal"] = True
            return
    except Exception as error:
        operation["cleanup_query_error"] = f"{type(error).__name__}: {error}"
    operation["cancel_requested"] = True
    reply = native_management(allocation, "POST", fas_path(
        operation["service"], operation["partition"], operation["operation_id"], "Cancel"))
    operation["cancel_reply"] = reply
    # Completion can race cancellation. Only a terminal progress observation,
    # never the cancellation response alone, establishes cleanup.
    if reply["http_status"] != 200:
        operation["cancel_error"] = f"required native CancelTestCommand API failed: {reply}"
    poll_fas(allocation, operation, timeout=90, cancelling=True)


def data_loss_invariants(before: dict, after: dict, ledger: Ledger, changed: bool, boundary: int = 5) -> Ledger:
    require(before["service"] == after["service"] and before["partition"] == after["partition"],
            "native data loss changed the owned service/partition")
    require(after["native_partition"]["epoch"]["data_loss"] > before["native_partition"]["epoch"]["data_loss"],
            "actual native full data-loss epoch did not advance")
    original = {identity(replica): replica for replica in before["replicas"]}
    survivors = [replica for replica in after["replicas"] if identity(replica) in original]
    require(survivors and any(identity(replica) not in original for replica in after["replicas"]),
            "native partial data loss requires an original survivor and a copied replacement")
    reconciled = Ledger()
    for key, record in ledger.records.items():
        require(record["committed"] and type(record["sequence"]) is int, "auxiliary seed lacked quorum success")
        if not changed or record["sequence"] <= boundary:
            reconciled.records[key] = dict(record)
    expected_last = boundary if changed else before["primary"]["rpc"]["state"]["last"]
    require(len(ledger.records) >= 20 and sorted(record["sequence"] for record in ledger.records.values())
            == list(range(1, len(ledger.records) + 1)), "fresh auxiliary requires at least 20 contiguous acknowledged writes")
    reconciled.compare(after)
    callbacks = []
    for replica in after["replicas"]:
        state = replica["rpc"]["state"]
        require(state["last"] == expected_last and state["history_count"] == len(reconciled.records),
                "provider retained a divergent tail or lied about reconciled progress/history")
        for field in ("data_loss_calls", "data_loss_changed_calls"):
            require(type(state.get(field)) is int and state[field] >= 0, "actual native data-loss callback counters required")
        require(state["data_loss_changed_calls"] <= state["data_loss_calls"], "invalid provider callback counters")
        require("last_data_loss_boundary" in state and (
                    state["last_data_loss_boundary"] is None or
                    type(state["last_data_loss_boundary"]) is int and state["last_data_loss_boundary"] >= 0),
                "actual provider last native data-loss boundary telemetry required")
        if changed and state["data_loss_changed_calls"]:
            require(state["last_data_loss_boundary"] == boundary, "native changed callback used the wrong provider boundary")
        if not changed:
            require(state["data_loss_changed_calls"] == 0 and state["last_data_loss_boundary"] is None,
                    "unarmed native OnDataLoss incorrectly changed provider state")
        old = original.get(identity(replica))
        if old is not None:
            previous = old["rpc"]["state"]
            require(state["data_loss_calls"] >= previous["data_loss_calls"]
                    and state["data_loss_changed_calls"] >= previous["data_loss_changed_calls"],
                    "provider callback counters reset within a surviving lifetime")
            if state["data_loss_calls"] > previous["data_loss_calls"]:
                callbacks.append(replica)
                if changed:
                    require(state["data_loss_changed_calls"] > previous["data_loss_changed_calls"]
                            and state["last_data_loss_boundary"] == boundary,
                            "armed actual native survivor callback did not report Changed=true at the boundary")
        if replica["rpc"]["engine_kind"] == "native-classic-v1":
            require(replica["rpc"]["native_current_progress"] == expected_last,
                    "native replicator progress differs from its actual reconciled provider")
    require(callbacks, "no actual native OnDataLoss callback increment on a queried original surviving provider")
    if any(replica["rpc"]["engine_kind"] == "native-classic-v1" for replica in before["replicas"]):
        require(before["native_partition"]["target"] == 3 and before["native_partition"]["minimum"] == 2
                and len(before["replicas"]) == 3
                and {replica["node"] for replica in before["replicas"]} == set(MIXED_NODES)
                and before["primary"]["rpc"]["node"] == "N0020"
                and before["primary"]["rpc"]["engine_kind"] == "rust",
                "mixed partial loss requires three ready replicas with the Rust primary selected for removal")
        require(len(survivors) == 1 and survivors[0]["rpc"]["engine_kind"] == "native-classic-v1"
                and after["primary"]["rpc"]["engine_kind"] == "native-classic-v1"
                and any(replica["role"] == "Primary" for replica in callbacks),
                "mixed partial loss did not establish the original native survivor as the new primary with an actual callback")
    primary = after["primary"]["rpc"]
    if primary["engine_kind"] == "rust":
        require(primary["engine"]["progress"]["assigned"] == expected_last
                and primary["engine"]["progress"]["applied"] == expected_last,
                "Rust primary queue did not reset to authoritative provider progress")
    return reconciled


class DataLoss:
    def __init__(self, workload: Qualification, original_application: deployment.ApplicationIdentity | None):
        self.workload = workload
        self.allocation = workload.allocation
        self.original_application = original_application
        self.auxiliaries: list[dict] = []

    def guard_application(self) -> None:
        original = self.original_application
        require(original is not None and original.name == self.workload.result["application"],
                "auxiliary mutation requires the originally captured native application/capability")
        require(deployment.native_application_identity(self.allocation, original.name, original.type_identity,
                                                       original.capability) == original,
                "original native application instance/capability drift; no auxiliary mutation authorized")

    def auxiliary_partition(self, auxiliary: dict, *, allow_absent: bool = False) -> str | None:
        service = auxiliary["service"]
        require(service.startswith(self.workload.result["application"] + "/DataLoss")
                and service != self.workload.service, "data loss is restricted to this run's auxiliary service")
        if allow_absent:
            description = native_management(self.allocation, "GET",
                deployment.application_path(self.workload.result["application"]) + "/$/GetServices/"
                + quote(service.removeprefix("fabric:/").replace("/", "~"), safe="")
                + "?api-version=6.0")
            if description["http_status"] == 204 and description["body"] is None:
                return None
            if description["http_status"] == 404 and isinstance(description["body"], dict) and (
                    description["body"].get("Error", {}).get("Code") in {
                        "FABRIC_E_SERVICE_DOES_NOT_EXIST", "FABRIC_E_APPLICATION_NOT_FOUND"}):
                return None
            body = native_success(description, 200, "owned auxiliary service absence/identity")
            require(isinstance(body, dict) and body.get("Name") == service and body.get("ServiceKind") == "Stateful",
                    "native auxiliary service resource identity drift")
        reply = native_management(self.allocation, "GET",
                                  service_path(service) + "/$/GetPartitions?api-version=6.0")
        if allow_absent and reply["http_status"] == 404 and isinstance(reply["body"], dict) and (
                reply["body"].get("Error", {}).get("Code") == "FABRIC_E_SERVICE_DOES_NOT_EXIST"):
            return None
        body = native_success(reply, 200, "owned auxiliary partition query")
        partitions = body if isinstance(body, list) else body.get("Items") if isinstance(body, dict) else None
        require(isinstance(partitions, list) and len(partitions) == 1
                and not (isinstance(body, dict) and body.get("ContinuationToken")),
                "owned auxiliary singleton partition query incomplete/ambiguous")
        item = partitions[0]
        require(item.get("ServiceKind") == "Stateful" and isinstance(item.get("PartitionInformation"), dict),
                "owned auxiliary partition is not a native stateful service")
        partition = native_uuid(item["PartitionInformation"].get("Id"))
        if auxiliary.get("partition") is not None:
            require(partition == auxiliary["partition"], "auxiliary name reused with a different native partition; retain")
        return partition

    @staticmethod
    def remember_auxiliary(auxiliary: dict, value: dict) -> None:
        require(value["service"] == auxiliary["service"] and value["partition"] == auxiliary["partition"],
                "auxiliary observation identity drift")
        for replica in value["replicas"]:
            endpoint = replica.get("address")
            if endpoint and endpoint not in auxiliary["original_routes"]:
                auxiliary["original_routes"].append(endpoint)

    def create_auxiliary(self, changed: bool, evidence: dict) -> dict:
        self.guard_application()
        service = self.workload.result["application"] + "/DataLoss" + ("Changed" if changed else "Unchanged") + uuid.uuid4().hex
        require(not any(item["name"] == service for item in runtime.items(self.allocation.sf(
            "service", "list", "--application-id", self.workload.result["application"].removeprefix("fabric:/")))),
            "minted auxiliary service collision; no adoption")
        # CI may dispatch the complete full-data chain separately from hardened
        # legacy. It must retain full's auxiliary topology, not mixed's variant.
        auxiliary_mixed = self.workload.mixed and self.workload.result.get("profile") not in {"full", "native-data"}
        nodes = (MIXED_NODES if auxiliary_mixed else
                 tuple(node for node, kind in NODE_ENGINES.items() if kind == "rust") if self.workload.mixed else tuple(NODE_ENGINES))
        auxiliary = {"service": service, "partition": None, "changed": changed,
                     "target": 3, "minimum": 2, "mixed": auxiliary_mixed, "eligible_nodes": nodes,
                     "application_native_id": self.original_application.native_application_id,
                     "original_routes": [], "create_state": "requested", "cleanup": {}}
        # A lost create response must remain visible to the original-app cleanup.
        self.auxiliaries.append(auxiliary)
        self.workload.result.setdefault("auxiliary_data_services", []).append(auxiliary)
        evidence["auxiliary"] = auxiliary
        auxiliary["create"] = create_data_service(
            self.allocation, self.workload.result["application"], service, nodes, auxiliary["target"], auxiliary["minimum"])
        auxiliary["create_state"] = "accepted"
        value = self.workload.wait(service=service, target=auxiliary["target"], minimum=auxiliary["minimum"],
                          mixed=auxiliary_mixed, capture=evidence)
        self.guard_application()
        auxiliary["partition"] = self.auxiliary_partition(auxiliary)
        native_uuid(auxiliary["partition"])
        self.remember_auxiliary(auxiliary, value)
        evidence["initial_observation"] = value
        return auxiliary

    def move_auxiliary_primary(self, auxiliary: dict, before: dict, target_node: str,
                               seed: Ledger, evidence: dict) -> dict:
        self.guard_application()
        require(auxiliary["application_native_id"] == self.original_application.native_application_id
                and self.auxiliary_partition(auxiliary) == before["partition"],
                "native MovePrimary requires the original application's owned auxiliary partition")
        service = auxiliary["service"]
        assert_data(before, service, auxiliary["mixed"], auxiliary["target"], auxiliary["minimum"])
        targets = [replica for replica in before["replicas"]
                   if replica["role"] == "ActiveSecondary" and replica["status"] == "Ready"
                   and replica["node"] in auxiliary["eligible_nodes"]]
        selected = next((replica for replica in targets if replica["node"] == target_node), None)
        require(selected is not None, "auxiliary MovePrimary requires an observed eligible ActiveSecondary")
        evidence.update(service=service, partition=auxiliary["partition"],
                        application_native_id=auxiliary["application_native_id"], before=before,
                        target=target_node, eligible_targets=[{
                            "identity": identity(replica), "node": replica["node"], "role": replica["role"],
                            "engine_kind": replica["rpc"]["engine_kind"], "epoch": replica["rpc"]["native_epoch"]}
                            for replica in targets])
        evidence["move_request"] = observer.move_primary(self.workload.bundle.observer, service, before, target_node)
        original = {identity(replica) for replica in before["replicas"]}
        def settled(value):
            require(value["partition"] == auxiliary["partition"], "auxiliary MovePrimary partition identity drift")
            seed.compare(value)
            return (value["primary"]["rpc"]["node"] == target_node
                    and observer.epoch_of(value) > observer.epoch_of(before)
                    and {identity(replica) for replica in value["replicas"]} == original
                    and all(replica["rpc"]["state"]["last"] == 20
                            and (replica["role"] == "Primary"
                                 or replica["rpc"]["engine"]["progress"]["applied"] == 20)
                            and (replica["rpc"]["engine_kind"] != "native-classic-v1"
                                 or replica["rpc"]["native_current_progress"] == 20)
                            for replica in value["replicas"]))
        after = self.workload.wait(service=service, target=auxiliary["target"], minimum=auxiliary["minimum"],
                          mixed=auxiliary["mixed"], capture=evidence, accept=settled)
        assert_data(after, service, auxiliary["mixed"], auxiliary["target"], auxiliary["minimum"])
        require(settled(after), "auxiliary MovePrimary did not settle with all 20 writes applied in the original lifetimes")
        self.remember_auxiliary(auxiliary, after)
        evidence["after"] = after
        return after

    def cleanup_auxiliary(self, auxiliary: dict) -> None:
        cleanup = auxiliary["cleanup"]
        if auxiliary.get("fas"):
            cancel_fas(self.allocation, auxiliary["fas"])
        if cleanup.get("native_absence_confirmed"):
            self.retired_auxiliary_routes(auxiliary)
            return
        self.guard_application()
        require(auxiliary["application_native_id"] == self.original_application.native_application_id,
                "auxiliary was not created under the captured original native application")
        require(auxiliary.get("partition") is not None,
                "partial auxiliary creation has no captured partition; original-app cleanup required")
        partition = self.auxiliary_partition(auxiliary, allow_absent=True)
        if partition is not None:
            cleanup["delete_requested"] = True
            self.allocation.sf("service", "delete", "--service-id",
                               auxiliary["service"].removeprefix("fabric:/").replace("/", "~"))
        wait_condition(lambda: self.auxiliary_partition(auxiliary, allow_absent=True) is None,
                               "original auxiliary native absence", timeout=60)
        cleanup["native_absence_confirmed"] = True
        self.retired_auxiliary_routes(auxiliary)

    @staticmethod
    def retired_auxiliary_routes(auxiliary: dict) -> None:
        require(auxiliary["cleanup"].get("native_absence_confirmed") is True,
                "original auxiliary route retirement requires independent native absence")
        observations = []
        auxiliary["cleanup"]["original_routes_retired"] = False
        auxiliary["cleanup"]["retired_routes"] = observations
        for endpoint in auxiliary["original_routes"]:
            try:
                status, body = observer.request(endpoint)
                observations.append({"endpoint": endpoint, "http_status": status, "body": body})
                require(status in (404, 503), "deleted auxiliary retained a usable original route")
            except (OSError, http.client.HTTPException) as error:
                observations.append({"endpoint": endpoint, "unreachable_after_native_absence": str(error)})
        auxiliary["cleanup"]["original_routes_retired"] = True

    def cleanup_auxiliaries(self) -> list:
        outcomes = []
        for auxiliary in self.auxiliaries:
            try:
                self.cleanup_auxiliary(auxiliary)
                outcomes.append({"service": auxiliary["service"], "cleanup": auxiliary["cleanup"]})
            except Exception as error:
                auxiliary["cleanup"]["error"] = f"{type(error).__name__}: {error}"
                outcomes.append({"service": auxiliary["service"], "error": auxiliary["cleanup"]["error"]})
        return outcomes

    def pending_operations(self) -> list[dict]:
        return [auxiliary["fas"] for auxiliary in self.auxiliaries
                if auxiliary.get("fas") and not auxiliary["fas"].get("native_cleanup_terminal")]

    def confirm_auxiliaries_absent(self) -> None:
        for auxiliary in self.auxiliaries:
            require(self.auxiliary_partition(auxiliary, allow_absent=True) is None,
                    "auxiliary remains after original-app cleanup")
            auxiliary["cleanup"]["native_absence_confirmed"] = True
            self.retired_auxiliary_routes(auxiliary)

    def data_loss_case(self, evidence: dict, changed: bool) -> None:
        first = len(self.auxiliaries)
        try:
            self._data_loss_case(evidence, changed)
        finally:
            original_error = sys.exc_info()[1]
            for auxiliary in self.auxiliaries[first:]:
                if auxiliary["cleanup"].get("native_absence_confirmed") and auxiliary["cleanup"].get("original_routes_retired"):
                    continue
                try:
                    self.cleanup_auxiliary(auxiliary)
                except Exception as error:
                    evidence["cleanup_error"] = f"{type(error).__name__}: {error}"
                    if original_error is None:
                        raise
        main_after_delete = self.workload.converge(evidence)
        stable_data(evidence["unrelated_main_before"], main_after_delete)
        evidence["unrelated_main_after_auxiliary_delete"] = main_after_delete
        if "stateless_siblings_before" in evidence:
            evidence["stateless_siblings_after_auxiliary_delete"] = self.workload.unchanged_stateless(
                evidence["stateless_siblings_before"])

    def _data_loss_case(self, evidence: dict, changed: bool) -> None:
        unrelated_before = self.workload.converge(evidence)
        siblings = self.workload.stateless_siblings() if not self.workload.mixed else None
        auxiliary = self.create_auxiliary(changed, evidence)
        service, target, minimum = auxiliary["service"], auxiliary["target"], auxiliary["minimum"]
        require(target == 3 and minimum == 2, "native partial loss requires auxiliary membership bound to target 3/minimum 2")
        seed = Ledger()
        client = Client(self.workload.bundle, service, auxiliary["mixed"], seed, target, minimum)
        client.endpoint = evidence["initial_observation"]["primary"]["endpoint"]
        evidence["seed_writes"] = [dict(client.write(f"seed-{index}")) for index in range(20)]
        settled_seed = None
        def seeded_and_stable(value):
            nonlocal settled_seed
            if not seed.coherent(value) or not all(
                    replica["rpc"]["state"]["last"] == 20
                    and (replica["role"] == "Primary"
                         or replica["rpc"]["engine"]["progress"]["applied"] == 20)
                    for replica in value["replicas"]):
                return False
            previous, settled_seed = settled_seed, value
            if previous is None:
                return False
            try:
                stable_data(previous, value)
                return True
            except RuntimeError:
                return False
        before = self.workload.wait(service=service, target=target, minimum=minimum, mixed=auxiliary["mixed"],
                           capture=evidence, accept=seeded_and_stable)
        self.remember_auxiliary(auxiliary, before)
        if auxiliary["mixed"]:
            moves = evidence["pre_fas_moves"] = []
            if before["primary"]["rpc"]["node"] == "N0020":
                native_secondary = next((replica for replica in before["replicas"]
                                         if replica["role"] == "ActiveSecondary"
                                         and replica["rpc"]["engine_kind"] == "native-classic-v1"), None)
                require(native_secondary is not None, "no observed native secondary to prepare the auxiliary Rust primary move")
                moves.append({})
                before = self.move_auxiliary_primary(auxiliary, before, native_secondary["node"], seed, moves[-1])
            moves.append({})
            before = self.move_auxiliary_primary(auxiliary, before, "N0020", seed, moves[-1])
            require(before["primary"]["rpc"]["node"] == "N0020"
                    and before["primary"]["rpc"]["engine_kind"] == "rust",
                    "mixed auxiliary must have the observed Rust primary before arming/FAS")
        evidence.update(before=before, seed_workload=seed.compare(before),
                        actual_engine_kinds=sorted({replica["rpc"]["engine_kind"] for replica in before["replicas"]}),
                        expected_survivor_engine_kind="native-classic-v1" if auxiliary["mixed"] else "rust",
                        pre_fas_roles_epochs=[{
                            "identity": identity(replica), "node": replica["node"], "role": replica["role"],
                            "engine_kind": replica["rpc"]["engine_kind"], "epoch": replica["rpc"]["native_epoch"]}
                            for replica in before["replicas"]],
                        explicit_data_loss_scope="Only this fresh auxiliary may lose acknowledged volatile writes; main ledger is never reset.")
        require(before["primary"]["rpc"]["state"]["last"] == 20, "fresh auxiliary provider seed progress differs")
        for replica in before["replicas"]:
            state = replica["rpc"]["state"]
            require(type(state.get("data_loss_calls")) is int and state["data_loss_calls"] >= 0
                    and type(state.get("data_loss_changed_calls")) is int and state["data_loss_changed_calls"] == 0
                    and state.get("last_data_loss_boundary") is None, "actual fresh provider callback counters unavailable")
        if changed:
            evidence["arming"] = []
            for replica in before["replicas"]:
                armed = {"native_identity": identity(replica), "endpoint": replica["address"], "boundary": 5}
                evidence["arming"].append(armed)
                status, reply = observer.request(replica["address"], "test", {"data_loss_boundary": 5})
                armed.update(http_status=status, reply=reply)
                require(status == 200 and reply.get("qualification_only") is True
                        and reply.get("armed_only") is True and reply.get("data_loss_boundary") == 5,
                        "required native-callback-only data-loss arming API unavailable")
            armed = self.workload.wait(service=service, target=target, minimum=minimum, mixed=auxiliary["mixed"], capture=evidence)
            stable_data(before, armed)
            evidence["after_arming_without_callback"] = armed
        self.guard_application()
        require(self.auxiliary_partition(auxiliary) == before["partition"],
                "native FAS target differs from the original observed auxiliary")
        operation = {"operation_id": str(uuid.uuid4()), "service": service, "partition": auxiliary["partition"],
                     "application_native_id": auxiliary["application_native_id"],
                     "state": "StartRequested", "progress": []}
        evidence["native_fas"] = operation
        try:
            system = runtime.items(self.allocation.sf("service", "list", "--application-id", "System"))
            fas_available = any(item["name"] == "fabric:/System/FaultAnalysisService" for item in system)
            if fas_available:
                auxiliary["fas"] = operation
                operation["start_path"] = fas_path(service, auxiliary["partition"], operation["operation_id"], "StartDataLoss")
                operation["start_reply"] = native_management(self.allocation, "POST", operation["start_path"])
                operation["start_http_status"] = operation["start_reply"]["http_status"]
                native_success(operation["start_reply"], 202, "StartDataLoss PartialDataLoss")
                evidence["completed_progress"] = poll_fas(self.allocation, operation)
            else:
                # The Linux11.8 native validator excludes FAS configuration.
                # Use only native per-unit RemoveReplica for the exact original
                # auxiliary members. No callback/election/transport-rule shortcut.
                operation.update(state="NotSubmitted", native_cleanup_terminal=True,
                                 service_available=False)
                self.native_partial_loss_removals(auxiliary, before, evidence)
            # The FAS terminal response also confirms native transport-fault
            # cleanup. No forced cancellation or user-created transport fault.
            after = self.workload.wait(service=service, target=target, minimum=minimum, mixed=auxiliary["mixed"], capture=evidence,
                accept=lambda value: value["native_partition"]["epoch"]["data_loss"]
                    > before["native_partition"]["epoch"]["data_loss"])
            self.remember_auxiliary(auxiliary, after)
            evidence["after_native_data_loss"] = after
            reconciled = data_loss_invariants(before, after, seed, changed)
            evidence["reconciled_workload"] = reconciled.compare(after)
            evidence["actual_survivor_callbacks"] = [{
                "identity": identity(replica), "engine_kind": replica["rpc"]["engine_kind"],
                "state": replica["rpc"]["state"]} for replica in after["replicas"]
                if identity(replica) in {identity(original) for original in before["replicas"]}
                and replica["rpc"]["state"]["data_loss_calls"] > next(
                    original["rpc"]["state"]["data_loss_calls"] for original in before["replicas"]
                    if identity(original) == identity(replica))]
            continued = Client(self.workload.bundle, service, auxiliary["mixed"], reconciled, target, minimum)
            continued.endpoint = after["primary"]["endpoint"]
            first = continued.write("post-native-data-loss-0")
            require(first["sequence"] == (6 if changed else 21),
                    "actual next native-driven assignment ignored authoritative provider progress")
            evidence["subsequent_writes"] = [dict(first)] + [
                dict(continued.write(f"post-native-data-loss-{index}")) for index in range(1, 4)]
            final = self.workload.wait(service=service, target=target, minimum=minimum, mixed=auxiliary["mixed"],
                              capture=evidence, accept=reconciled.coherent)
            self.remember_auxiliary(auxiliary, final)
            evidence.update(final_observation=final, final_workload=reconciled.compare(final))
            require(all(replica["rpc"]["state"]["last"] == (9 if changed else 24) for replica in final["replicas"]),
                    "post-data-loss replacement providers did not converge to actual continued writes")
            recovered = {identity(replica): replica["rpc"]["state"] for replica in after["replicas"]}
            for replica in final["replicas"]:
                previous = recovered.get(identity(replica))
                if previous is not None:
                    state = replica["rpc"]["state"]
                    require(all(state[field] >= previous[field] for field in ("data_loss_calls", "data_loss_changed_calls"))
                            and (previous["last_data_loss_boundary"] is None
                                 or state["last_data_loss_boundary"] == previous["last_data_loss_boundary"]),
                            "actual provider callback counters/boundary reset after reconciliation/copy/continued writes")
            main_after = self.workload.converge(evidence)
            stable_data(unrelated_before, main_after)
            evidence.update(unrelated_main_before=unrelated_before, unrelated_main_after=main_after)
            if siblings is not None:
                evidence.update(stateless_siblings_before=siblings,
                                stateless_siblings_after=self.workload.unchanged_stateless(siblings))
        finally:
            self.cleanup_auxiliary(auxiliary)

    def native_partial_loss_removals(self, auxiliary: dict, before: dict, evidence: dict) -> None:
        require(before["service"] == auxiliary["service"] and before["partition"] == auxiliary["partition"]
                and len(before["replicas"]) == 3, "original auxiliary native partial-loss binding")
        primary = next(replica for replica in before["replicas"] if replica["role"] == "Primary")
        secondary = next(replica for replica in before["replicas"] if replica["role"] == "ActiveSecondary")
        targets = [primary, secondary]
        evidence["native_removal_driver"] = {
            "mechanism": "concurrent native RemoveReplica, no FAS/no transport fault/no manual callback",
            "targets": [{"node": r["node"], "replica": r["replica"], "identity": identity(r)} for r in targets],
            "started_at_monotonic": time.monotonic(),
        }
        self.guard_application()
        require(self.auxiliary_partition(auxiliary) == before["partition"],
                "original auxiliary partition changed before native loss")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            requests = [pool.submit(observer.remove_replica, self.allocation, auxiliary["service"], before,
                                    replica, timeout=40) for replica in targets]
            for result in requests:
                result.result(timeout=45)
        evidence["native_removal_driver"]["accepted_requests"] = len(requests)
        evidence["native_removed_departures"] = [
            observer.wait_absent(self.workload.bundle.observer, auxiliary["service"],
                                              replica["node"], replica["replica"])
            for replica in targets]

    def run(self, evidence: dict) -> None:
        evidence.update(unchanged={}, changed={}, driver="Native FAS if deployed; otherwise exact native per-unit concurrent removals. Never a manual callback/election",
                        source_contract="service-fabric 51a7703a1f83749a9234d3ceb4296d8622e42cca: "
                        "httpgateway/FaultsHandler.cpp (StartDataLoss, GetDataLossProgress, CancelTestCommand); "
                        "Constants.cpp:398-406; managed/FabricFAS/.../InvokeDataLossSteps.cs:90-104,270-320; "
                        "FaultAnalysisServiceUtility.cs:565-595 GetReplicasForPartialLoss removes the primary plus "
                        "floor(live replicas/2) secondaries: two loses both; three with a Rust primary leaves one native survivor")
        self.data_loss_case(evidence["unchanged"], False)
        self.data_loss_case(evidence["changed"], True)
