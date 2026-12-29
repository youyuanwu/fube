"""Compiler-free acceptance. Requires independently expected commit/source hash.

No producer, Cargo, SF install, compiler search or fallback is imported/called.
"""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path

REVISION = "3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d"
CASES = {
    "default-request", "rich-request", "default-reply", "rich-reply-0",
    "rich-reply--2147017398", "rich-reply--2147017441", "default-generation",
    "fm-generation", "fmm-generation", "actor-10", "actor-11", "actor-12",
    "action-request", "action-reply", "priority",
    "default-remove", "rich-remove-0", "rich-remove-1",
    "default-remove-reply", "rich-remove-reply", "explicit-empty-replica-up",
    "rich-replica-up-0-0", "rich-replica-up-0-1", "rich-replica-up-1-0", "rich-replica-up-1-1",
    "action-RemoveInstance", "action-RemoveInstanceReply", "action-ReplicaUp", "action-ReplicaUpReply",
    "empty-service-type-notification", "rich-service-type-notification",
    "empty-service-type-notification-reply", "partial-service-type-notification-reply",
    "action-ServiceTypeNotification", "action-ServiceTypeNotificationReply", "priority-false",
    "fresh-node-up", "rich-node-up", "fresh-node-up-ack", "rich-node-up-ack",
    "action-NodeUp", "action-NodeUpAck", "actor-13", "direct-ptop", "rich-ptop",
    "default-primary", "rich-primary", "default-primary-reply", "rich-primary-reply",
    "action-AddPrimary", "action-AddPrimaryReply",
    "default-delete-replica", "rich-delete-replica", "default-delete-replica-reply",
    "rich-delete-replica-reply-0", "rich-delete-replica-reply--2147017398",
    "action-DeleteReplica", "action-DeleteReplicaReply",
}
STAGE_TWO_ACTIONS = {
    "NodeActivateRequest", "NodeActivateReply", "NodeDeactivateRequest", "NodeDeactivateReply",
    "NodeUpdateServiceRequest", "NodeUpdateServiceReply", "ServiceTypeEnabled",
    "ServiceTypeDisabled", "ServiceTypeEnabledReply", "ServiceTypeDisabledReply",
    "ReplicaEndpointUpdated", "ReplicaEndpointUpdatedReply", "ReportLoad",
}
STAGE_TWO_ROOTS = {
    "node-activate-request", "node-activate-reply", "node-deactivate-request",
    "node-deactivate-reply", "node-update-service-request", "node-update-service-reply",
    "service-type-enabled", "service-type-disabled", "service-type-enabled-reply",
    "service-type-disabled-reply", "replica-endpoint-updated", "replica-endpoint-updated-reply",
    "report-load",
}
CASES |= {f"{profile}-{root}" for root in STAGE_TWO_ROOTS for profile in ["empty", "rich"]}
CASES |= {f"action-{action}" for action in STAGE_TWO_ACTIONS}
CASES |= {"fmm-node-activate-request", "fmm-node-deactivate-request",
          "legacy-report-load", "modern-report-load"}
GENERATION_ACTIONS = {
    "GenerationProposal", "GenerationProposalReply", "GenerationUpdate", "GenerationUpdateReject",
    "LFUMUpload", "LFUMUploadReply",
}
GENERATION_FACTORIES = {
    action: {"actor": 12 if action in {"GenerationProposal", "GenerationUpdate", "LFUMUploadReply"} else 11,
             "high_priority": True}
    for action in GENERATION_ACTIONS
}
GENERATION_CASES = {
    "empty-generation-proposal", "default-generation-proposal-reply",
    "rich-generation-proposal-reply-0", "rich-generation-proposal-reply--2147017398",
    "rich-generation-proposal-reply--2147017441", "tie-generation-proposal-reply",
    "default-generation-update", "rich-generation-update",
    "default-generation-update-reject", "high-generation-update-reject",
    "tie-generation-update-reject",
    "empty-lfum-upload", "rich-lfum-upload", "deleted-only-lfum-upload",
    "empty-lfum-upload-reply",
} | {f"action-{action}" for action in GENERATION_ACTIONS}
CASES |= GENERATION_CASES
PEER_ACTIONS = {"CreateReplica", "CreateReplicaReply"}
PEER_FACTORIES = {action: {"actor": 12, "high_priority": True} for action in PEER_ACTIONS}
PEER_CASES = {
    "default-create-replica", "rich-create-replica", "initial-create-replica",
    "default-create-replica-reply", "rich-create-replica-reply-0",
    "rich-create-replica-reply--2147017398",
} | {f"action-{action}" for action in PEER_ACTIONS}
CASES |= PEER_CASES
REPLICA_FACTORIES = {
    "AddReplica": {"actor": 12, "high_priority": True},
    "AddReplicaReply": {"actor": 11, "high_priority": True},
    "RemoveReplica": {"actor": 12, "high_priority": True},
    "RemoveReplicaReply": {"actor": 11, "high_priority": True},
}
REPLICA_CASES = {
    "default-add-replica", "rich-add-replica", "default-add-replica-reply",
    "rich-add-replica-reply-0", "rich-add-replica-reply--2147017398",
    "action-AddReplica", "action-AddReplicaReply",
    "default-remove-replica", "rich-remove-replica", "default-remove-replica-reply",
    "rich-remove-replica-reply-0", "rich-remove-replica-reply--2147017398",
    "action-RemoveReplica", "action-RemoveReplicaReply",
    "in-create-remove-replica-reply",
}
CASES |= REPLICA_CASES
CONFIGURATION_FACTORIES = {
    action: {"actor": 11 if action in {"DoReconfigurationReply", "ChangeConfiguration", "DatalossReport"} else 12, "high_priority": True}
    for action in ["DoReconfiguration", "DoReconfigurationReply", "Activate", "ActivateReply", "Deactivate", "DeactivateReply", "GetLSN", "GetLSNReply", "ChangeConfiguration", "ChangeConfigurationReply", "DatalossReport"]
}
CONFIGURATION_CASES = {
    f"{profile}-{root}" for profile in ["default", "rich"]
    for root in ["do-reconfiguration", "do-reconfiguration-reply", "activate", "activate-reply", "deactivate", "deactivate-reply", "get-lsn", "get-lsn-reply", "change-configuration", "change-configuration-reply"]
} | {f"action-{action}" for action in CONFIGURATION_FACTORIES} | {
    "three-do-reconfiguration", "three-do-reconfiguration-reply", "three-activate", "three-deactivate",
    "closed-get-lsn-reply", "missing-get-lsn-reply",
}
CASES |= CONFIGURATION_CASES
OPERATION_FACTORIES = {
    action: {"actor": actor, "high_priority": priority}
    for actor, priority, actions in [
        (12, False, ["NodeUpgradeRequest", "CancelApplicationUpgradeRequest", "PartitionNotificationReply"]),
        (11, False, ["NodeUpgradeReply", "CancelApplicationUpgradeReply", "PartitionNotification"]),
        (12, True, ["NodeFabricUpgradeRequest", "CancelFabricUpgradeRequest", "ServiceBusy", "ClientReportFaultRequest"]),
        (11, True, ["NodeFabricUpgradeReply", "CancelFabricUpgradeReply"]),
        (13, True, ["ClientReportFaultReply"]),
    ] for action in actions
}
OPERATION_CASES = {
    f"{profile}-{root}" for profile in ["default", "rich"]
    for root in ["application-upgrade", "application-upgrade-reply", "fabric-upgrade",
                 "fabric-upgrade-reply", "partitions", "partitions-reply", "client-fault", "client-fault-reply"]
} | {f"action-{action}" for action in OPERATION_FACTORIES} | {"empty-service-busy", "empty-fmm-update"}
CASES |= OPERATION_CASES
SCHEMA_TYPES = 93
SCHEMA_FIELDS = 280


def validate(bundle, expected_head, expected_source):
    if bundle.is_symlink() or not bundle.is_dir():
        raise ValueError("regular prebuilt bundle directory required")
    receipt = bundle / "manifest.json"
    if receipt.is_symlink() or not receipt.is_file() or receipt.stat().st_size > 1024 * 1024:
        raise ValueError("bounded regular manifest required")
    manifest = json.loads(receipt.read_text())
    if (manifest.get("format") != 1 or manifest.get("native_revision") != REVISION
            or manifest.get("head") != expected_head
            or manifest.get("source_digest") != expected_source
            or manifest.get("evidence") != "source-baseline-native-stream-with-schema-adapters"
            or manifest.get("target") != "Linux-x86_64-short-wchar"
            or manifest.get("cases") != sorted(CASES)):
        raise ValueError("prebuilt provenance/coverage mismatch")
    calculated_source = hashlib.sha256(
        json.dumps(manifest.get("source_inputs", {}), sort_keys=True).encode()
    ).hexdigest()
    if (calculated_source != expected_source or manifest.get("schema_types") != SCHEMA_TYPES
            or manifest.get("schema_fields") != SCHEMA_FIELDS
            or manifest.get("native_constants") != {"PToP": 0x8013, "PToPDirect": 0}
            or manifest.get("generation_factories") != GENERATION_FACTORIES
            or manifest.get("peer_factories") != PEER_FACTORIES
            or manifest.get("replica_factories") != REPLICA_FACTORIES
            or manifest.get("configuration_factories") != CONFIGURATION_FACTORIES
            or manifest.get("operation_factories") != OPERATION_FACTORIES
            or not manifest.get("native_sources")):
        raise ValueError("source/schema manifest mismatch")
    expected_files = {"schema.h", "native-oracle", "ra-conformance"} | {
        f"native/{name}.bin" for name in CASES
    }
    if set(manifest.get("files", {})) != expected_files:
        raise ValueError("wrong prebuilt inventory")
    actual_files = {str(p.relative_to(bundle)) for p in bundle.rglob("*") if p.is_file()}
    if actual_files != expected_files | {"manifest.json"}:
        raise ValueError("missing/extra prebuilt artifacts")
    for name in expected_files:
        path = bundle / name
        if (path.is_symlink() or path.parent.is_symlink() or not path.is_file()
                or path.stat().st_size > 64 * 1024 * 1024
                or hashlib.sha256(path.read_bytes()).hexdigest() != manifest["files"][name]):
            raise ValueError(f"prebuilt integrity mismatch: {name}")
    return manifest


def consume(bundle, out, expected_head, expected_source):
    manifest = validate(bundle, expected_head, expected_source)
    for executable in ["ra-conformance", "native-oracle"]:
        identity = subprocess.check_output(
            [str(bundle / executable), "--identity"], text=True, timeout=10
        ).strip()
        if identity != expected_source:
            raise ValueError(f"{executable}: compiled source identity mismatch")
    out.mkdir(parents=True, exist_ok=False)
    # Executables use absolute verified paths and bounded execution. The caller
    # supplies a fresh output directory; acceptance never regenerates inputs.
    subprocess.run([str(bundle / "ra-conformance"), str(bundle / "native"), str(out)],
                   check=True, timeout=30)
    subprocess.run([str(bundle / "native-oracle"), "verify", str(out)],
                   check=True, timeout=30)
    print(f"PASS: {len(manifest['cases'])} bidirectional source-baseline native cases")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--expected-head", required=True)
    parser.add_argument("--expected-source", required=True)
    args = parser.parse_args()
    consume(args.bundle.absolute(), args.out.absolute(), args.expected_head, args.expected_source)


if __name__ == "__main__":
    main()
