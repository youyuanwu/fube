"""Verify the hardened runtime deployment, upgrade and cleanup receipt."""

from tests.onebox.shared.evidence import (
    absence, exact, fields, integer, interval, nonempty, report_binding, require, same, text, true_fields,
)
from tests.onebox.shared.provenance import source_provenance


LEGACY_STATUS = "PASS_FULL_EMPTY_STATEFUL_CONTROL_PLANE_AND_STATELESS_PROFILE"


LEGACY_SPEC = {
    **fields("version", "kind", "profile", "status", "errors", "allocation", "context",
             "producer_sha256", "provenance"),
    "scenarios": {"*": {
        **fields("status", "started_at", "finished_at"),
        "qualification": {
            **fields("onebox", "owner", "container_id", "sf_version", "status", "errors", "cleanup",
                     "executable_source_revision", "bundle_manifest_sha256", "binary_sha256",
                     "deployment_versions", "deployment_outcomes", "original_application_identity"),
            **{name: {} for name in ("stateful_singleton", "stateful_three", "resilience",
                                    "restart", "stateful_after_legacy_recovery", "configuration_upgrade")},
        },
    }},
}


def validate_legacy(value, built):
    require(type(value.get("version")) is int and value["version"] == 1
            and value.get("kind") == "legacy" and value.get("profile") == "legacy"
            and value.get("errors") == [], "legacy receipt/profile/errors")
    exact(value["scenarios"], {"legacy_full"}, "legacy exact scenario inventory")
    scenario = value["scenarios"]["legacy_full"]
    require(scenario.get("status") == "PASS", "legacy scenario failed")
    interval(scenario)
    qualified = scenario["qualification"]
    require(qualified.get("status") == LEGACY_STATUS and qualified.get("errors") == [],
            "legacy exact nested status/errors")
    require(qualified.get("sf_version") == "11.8.121.4", "legacy native runtime profile")
    for field in ("stateful_singleton", "stateful_three", "resilience", "restart",
                  "stateful_after_legacy_recovery", "configuration_upgrade"):
        require(type(qualified.get(field)) is dict, "legacy complete dispatch evidence")
    inputs = built["inputs"]
    require(qualified.get("executable_source_revision") == built["context"]["source"]
            and qualified.get("bundle_manifest_sha256") == inputs["nested_manifest"]["sha256"]
            and qualified.get("binary_sha256") == {
                "rust-runtime-app": inputs["app"]["sha256"], "runtime_observer": inputs["observer"]["sha256"]},
            "legacy nested source/executable binding")
    clean = qualified["cleanup"]
    true_fields(clean, ("safe_owner_cleanup",))
    require(not clean.get("retained") and not clean.get("retained_for_recovery")
            and same(clean.get("independent_absence"), {
                "application": True, "types": {"1.1": True, "1.2": True},
                "uploads": {"1.1": True, "1.2": True}}), "legacy independent both-version absence")
    exact(qualified["deployment_versions"], {"1.1", "1.2"}, "legacy real policy versions")
    exact(clean["image_store_uploads"], {"1.1", "1.2"}, "legacy native upload absence versions")
    for version, record in qualified["deployment_versions"].items():
        generation = record.get("original_type", {}).get("native_generation")
        require(record.get("outcomes", {}).get("provision") == "accepted"
                and type(generation) in (tuple, list) and len(generation) == 3
                and all(integer(part) for part in generation)
                and record.get("original_type", {}).get("version") == version
                and nonempty(record.get("upload")), "legacy original policy execution/generation")
        absence(clean["image_store_uploads"][version])
    require(qualified.get("deployment_outcomes", {}).get("create") == "accepted"
            and text(qualified.get("original_application_identity", {}).get("native_application_id")),
            "legacy original application creation proof")
    require(same(value["allocation"], report_binding(qualified)), "legacy original allocation binding")
    source_provenance(value["provenance"], built)
    return {"allocation": value["allocation"], "timing": interval(scenario),
            "assertions": ["legacy/legacy_full"]}
