#!/usr/bin/env python3
"""Compiler-free, native-managed volatile-data qualification (not a simulator).

Build an immutable bundle upstream from clean source. Validate it before acquiring
any allocation capability. Native SF alone controls membership, roles and epochs.
Missing scenarios are failures, even when the implemented scenarios pass.

Trusted, immutable test packages are copied into an exclusively owned staging
directory, hash-checked, and uploaded with the container's sfctl. Ownership
metadata stays outside the package. This is not an inode-pinned uploader for
hostile concurrent filesystem writers.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import time
import uuid
import xml.etree.ElementTree as ET

from tests.onebox.native_data.client import MIXED_NODES, NODE_ENGINES, create_data_service
from tests.onebox.native_data.workload import Qualification
from tests.onebox.shared import deployment, runtime
from tests.onebox.shared.commands import require, strict_json
from tests.suites import MANIFEST

ROOT = runtime.ROOT
PKG = ROOT / "crates/samples/native-replicator-oracle/pkg"
BUNDLE_VERSION = 2
BUNDLE_PROFILE = "linux-x86_64-sf-11.8.121.4-volatile-fube-data-v1-native-classic-v1"
ENGINES = ("rust-runtime-app", "runtime_observer", "native-replicator-oracle")
CLASSIFICATIONS = {
    "rust-runtime-app": "native-free",
    "runtime_observer": "native-free",
    "native-replicator-oracle": "native-classic-dynamic",
}
COMMON_SCENARIOS = tuple(MANIFEST.groups["common"])
MIXED_SCENARIOS = tuple(MANIFEST.groups["mixed"])
SCRIPT_PATHS = {
    "qualification_script": Path(__file__),
    **{name + "_script": Path(__file__).with_name(name + ".py")
       for name in ("runtime", "deployment", "commands", "observer", "polling", "process")},
    **{"v1_" + name + "_script": ROOT / "tests/onebox/native_data" / (name + ".py")
       for name in ("client", "copy", "data_loss", "wire", "workload")},
}


def expected_files() -> dict[str, int]:
    files = {f"bin/{name}": 0o755 for name in ENGINES}
    files.update({f"launchers/launch-{name}.py": 0o755 for name in ("rust", "mixed")})
    files.update({f"packages/{profile}/{name}": 0o644
                  for profile in ("rust", "mixed") for name in runtime.PACKAGE_FILES})
    files.update({f"legacy/{name}": 0o755 for name in ("rust-runtime-app", "runtime_observer")})
    files.update({f"legacy/package-v{version}/{name}": 0o644
                  for version in (1, 2) for name in runtime.PACKAGE_FILES})
    files["legacy/build-info.json"] = 0o644
    return files


def native_free_graph(graph: str) -> None:
    runtime.validate_dependency_graph(graph)
    require("fabricclient" not in graph.lower(), "native FabricClient dependency")


def validate_graphs(graphs: dict) -> None:
    require(isinstance(graphs, dict) and set(graphs) == set(ENGINES), "dependency graph inventory")
    for name in ENGINES[:2]:
        native_free_graph(graphs[name])
    graph = graphs["native-replicator-oracle"]
    require(isinstance(graph, str) and all(token in graph.lower()
            for token in ("native-replicator-oracle", "mssf-core", "mssf-com")),
            "native oracle must explicitly contain published native bindings")


def elf_identity(path: Path, classification: str) -> dict:
    with path.open("rb") as file:
        header = file.read(64)
    require(len(header) == 64 and header[:6] == b"\x7fELF\x02\x01"
            and struct.unpack_from("<H", header, 18)[0] == 62, "expected Linux x86-64 ELF")
    dynamic = runtime.run("readelf", "-d", str(path))
    require(len(dynamic) <= 131072, "ELF dynamic evidence bound")
    if classification == "native-free":
        require(not any(token in dynamic.lower() for token in
                        ("fabricruntime", "fabriccommon", "fabricclient")), "native-free ELF imports native SF")
    return {"class": "ELF64", "machine": "EM_X86_64", "classification": classification,
            "dynamic": dynamic}


@dataclass(frozen=True)
class Bundle:
    directory: Path
    source_revision: str
    manifest_sha256: str
    metadata: dict
    legacy: runtime.Binaries

    def artifact(self, name: str, copied: Path | None = None) -> Path:
        path = self.directory / name if copied is None else copied
        expected = self.metadata["artifacts"][name]
        require(not path.is_symlink() and path.is_file() and stat.S_ISREG(path.stat().st_mode)
                and stat.S_IMODE(path.stat().st_mode) == expected["mode"]
                and runtime.digest(path) == expected["sha256"], f"verified bundle artifact drift: {name}")
        return path

    @property
    def observer(self) -> Path:
        return self.artifact("bin/runtime_observer")

    def binary(self, kind: str) -> Path:
        require(kind in {"rust", "native-classic-v1"}, "unknown engine classification")
        return self.artifact("bin/" + (
            "rust-runtime-app" if kind == "rust" else "native-replicator-oracle"))


def build_bundle(directory: Path, target_dir: Path | None = None) -> None:
    revision = runtime.clean_source_revision()
    require(not directory.exists() and not directory.is_symlink(), "bundle destination must be NEW")
    directory.mkdir(parents=True, exist_ok=False)
    if target_dir is None:
        runtime.build_bundle(directory / "legacy")
    else:
        runtime.build_bundle(directory / "legacy", target_dir)
    sources = {
        "rust-runtime-app": directory / "legacy/rust-runtime-app",
        "runtime_observer": directory / "legacy/runtime_observer",
        "native-replicator-oracle": (target_dir if target_dir is not None else ROOT / "target") / "debug/native-replicator-oracle",
    }
    graphs = {name: runtime.run("cargo", "tree", "--locked", "-p",
                               "fube-client" if name == "runtime_observer" else name)
              for name in ENGINES}
    validate_graphs(graphs)
    for name, source in sources.items():
        target = directory / "bin" / name
        target.parent.mkdir(exist_ok=True)
        shutil.copyfile(source, target)
        target.chmod(0o755)
    for profile in ("rust", "mixed"):
        launcher = directory / f"launchers/launch-{profile}.py"
        launcher.parent.mkdir(exist_ok=True)
        if profile == "mixed":
            launcher.write_text(render_mixed_launcher(directory), encoding="utf-8")
        else:
            shutil.copyfile(PKG / launcher.name, launcher)
        launcher.chmod(0o755)
        for name in runtime.PACKAGE_FILES:
            target = directory / f"packages/{profile}" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PKG / profile / name, target)
            target.chmod(0o644)
    for name, mode in expected_files().items():
        (directory / name).chmod(mode)
    elf = {name: elf_identity(directory / "bin" / name, CLASSIFICATIONS[name]) for name in ENGINES}
    require(runtime.clean_source_revision() == revision, "source changed during immutable data build")
    metadata = {
        "version": BUNDLE_VERSION, "profile": BUNDLE_PROFILE, "source_revision": revision,
        "dependency_graphs": graphs, "elf": elf,
        "artifacts": {name: {"sha256": runtime.digest(directory / name), "mode": mode}
                      for name, mode in expected_files().items()},
    }
    manifest = directory / "build-info.json"
    with manifest.open("x", encoding="utf-8") as file:
        json.dump(metadata, file, indent=2)
    manifest.chmod(0o644)
    # Includes exact inventories and the independently strict nested v3 loader.
    try:
        load_bundle(directory)
        require(runtime.clean_source_revision() == revision, "source changed before immutable data build finished")
    except Exception:
        manifest.unlink()
        raise


def render_mixed_launcher(directory: Path) -> str:
    source = (PKG / "launch-mixed.py").read_text(encoding="utf-8")
    for name in ("rust-runtime-app", "native-replicator-oracle"):
        marker = "@" + name + ":sha256@"
        require(source.count(marker) == 1, "mixed launcher prebuilt hash marker drift")
        source = source.replace(marker, runtime.digest(directory / "bin" / name))
    return source


def load_bundle(directory: Path) -> Bundle:
    require(not directory.is_symlink(), "bundle directory must not be a symlink")
    directory = directory.resolve(strict=True)
    manifest = directory / "build-info.json"
    require(not manifest.is_symlink() and manifest.is_file()
            and stat.S_ISREG(manifest.stat().st_mode)
            and stat.S_IMODE(manifest.stat().st_mode) == 0o644
            and manifest.stat().st_size <= 2 * 1024 * 1024, "bounded regular bundle metadata/mode")
    metadata = strict_json(manifest.read_text(encoding="utf-8"))
    require(isinstance(metadata, dict) and set(metadata) == {
        "version", "profile", "source_revision", "dependency_graphs", "elf", "artifacts"
    }, "data bundle exact schema")
    require(type(metadata["version"]) is int and metadata["version"] == BUNDLE_VERSION
            and metadata["profile"] == BUNDLE_PROFILE
            and isinstance(metadata["source_revision"], str)
            and re.fullmatch(r"[a-f0-9]{40}", metadata["source_revision"]), "unsupported data bundle/source")
    validate_graphs(metadata["dependency_graphs"])
    expected = expected_files()
    entries = []
    for entry in directory.rglob("*"):
        require(len(entries) < 160, "bundle inventory bound")
        entries.append(entry)
    require(all(not entry.is_symlink() and (entry.is_file() or entry.is_dir()) for entry in entries),
            "bundle contains nonregular/symlinked entries")
    directories = {parent.as_posix() for name in expected for parent in Path(name).parents
                   if parent != Path(".")}
    require({entry.relative_to(directory).as_posix() for entry in entries if entry.is_file()}
            == set(expected) | {"build-info.json"}
            and {entry.relative_to(directory).as_posix() for entry in entries if entry.is_dir()}
            == directories, "bundle exact inventory mismatch")
    artifacts = metadata["artifacts"]
    require(isinstance(artifacts, dict) and set(artifacts) == set(expected), "artifact exact inventory")
    for name, mode in expected.items():
        entry, item = directory / name, artifacts[name]
        require(isinstance(item, dict) and set(item) == {"sha256", "mode"}
                and type(item["mode"]) is int and item["mode"] == mode
                and stat.S_IMODE(entry.stat().st_mode) == mode, f"artifact regular file mode: {name}")
        require(isinstance(item["sha256"], str) and re.fullmatch(r"[a-f0-9]{64}", item["sha256"])
                and runtime.digest(entry) == item["sha256"], f"artifact hash mismatch: {name}")
    for profile in ("rust", "mixed"):
        template = directory / "packages" / profile / "ApplicationManifest.xml"
        require(template.stat().st_size <= 65536, "application ownership template byte bound")
        root = ET.fromstring(template.read_text())
        require(root.tag == f"{{{runtime.NS}}}ApplicationManifest", "application ownership template schema")
        for parameter in ("FubeDataTypeCapability", "FubeDataCreationCapability"):
            matches = root.findall(f"{{{runtime.NS}}}Parameters/{{{runtime.NS}}}Parameter[@Name='{parameter}']")
            require(len(matches) == 1 and matches[0].get("DefaultValue") == "",
                    "bundle requires empty, unambiguous ownership parameter templates before allocation")
    elf = metadata["elf"]
    require(isinstance(elf, dict) and set(elf) == set(ENGINES), "ELF evidence inventory")
    for name in ENGINES:
        require(isinstance(elf[name], dict) and set(elf[name]) == {
            "class", "machine", "classification", "dynamic"
        } and elf[name] == elf_identity(directory / "bin" / name, CLASSIFICATIONS[name]),
            f"ELF classification/identity mismatch: {name}")
    legacy = runtime.load_bundle(directory / "legacy")
    for version in (1, 2):
        template = directory / "legacy" / f"package-v{version}" / "ApplicationManifest.xml"
        require(template.stat().st_size <= 65536, "legacy ownership template byte bound")
        root = ET.fromstring(template.read_text())
        require(root.tag == f"{{{runtime.NS}}}ApplicationManifest"
                and len(root.findall(f"{{{runtime.NS}}}Parameters")) <= 1,
                "legacy ownership template schema/parameter container")
        for parameter in ("FubeDataTypeCapability", "FubeDataCreationCapability"):
            matches = root.findall(f"{{{runtime.NS}}}Parameters/{{{runtime.NS}}}Parameter[@Name='{parameter}']")
            require(len(matches) <= 1 and (not matches or matches[0].get("DefaultValue") == ""),
                    "legacy bundle ownership parameters must be absent or empty before allocation")
    require(legacy.source_revision == metadata["source_revision"], "legacy/data source mismatch")
    require(runtime.digest(legacy.app) == artifacts["bin/rust-runtime-app"]["sha256"]
            and runtime.digest(legacy.observer) == artifacts["bin/runtime_observer"]["sha256"],
            "legacy/data executable identity mismatch")
    return Bundle(directory, metadata["source_revision"], runtime.digest(manifest), metadata, legacy)


def package(bundle: Bundle, run_id: str, mixed: bool) -> tuple[Path, str, str]:
    require(re.fullmatch(r"[a-f0-9]{32}", run_id), "invalid minted run UUID")
    profile = "mixed" if mixed else "rust"
    destination = ROOT / "build/fube-data" / run_id
    shutil.copytree(bundle.directory / "packages" / profile, destination)
    entries = list(destination.rglob("*"))
    directories = {parent.as_posix() for name in runtime.PACKAGE_FILES for parent in Path(name).parents
                   if parent != Path(".")}
    require(len(entries) <= 16 and all(not entry.is_symlink() and (entry.is_file() or entry.is_dir())
            for entry in entries) and {entry.relative_to(destination).as_posix()
            for entry in entries if entry.is_file()} == set(runtime.PACKAGE_FILES)
            and {entry.relative_to(destination).as_posix() for entry in entries if entry.is_dir()} == directories,
            "copied package template inventory drift")
    for name in runtime.PACKAGE_FILES:
        bundle.artifact(f"packages/{profile}/{name}", destination / name)
    code = destination / "RustRuntimeService/Code"
    code.mkdir()
    for kind in (("rust", "native-classic-v1") if mixed else ("rust",)):
        binary = bundle.binary(kind)
        shutil.copy2(binary, code / binary.name)
        bundle.artifact("bin/" + binary.name, code / binary.name)
    launcher = bundle.artifact(f"launchers/launch-{profile}.py")
    shutil.copy2(launcher, code / launcher.name)
    bundle.artifact("launchers/" + launcher.name, code / launcher.name)
    path = destination / "ApplicationManifest.xml"
    manifest = ET.parse(path)
    name = f"FubeData{run_id}Type"
    manifest.getroot().set("ApplicationTypeName", name)
    manifest.write(path, encoding="utf-8", xml_declaration=True)
    return destination, name, manifest.getroot().attrib["ApplicationTypeVersion"]


def required_scenarios(profile: str) -> tuple[str, ...]:
    return MANIFEST.scenarios(profile)


def finalize(result: dict) -> dict:
    required = required_scenarios(result["profile"])
    scenarios = result["scenarios"]
    result["required_scenarios"] = list(required)
    result["status"] = "PASS" if (not result["errors"] and set(scenarios) == set(required)
        and all(isinstance(scenarios.get(name), dict) and scenarios[name].get("status") == "PASS"
                for name in required)) else "FAIL"
    result["missing_or_failed"] = [name for name in required if scenarios.get(name, {}).get("status") != "PASS"]
    return result


def script_digests() -> dict:
    return {name + "_sha256": runtime.digest(path) for name, path in SCRIPT_PATHS.items()}


def provenance(bundle: Bundle) -> dict:
    def sha_env(name):
        value = os.environ.get(name) or None
        require(value is None or re.fullmatch(r"[a-f0-9]{40}", value), f"invalid provenance SHA: {name}")
        return value
    return {
        "executable_source_revision": bundle.source_revision,
        "bundle_manifest_sha256": bundle.manifest_sha256,
        "review_head": sha_env("FUBE_REVIEW_HEAD"),
        "ci_head": sha_env("FUBE_CI_HEAD"),
        "ci_merge": sha_env("FUBE_CI_MERGE"),
        "ci_run_id": os.environ.get("FUBE_CI_RUN_ID") or os.environ.get("GITHUB_RUN_ID"),
        **script_digests(),
        "note": "Review/CI revisions are caller labels, not executable or successful CI evidence.",
    }


class NativeDataDeploymentPolicy(deployment.Deployment):
    """Adapt the verified nested runtime packages to the two-version deployment."""

    def __init__(self, bundle: Bundle):
        super().__init__("1.1", "1.2")
        self.bundle = bundle

    def package(self, binaries: runtime.Binaries, result: dict, *, upgrade: bool) -> Path:
        require(binaries == self.bundle.legacy and binaries.template_root is not None,
                "legacy deployment requires the verified nested v3 bundle; no build fallback")
        number = 2 if upgrade else 1
        for name in runtime.PACKAGE_FILES:
            self.bundle.artifact(f"legacy/package-v{number}/{name}")
        self.bundle.artifact("legacy/rust-runtime-app")
        self.bundle.artifact("legacy/runtime_observer")
        source, type_name, version = runtime.package(
            result["run_id"], binaries.app, templates=binaries.template_root, upgrade=upgrade)
        require(type_name == result["type_name"] and version == ("1.2" if upgrade else "1.1")
                and version not in self.versions, "legacy minted package version/type drift")
        self.bundle.artifact("legacy/rust-runtime-app", source / "RustRuntimeService/Code/rust-runtime-app")
        return source

    def deploy_initial(self, allocation, binaries: runtime.Binaries, result: dict) -> None:
        self.install(allocation, self.package(binaries, result, upgrade=False), result)

    def provision_upgrade(self, allocation, binaries: runtime.Binaries, result: dict) -> tuple[str, str]:
        self.verify_allocation(allocation)
        require(self.current_application(allocation) == self.original_application,
                "legacy application changed before config-only upgrade")
        record = self.prepare(self.package(binaries, result, upgrade=True), result, "1.2")
        require(not any(item["name"] == record.expected.name and item["version"] == record.expected.version
                        for item in runtime.items(allocation.sf("application", "type-list", timeout=10))),
                "legacy upgrade type collision; no adoption/unprovision capability granted")
        self.provision(allocation, record, result)
        return record.expected.version, json.dumps(self.parameters)


def legacy_full(allocation, bundle: Bundle, result: dict) -> None:
    evidence = result["scenarios"]["legacy_full"]
    evidence.update(status="FAIL", started_at=time.time())
    evidence.pop("reason", None)
    policy = NativeDataDeploymentPolicy(bundle)
    try:
        qualified = runtime.qualify(allocation, full=True, binaries=bundle.legacy, stateful="three",
                                    deployment_policy=policy)
        evidence["qualification"] = qualified
        require(qualified["status"] == "PASS_FULL_EMPTY_STATEFUL_CONTROL_PLANE_AND_STATELESS_PROFILE"
                and not qualified["errors"], "preserved native full empty-state/stateless qualification failed")
        require(policy.cleanup_complete and qualified["cleanup"].get("safe_owner_cleanup") is True,
                "legacy full native qualification lacks original-owner cleanup/independent absence evidence")
        evidence["status"] = "PASS"
    except Exception as error:
        evidence["error"] = f"{type(error).__name__}: {error}"
        result["errors"].append("legacy_full: " + evidence["error"])
    finally:
        evidence["finished_at"] = time.time()


def data_deployment_receipt(installed: deployment.Deployment, result: dict) -> None:
    """Keep the V1 report's single-version fields for existing consumers."""
    version = result["version"]
    record = installed.versions.get(version)
    if record is None:
        return
    result["deployment_outcomes"] = {**record.outcomes, **installed.outcomes}
    result["deployment_requests"] = {
        "type": vars(record.expected),
        "application_creation_capability": installed.parameters["FubeDataCreationCapability"],
        "note": "Requested values are recovery/correlation labels, never original-instance cleanup proof.",
    }
    if record.original:
        result["original_type_identity"] = vars(record.original)
    if record.upload:
        result["upload_reservation"] = record.evidence()["upload"]
    if version in result.get("upload_transfers", {}):
        result["upload_transfer"] = result["upload_transfers"][version]
    cleanup = result["cleanup"]
    if version in cleanup.get("types", {}):
        cleanup["type"] = cleanup["types"][version]
    if version in cleanup.get("uploads", {}):
        cleanup["upload"] = "original reservation removed"
    if version in cleanup.get("image_store_uploads", {}):
        cleanup["image_store_upload"] = cleanup["image_store_uploads"][version]
    if "retained_for_recovery" in cleanup:
        cleanup["retained_for_recovery"].update(
            type=result["type_name"], version=version, local_package_path=str(record.source),
            request_correlation_only=result["deployment_requests"], outcomes=result["deployment_outcomes"],
            original_type_manifest_sha256=record.original.manifest_sha256 if record.original else None,
            original_native_type_generation=record.original.native_generation if record.original else None,
            original_upload=result.get("upload_reservation"))
        for key, reason in cleanup["retained"].items():
            cleanup[key.removesuffix(" " + version)] = "retained: " + reason


def qualify(allocation, bundle: Bundle, profile: str) -> dict:
    run_id = uuid.uuid4().hex
    result = {
        "run_id": run_id, "application": f"fabric:/FubeData{run_id}",
        "type_name": f"FubeData{run_id}Type", "version": "1.1",
        "onebox": allocation.name, "owner": allocation.owner, "container_id": allocation.container_id,
        "sf_version": "11.8.121.4", "profile": profile, "status": "FAIL", "errors": [], "cleanup": {},
        "scenarios": {name: {"status": "MISSING", "reason": "not executed"} for name in required_scenarios(profile)},
    }
    installed = deployment.Deployment(result["version"])
    qualification = None
    try:
        result["provenance"] = provenance(bundle)
        result["bundle"] = bundle.metadata
        source, type_name, version = package(bundle, run_id, profile != "rust")
        require((type_name, version) == (result["type_name"], result["version"]), "data package identity drift")
        result["local_package_path"] = str(source)

        def create_service():
            nodes = MIXED_NODES if profile != "rust" else tuple(NODE_ENGINES)
            result["data_service_create"] = create_data_service(
                allocation, result["application"], result["application"] + "/Data", nodes)

        original_application = installed.install(allocation, source, result, after_create=create_service)
        qualification = Qualification(allocation, bundle, result, profile != "rust", original_application)
        qualification.run()
    except (Exception, KeyboardInterrupt) as error:
        result["errors"].append(f"qualification: {type(error).__name__}: {error}")
        if getattr(error, "__notes__", None):
            result["qualification_recovery_notes"] = list(error.__notes__)
    finally:
        if qualification is not None:
            qualification.cleanup()
        if result["errors"] or any(scenario["status"] != "PASS" for scenario in result["scenarios"].values()):
            try:
                result["failure_artifacts"] = runtime.failure_artifacts(allocation, result["type_name"])
            except Exception as error:
                result["diagnostic_error"] = str(error)
        pending_fas = qualification.data_loss.pending_operations() if qualification else []
        if pending_fas:
            result["errors"].append("owned native FAS operation/transport rollback remains unconfirmed; original deployment retained")
            result["cleanup"]["pending_native_fas"] = pending_fas
        else:
            installed.cleanup(allocation, result)
            if qualification is not None:
                try:
                    qualification.data_loss.confirm_auxiliaries_absent()
                except Exception as error:
                    result["errors"].append("auxiliary native absence/original-route retirement: " + str(error))
        data_deployment_receipt(installed, result)
        if profile == "full":
            legacy_full(allocation, bundle, result)
    return finalize(result)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", nargs="?")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--build-bundle", type=Path, help="package existing Cargo outputs; NEW directory, clean source")
    mode.add_argument("--prebuilt", type=Path, help="strict bundle; no Cargo or compiler fallback")
    parser.add_argument("--target-dir", type=Path, help="explicit Cargo output root for --build-bundle only")
    parser.add_argument("--profile", choices=MANIFEST.profiles)
    parser.add_argument("--existing-owner", help="exact caller-owned allocation capability; retain allocation")
    parser.add_argument("--report", type=Path, help="NEW evidence file, never overwrite")
    parser.add_argument("--summary", action="store_true",
                        help="print bounded status only; retain complete structured evidence in --report")
    args = parser.parse_args(argv)
    if os.uname().machine != "x86_64":
        parser.error("data/native qualification requires Linux x86-64")
    if args.build_bundle is not None:
        if args.name or args.existing_owner or args.profile or args.report or args.summary:
            parser.error("--build-bundle is not qualification; do not combine options")
        if args.target_dir is None:
            build_bundle(args.build_bundle)
        else:
            build_bundle(args.build_bundle, args.target_dir.resolve(strict=True))
        print(json.dumps({"status": "BUILT", "bundle": str(args.build_bundle)}))
        return
    if args.target_dir is not None:
        parser.error("--target-dir requires --build-bundle")
    if not args.name or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", args.name) or not args.profile or not args.report:
        parser.error("qualification requires a unique name, --profile and --report NEWFILE")
    if args.existing_owner is not None and not re.fullmatch(r"[a-f0-9]{32}", args.existing_owner):
        parser.error("--existing-owner must be the exact original owner capability")
    result = {
        "status": "FAIL", "onebox": args.name, "profile": args.profile, "errors": [], "cleanup": {},
        "scenarios": {name: {"status": "MISSING", "reason": "not executed"}
                      for name in required_scenarios(args.profile)},
    }
    created, owner, report_file = False, None, None
    def allocated(value):
        nonlocal created, owner
        require(not created and owner is None and isinstance(value, str)
                and re.fullmatch(r"[a-f0-9]{32}", value), "immutable original creation capability")
        owner, created = value, True
        result["original_allocation_owner"] = owner
    try:
        # Refuse report collisions and invalid bundle inputs before allocation.
        report_file = args.report.open("x", encoding="utf-8")
        bundle = load_bundle(args.prebuilt)
        if args.existing_owner is not None:
            owner = args.existing_owner
        else:
            returned_owner = runtime.create_owned(args.name, on_allocated=allocated)
            require(created and returned_owner == owner, "create returned a different/unpublished owner capability")
        allocation = runtime.Allocation(args.name, owner)
        result = qualify(allocation, bundle, args.profile)
    except (Exception, KeyboardInterrupt) as error:
        result["errors"].append(f"execution: {type(error).__name__}: {error}")
    finally:
        if created:
            result["original_allocation_owner"] = owner
            try:
                require(owner is not None, "original allocation capability missing; retain for recovery")
                result["cleanup"]["onebox"] = runtime.destroy_owned(args.name, owner)
            except Exception as error:
                result["errors"].append("onebox cleanup: " + str(error))
                result["cleanup"]["onebox"] = "unconfirmed; original owned state retained for recovery"
        else:
            result["cleanup"]["onebox"] = ("caller-owned allocation retained" if args.existing_owner
                                           else "create rejected; no cleanup capability")
        finalize(result)
        if report_file is not None:
            try:
                # Preserve all evidence; bounded proof bytes need no indentation.
                json.dump(result, report_file, separators=(",", ":"))
                report_file.flush()
                os.fsync(report_file.fileno())
            except Exception as error:
                result["errors"].append("evidence file: " + str(error))
                result["status"] = "FAIL"
            finally:
                report_file.close()
    console = ({"status": result["status"], "profile": result["profile"], "report": str(args.report),
                "error_count": len(result["errors"]), "missing_or_failed": result["missing_or_failed"],
                "scenarios": {name: item["status"] for name, item in result["scenarios"].items()}}
               if args.summary else result)
    print(json.dumps(console, indent=2))
    if result["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
