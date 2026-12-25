"""Original-instance deployment and cleanup for onebox application workloads."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
import hashlib
import json
from pathlib import Path
import re
import secrets
import time
import uuid
from urllib.parse import quote, urlencode
import xml.etree.ElementTree as ET

from tests.onebox.shared import runtime, staging

MAX_RESPONSE = 4 * 1024 * 1024


def require(condition, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def strict_json(text: str):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate JSON metadata key")
            result[key] = value
        return result
    return json.loads(text, object_pairs_hook=unique)


UPLOAD_SECONDS = 180
STAGING_PROGRAM = Path(staging.__file__).read_text()


@dataclass(frozen=True)
class UploadOwnership:
    path: str
    container_id: str
    parent: tuple[int, int]
    directory: tuple[int, int]
    owner_file: tuple[int, int]
    capability: str

    def evidence(self) -> dict:
        return {"parent": self.parent, "directory": self.directory,
                "owner_file": self.owner_file, "capability": self.capability}


def reserve_upload(allocation, run_id: str) -> UploadOwnership:
    require(re.fullmatch(r"[a-f0-9]{32}", run_id), "invalid upload run ID")
    path = str(staging.PARENT / ("fube-data-" + run_id))
    capability = secrets.token_hex(32)
    cid = allocation.verify()
    value = strict_json(allocation.execute("python3", "-c", STAGING_PROGRAM, str(staging.PARENT),
        path, "reserve", json.dumps({"capability": capability})))
    require(type(value) is dict and set(value) == {"parent", "directory", "owner_file", "capability"}
            and value["capability"] == capability
            and all(type(value[key]) is list and len(value[key]) == 2
                    and all(type(number) is int and number >= 0 for number in value[key])
                    for key in ("parent", "directory", "owner_file")), "invalid upload creation receipt")
    return UploadOwnership(path, cid, tuple(value["parent"]), tuple(value["directory"]),
                           tuple(value["owner_file"]), capability)


def check_upload(allocation, proof: UploadOwnership, action: str = "verify", *, timeout: float = 120) -> None:
    require(allocation.verify() == proof.container_id, "original upload allocation changed")
    value = strict_json(allocation.execute("python3", "-c", STAGING_PROGRAM, str(staging.PARENT),
        proof.path, action, json.dumps(proof.evidence()), timeout=timeout))
    require(value == json.loads(json.dumps(proof.evidence())), "upload reservation receipt changed")


def transfer_upload(allocation, proof: UploadOwnership, source: Path) -> dict:
    deadline = time.monotonic() + UPLOAD_SECONDS
    def remaining():
        left = deadline - time.monotonic()
        require(left > 0, "package upload deadline expired")
        return left
    def staged_inventory():
        require(allocation.verify() == proof.container_id, "original upload allocation changed")
        return strict_json(allocation.execute("python3", "-c", STAGING_PROGRAM, str(staging.PARENT),
            proof.path, "inventory", json.dumps(proof.evidence()), timeout=remaining()))
    try:
        inventory = staging.inventory(source)
        check_upload(allocation, proof, timeout=remaining())
        name = Path(proof.path).name
        remote = proof.path + "/" + name
        runtime.run("docker", "cp", str(source), f"{proof.container_id}:{remote}", timeout=remaining())
        require(staged_inventory() == inventory and staging.inventory(source) == inventory,
                "copied package inventory/hash changed")
        seconds = remaining()
        allocation.execute("timeout", "--signal=TERM", "--kill-after=5s", f"{seconds}s",
            "sfctl", "application", "upload", "--path", remote, "--timeout", str(max(1, int(seconds))),
            timeout=seconds + 10)
        require(staged_inventory() == inventory and staging.inventory(source) == inventory,
                "uploaded package inventory/hash changed")
        return {"ownership": json.loads(json.dumps(proof.evidence())), "container_id": proof.container_id,
                "source": str(source), "staging_path": remote, "image_store_path": name,
                "inventory": inventory, "copy_api": "docker cp", "upload_api": "sfctl application upload",
                "note": "Trusted immutable package transfer, not inode-pinned or qualification evidence."}
    except (Exception, KeyboardInterrupt) as error:
        error.add_note("original upload reservation retained for cleanup/recovery: " + json.dumps({
            "path": proof.path, "container_id": proof.container_id, **proof.evidence()}))
        raise


OWNERSHIP_READ = r"""
import json,sys,urllib.error,urllib.request
try:
    response=urllib.request.urlopen("http://127.0.0.1:19080"+sys.argv[1],timeout=10)
except urllib.error.HTTPError as error:
    response=error
with response:
    body=response.read(4194305)
    if len(body)>4194304: raise RuntimeError("native ownership response bound")
    print(json.dumps({"status":response.code,"body":json.loads(body) if body else None}))
"""


def ownership_read(allocation, path: str) -> dict | None:
    value = strict_json(allocation.execute("python3", "-c", OWNERSHIP_READ, path, timeout=15))
    require(type(value) is dict and set(value) == {"status", "body"}
            and type(value["status"]) is int, "invalid native ownership response")
    if value["status"] == 204:
        require(value["body"] is None, "native no-content response has a body")
        return None
    if value["status"] == 404:
        body = value["body"]
        # Native ImageStoreHandler::HandleListContentResult (h:129-183)
        # deliberately emits an empty 404 for a nonexistent nonempty path.
        # Executed against SF11.8.121.4; do NOT generalize to other routes.
        # A later provision still must yield positive native FileVersion proof.
        if body is None and re.fullmatch(
            r"/ImageStore/Store%2F[A-Za-z0-9][A-Za-z0-9_.-]{0,255}%2FApplicationManifest\."
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,255}\.xml\?api-version=6\.2", path
        ):
            return None
        require(type(body) is dict and type(body.get("Error")) is dict
                and body["Error"].get("Code") in {
                    "FABRIC_E_APPLICATION_NOT_FOUND", "FABRIC_E_APPLICATION_TYPE_NOT_FOUND"},
                "unrecognized native 404; absence is not established")
        return None
    require(value["status"] == 200 and type(value["body"]) is dict,
            f"native ownership query failed: HTTP {value['status']}")
    return value["body"]


@dataclass(frozen=True)
class TypeIdentity:
    name: str
    version: str
    capability: str
    manifest_sha256: str
    native_generation: tuple[int, int, int] | None = None


TYPE_IDENTITY_METHOD = {
    "api": "GET /ImageStore/{contentPath}?api-version=6.2",
    "content_path": "Store/{type}/ApplicationManifest.{version}.xml (provisioned, not upload staging)",
    "native_generation_fields": ["EpochDataLossNumber", "VersionNumber", "EpochConfigurationNumber"],
    "content_identity": "GetApplicationManifest canonical SHA-256 and run-minted type capability",
    "limitation": "Native file generation, not a ProvisionTimestamp or conditional lifecycle lock.",
}


@dataclass(frozen=True)
class ApplicationIdentity:
    name: str
    type_identity: TypeIdentity
    capability: str
    native_application_id: str


def manifest_identity(text: str) -> TypeIdentity:
    require(type(text) is str and len(text.encode()) <= MAX_RESPONSE, "native application manifest bound")
    root = ET.fromstring(text)
    require(root.tag == f"{{{runtime.NS}}}ApplicationManifest", "native application manifest schema")
    marker = root.find(f"{{{runtime.NS}}}Parameters/{{{runtime.NS}}}Parameter[@Name='FubeDataTypeCapability']")
    require(marker is not None and re.fullmatch(r"[a-f0-9]{64}", marker.get("DefaultValue", "")),
            "native type has no run-created immutable manifest capability")
    def canonical(element):
        children=list(element)
        # Native XSD defaults (ServiceFabricServiceModel.xsd:1449,1620,
        # 1634-1643) are omitted by the executed native XML serializer.
        defaults={
            f"{{{runtime.NS}}}Service":{"ServicePackageActivationMode":"SharedProcess"},
            f"{{{runtime.NS}}}StatelessService":{"InstanceCount":"1"},
            f"{{{runtime.NS}}}StatefulService":{"TargetReplicaSetSize":"1","MinReplicaSetSize":"1"},
        }.get(element.tag,{})
        attributes=[(name,value) for name,value in element.attrib.items() if defaults.get(name)!=value]
        if element.tag==f"{{{runtime.NS}}}Parameters":
            # Native GetApplicationManifest serializes this name-keyed map in
            # lexical order. The executed 11.8.121.4 response reverses our two
            # inserted capability declarations without changing either value.
            require(all(child.tag==f"{{{runtime.NS}}}Parameter" and child.get("Name") for child in children)
                    and len({child.get("Name") for child in children})==len(children),
                    "ambiguous native manifest parameter map")
            children.sort(key=lambda child:child.attrib["Name"])
        return [element.tag, sorted(attributes), (element.text or "").strip(),
                [canonical(child) for child in children]]
    fingerprint = hashlib.sha256(json.dumps(canonical(root), separators=(",", ":")).encode()).hexdigest()
    return TypeIdentity(root.attrib["ApplicationTypeName"], root.attrib["ApplicationTypeVersion"],
                        marker.attrib["DefaultValue"], fingerprint)


def type_store_path(expected: TypeIdentity) -> str:
    require(all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,255}", value)
                for value in (expected.name, expected.version)), "invalid native manifest store identity")
    return f"Store/{expected.name}/ApplicationManifest.{expected.version}.xml"


def native_type_generation(allocation, expected: TypeIdentity, *,
                           allow_absent: bool = False) -> tuple[int, int, int] | None:
    path = type_store_path(expected)
    value = ownership_read(allocation, "/ImageStore/" + quote(path, safe="") + "?api-version=6.2")
    if value is None:
        require(allow_absent, "positive native manifest generation unavailable; retain type")
        return None
    require(type(value) is dict and value.get("ContinuationToken") in (None, "")
            and type(value.get("StoreFiles")) is list
            and value.get("StoreFolders") in (None, []),
            "native provisioned manifest generation unavailable/ambiguous; retain type")
    if allow_absent and not value["StoreFiles"]:
        return None
    require(len(value["StoreFiles"]) == 1,
            "native provisioned manifest generation unavailable/ambiguous; retain type")
    item = value["StoreFiles"][0]
    require(type(item) is dict and type(item.get("StoreRelativePath")) is str
            and item["StoreRelativePath"].replace("\\", "/") == path,
            "native generation is not the actual provisioned application manifest; retain type")
    version = item.get("FileVersion")
    fields = TYPE_IDENTITY_METHOD["native_generation_fields"]
    require(type(version) is dict and set(version) == set(fields),
            "native provisioned manifest FileVersion unavailable/ambiguous; retain type")
    numbers = []
    for field in fields:
        number = version[field]
        require(type(number) is int or type(number) is str
                and re.fullmatch(r"-?(0|[1-9][0-9]{0,19})", number),
                "invalid native provisioned manifest generation; retain type")
        number = int(number)
        minimum, maximum = ((1, 2**64 - 1) if field == "VersionNumber" else
                            (0, 2**63 - 1) if field == "EpochDataLossNumber" else (-1, 2**63 - 1))
        require(minimum <= number <= maximum,
                "invalid native provisioned manifest generation range; retain type")
        numbers.append(number)
    return tuple(numbers)


def native_type_identity(allocation, expected: TypeIdentity, *, capture: bool = False) -> TypeIdentity | None:
    require(capture or expected.native_generation is not None,
            "no captured original native provision generation; refuse manifest-only adoption")
    require(not capture or expected.native_generation is None, "original type generation cannot be recaptured")
    path = (f"/ApplicationTypes/{quote(expected.name, safe='')}/$/GetApplicationManifest?"
            + urlencode({"api-version": "6.0", "ApplicationTypeVersion": expected.version}))
    generation = native_type_generation(allocation, expected) if capture else None
    value = ownership_read(allocation, path)
    if value is None:
        require(not capture, "native type absent during original generation capture; retain")
        return None
    actual = manifest_identity(value["Manifest"])
    require(actual == replace(expected, native_generation=None),
            "original native type manifest/capability changed; refuse unprovision; "
            + json.dumps({"expected":vars(replace(expected,native_generation=None)),
                          "actual":vars(actual),"observed_generation":generation,
                          "native_manifest":value["Manifest"][:16384]}))
    if not capture:
        generation = native_type_generation(allocation, expected)
    require(expected.native_generation in (None, generation),
            "original native type provisioning generation changed; refuse unprovision (even with identical manifest)")
    # Do not combine a manifest from one lifetime with a version observed
    # during replacement. Both native observations must remain stable.
    confirmed = ownership_read(allocation, path)
    require(confirmed is not None and manifest_identity(confirmed["Manifest"]) == actual
            and native_type_generation(allocation, expected) == generation,
            "native type manifest/provisioning generation changed during capture; retain type")
    return replace(actual, native_generation=generation)


APPLICATION_PACKAGE_ID = r"""
import json,os,stat,sys,xml.etree.ElementTree as ET
from pathlib import Path
work,application,type_name=sys.argv[1:]
def require(value,message):
    if not value: raise RuntimeError(message)
work=Path(work)
require(work.is_absolute() and not work.is_symlink() and work.is_dir(),
        "native deployed application work directory unavailable")
base=work.parent
require(not base.is_symlink(),"native application root is a symlink")
packages=[]
for path in base.glob("App.*.xml"):
    require(len(packages)<16,"native application package inventory bound")
    require(not path.is_symlink() and path.is_file() and stat.S_ISREG(path.stat().st_mode)
            and path.stat().st_size<=1048576,"native application package file bound")
    root=ET.fromstring(path.read_text())
    require(root.tag=="{http://schemas.microsoft.com/2011/01/fabric}ApplicationPackage",
            "native application package schema")
    require(root.get("NameUri")==application and root.get("ApplicationTypeName")==type_name,
            "native application package name/type drift")
    native_id=root.get("ApplicationId")
    require(type(native_id) is str and native_id and native_id==base.name,
            "native application instance ID/path mismatch")
    packages.append(native_id)
require(packages and len(set(packages))==1,"native original application instance not established")
print(json.dumps({"native_application_id":packages[0]}))
"""


def application_path(application: str) -> str:
    return "/Applications/" + quote(application.removeprefix("fabric:/").replace("/", "~"), safe="")


def native_application_identity(allocation, application: str, expected: TypeIdentity,
                                capability: str) -> ApplicationIdentity | None:
    value = ownership_read(allocation, application_path(application)
                           + "?api-version=6.0&ExcludeApplicationParameters=false")
    if value is None:
        return None
    require(value.get("Name") == application and value.get("TypeName") == expected.name
            and value.get("TypeVersion") == expected.version and value.get("Status") == "Ready",
            "native application type identity/status drift")
    parameters = value.get("Parameters")
    require(type(parameters) is list, "native application creation parameters unavailable")
    markers = [item["Value"] for item in parameters if item.get("Key") == "FubeDataCreationCapability"]
    require(markers == [capability], "native application creation capability mismatch")
    require(native_type_identity(allocation, expected) == expected, "native application type absent")
    ids = set()
    sid = application_path(application).removeprefix("/Applications/")
    for node in runtime.onebox_ctl.NODES:
        deployed = ownership_read(allocation,
            f"/Nodes/{node}/$/GetApplications/{sid}?api-version=6.0")
        if deployed is None:
            continue
        # Native DeployedApplicationQueryResult exposes no TypeVersion. Version
        # is established by the application query and immutable type manifest.
        require(deployed.get("Name") == application and deployed.get("TypeName") == expected.name
                and deployed.get("Status") == "Active",
                "native deployed application identity/status ambiguous")
        captured = strict_json(allocation.execute("python3", "-c", APPLICATION_PACKAGE_ID,
            deployed["WorkDirectory"], application, expected.name, timeout=15))
        require(type(captured) is dict and set(captured) == {"native_application_id"}
                and type(captured["native_application_id"]) is str and captured["native_application_id"],
                "native application instance ID missing")
        ids.add(captured["native_application_id"])
    require(len(ids) == 1, "original native application instance is unavailable/ambiguous; retain")
    return ApplicationIdentity(application, expected, capability, ids.pop())


def deployment_mutation(allocation, outcomes: dict, stage: str, *args: str) -> None:
    outcomes[stage] = "ambiguous"
    try:
        allocation.sf("application", *args)
    except Exception as error:
        # Only explicit definitive rejection is classified here. Neither this
        # classification nor a possibly accepted timeout creates a capability.
        if re.search(r"Application(?:Type)?AlreadyExists|FABRIC_E_APPLICATION(?:_TYPE)?_ALREADY_EXISTS"
                     r"|already[ _-]+exists|collision", str(error), re.IGNORECASE):
            outcomes[stage] = "rejected"
        raise
    outcomes[stage] = "accepted"


def verify_image_store_upload_absent(allocation, upload: UploadOwnership) -> dict:
    """Read-only proof for the native upload, separately from local staging."""
    require(allocation.verify()==upload.container_id,"original upload allocation changed")
    name=upload.path.rsplit("/",1)[1]
    require(re.fullmatch(r"fube-data-[a-f0-9]{32}",name),"invalid original ImageStore upload path")
    path="/ImageStore/"+name+"?api-version=6.2"
    response=strict_json(allocation.execute("python3","-c",OWNERSHIP_READ,path,timeout=15))
    require(response=={"status":404,"body":None},
            "native ImageStore upload absence not proven; retain recovery path, never delete by name")
    return {"path":name,"native_response":response,"absence_verified":True}


@dataclass
class DeploymentVersion:
    source: Path
    expected: TypeIdentity
    outcomes: dict
    original: TypeIdentity | None = None
    upload: UploadOwnership | None = None

    def evidence(self) -> dict:
        return {
            "local_package_path": str(self.source), "requested_type": vars(self.expected),
            "original_type": vars(self.original) if self.original else None,
            "outcomes": dict(self.outcomes),
            "upload": ({"path": self.upload.path, "container_id": self.upload.container_id,
                        **self.upload.evidence()} if self.upload else None),
        }


class Deployment:
    """One application lifetime; retain partial acquisitions even when install raises."""

    def __init__(self, *versions: str):
        self.expected_versions = versions
        self.parameters = {"FubeDataTypeCapability": secrets.token_hex(32),
                           "FubeDataCreationCapability": secrets.token_hex(32)}
        self.versions: dict[str, DeploymentVersion] = {}
        self.outcomes = {"create": "not_requested"}
        self.original_application: ApplicationIdentity | None = None
        self.allocation_identity: tuple[str, str, str] | None = None
        self.cleanup_complete = False

    def verify_allocation(self, allocation) -> None:
        require(self.allocation_identity == (allocation.name, allocation.owner, allocation.container_id)
                and allocation.verify() == self.allocation_identity[2],
                "deployment original allocation changed; retain all capabilities")

    def prepare(self, source: Path, result: dict, version: str) -> DeploymentVersion:
        path = source / "ApplicationManifest.xml"
        manifest = ET.parse(path)
        root = manifest.getroot()
        require(root.tag == f"{{{runtime.NS}}}ApplicationManifest"
                and root.get("ApplicationTypeName") == result["type_name"]
                and root.get("ApplicationTypeVersion") == version
                and version in self.expected_versions and version not in self.versions,
                "unexpected or duplicate package type/version")
        containers = root.findall(f"{{{runtime.NS}}}Parameters")
        require(len(containers) <= 1, "ambiguous ownership parameter container")
        if containers:
            parameters = containers[0]
        else:
            parameters = ET.Element(f"{{{runtime.NS}}}Parameters")
            root.insert(0, parameters)
        for name, capability in self.parameters.items():
            matches = parameters.findall(f"{{{runtime.NS}}}Parameter[@Name='{name}']")
            require(len(matches) <= 1 and (not matches or matches[0].get("DefaultValue") == ""),
                    "ownership templates must be empty; never reuse stored capabilities")
            marker = matches[0] if matches else ET.SubElement(
                parameters, f"{{{runtime.NS}}}Parameter", Name=name)
            marker.set("DefaultValue", capability)
        manifest.write(path, encoding="utf-8", xml_declaration=True)
        record = DeploymentVersion(source, manifest_identity(path.read_text()),
                                   {"provision": "not_requested"})
        self.versions[version] = record
        result.setdefault("local_package_paths", {})[version] = str(source)
        return record

    def provision(self, allocation, record: DeploymentVersion, result: dict) -> None:
        self.verify_allocation(allocation)
        require(native_type_generation(allocation, record.expected, allow_absent=True) is None,
                "provisioned ImageStore manifest path collision; no unprovision authority")
        run_id = result["run_id"] if len(self.expected_versions) == 1 else uuid.uuid4().hex
        record.upload = reserve_upload(allocation, run_id)
        result.setdefault("upload_paths", []).append(record.upload.path)
        check_upload(allocation, record.upload)
        result.setdefault("upload_transfers", {})[record.expected.version] = transfer_upload(
            allocation, record.upload, record.source)
        deployment_mutation(allocation, record.outcomes, "provision", "provision",
                            "--application-type-build-path", record.upload.path.rsplit("/", 1)[1])
        record.original = native_type_identity(allocation, record.expected, capture=True)
        require(record.original is not None, "accepted provision has no original native manifest/generation")
        result["deployment_versions"] = {version: value.evidence() for version, value in self.versions.items()}

    def install(self, allocation, source: Path, result: dict, *,
                after_create: Callable[[], None] | None = None) -> ApplicationIdentity:
        require(self.allocation_identity is None, "deployment cannot be reused")
        self.allocation_identity = (allocation.name, allocation.owner, allocation.container_id)
        self.verify_allocation(allocation)
        result["native_type_identity_method"] = TYPE_IDENTITY_METHOD
        record = self.prepare(source, result, result["version"])
        allocation.sf("cluster", "select", "--endpoint", "http://127.0.0.1:19080")
        require(not any(item["name"] == result["application"] for item in
                        runtime.items(allocation.sf("application", "list", timeout=10))),
                "minted application collision; no adoption/deletion capability granted")
        require(not any(item["name"] == record.expected.name for item in
                        runtime.items(allocation.sf("application", "type-list", timeout=10))),
                "minted type collision; no adoption/unprovision capability granted")
        self.provision(allocation, record, result)
        deployment_mutation(allocation, self.outcomes, "create", "create",
                            "--app-name", result["application"], "--app-type", record.expected.name,
                            "--app-version", record.expected.version, "--parameters", json.dumps(self.parameters))
        if after_create is not None:
            after_create()
        self.original_application = runtime.wait_condition(lambda: native_application_identity(
            allocation, result["application"], record.original, self.parameters["FubeDataCreationCapability"]),
            "initial native application instance/capability", timeout=60)
        result["original_application_identity"] = {
            "native_application_id": self.original_application.native_application_id,
            "creation_capability": self.original_application.capability,
        }
        return self.original_application

    def current_application(self, allocation) -> ApplicationIdentity | None:
        original = self.original_application
        require(original is not None and self.outcomes["create"] == "accepted",
                "create has no captured original native application; never adopt at cleanup")
        value = ownership_read(allocation, application_path(original.name) + "?api-version=6.0")
        if value is None:
            return None
        record = self.versions.get(value.get("TypeVersion"))
        require(record is not None and record.original is not None
                and record.outcomes["provision"] == "accepted",
                "application version drift/unconfirmed provisioning; retain application and types")
        current = native_application_identity(allocation, original.name, record.original, original.capability)
        require(current is not None and current == replace(original, type_identity=record.original),
                "original native application instance changed; refuse copied-capability replacement")
        return current

    def confirm_upgrade(self, allocation, result: dict, version: str) -> None:
        self.verify_allocation(allocation)
        current = self.current_application(allocation)
        require(current is not None and current.type_identity.version == version,
                "native config-only upgrade did not retain the original application at the requested version")
        result["configuration_upgrade"]["native_application_identity"] = {
            "native_application_id": current.native_application_id, "version": version,
            "creation_capability": current.capability,
        }

    def require_type_absent(self, allocation, record: DeploymentVersion) -> bool:
        expected = record.original
        require(expected is not None, "no original native type generation; retain")
        require(native_type_identity(allocation, expected) is None
                and native_type_generation(allocation, expected, allow_absent=True) is None
                and not any(item["name"] == expected.name and item["version"] == expected.version for item in
                            runtime.items(allocation.sf("application", "type-list", timeout=10))),
                "original type absence not independently confirmed")
        return True

    def cleanup(self, allocation, result: dict) -> None:
        cleanup = result["cleanup"]
        absence = {"application": False, "types": {}, "uploads": {}}
        cleanup["independent_absence"] = absence
        def retain(kind, reason):
            cleanup.setdefault("retained", {})[kind] = str(reason)
            result["errors"].append(f"{kind} cleanup: {reason}")
        try:
            if self.allocation_identity is not None:
                self.verify_allocation(allocation)
            require(self.original_application is None or self.outcomes["create"] == "accepted",
                    "rejected/unconfirmed create cannot grant original application cleanup authority")
            for record in self.versions.values():
                if record.original is not None:
                    require(record.outcomes["provision"] == "accepted",
                            "unconfirmed/rejected provision cannot grant original type cleanup authority")
                    require(record.original.native_generation is not None,
                            "original native type generation unavailable; refuse manifest-only cleanup")
                    if native_type_identity(allocation, record.original) is None:
                        self.require_type_absent(allocation, record)
            application_clear = self.outcomes["create"] == "not_requested"
            if self.original_application is not None:
                current = self.current_application(allocation)
                if current is not None:
                    allocation.sf("application", "delete", "--application-id",
                                  current.name.removeprefix("fabric:/"))
                    runtime.wait_condition(lambda: ownership_read(allocation,
                        application_path(current.name) + "?api-version=6.0") is None,
                        "original application absence (no replacement retries)", timeout=60)
                cleanup["application"] = "deleted; absence confirmed" if current else "absence confirmed"
                absence["application"] = application_clear = True
            elif not application_clear:
                retain("application", f"{self.outcomes['create']} create has no captured original native instance; "
                       "late completion possible; matching names/parameters grant no deletion authority")
            for version, record in self.versions.items():
                try:
                    if record.outcomes["provision"] == "not_requested":
                        continue
                    require(record.original is not None,
                            f"{record.outcomes['provision']} provision has no captured original manifest/generation; "
                            "late completion possible; no adoption from later queries")
                    require(application_clear, "application identity unresolved; original type retained")
                    present = native_type_identity(allocation, record.original) is not None
                    if present:
                        allocation.sf("application", "unprovision", "--application-type-name", record.original.name,
                                      "--application-type-version", version)
                    runtime.wait_condition(lambda: self.require_type_absent(allocation, record),
                                           "original type absence in independent native queries", timeout=60)
                    cleanup.setdefault("types", {})[version] = (
                        "unprovisioned; absence confirmed" if present else "absence confirmed")
                    absence["types"][version] = True
                except Exception as error:
                    retain("type " + version, error)
        except Exception as error:
            retain("deployment", error)
        finally:
            for version, record in self.versions.items():
                if record.upload is not None:
                    try:
                        cleanup.setdefault("image_store_uploads",{})[version]=verify_image_store_upload_absent(
                            allocation,record.upload)
                    except Exception as error:
                        retain("image_store_upload "+version,error)
                    try:
                        check_upload(allocation, record.upload, "remove")
                        cleanup.setdefault("uploads", {})[version] = "original reservation removed; absence confirmed"
                        absence["uploads"][version] = True
                    except Exception as error:
                        retain("upload " + version, error)
            result["deployment_outcomes"] = dict(self.outcomes)
            result["deployment_versions"] = {version: record.evidence() for version, record in self.versions.items()}
            if cleanup.get("retained"):
                cleanup["retained_for_recovery"] = {
                    "application": result["application"], "original_allocation": self.allocation_identity,
                    "original_native_application_id": (self.original_application.native_application_id
                                                       if self.original_application else None),
                    "application_creation_capability": self.parameters["FubeDataCreationCapability"],
                    "versions": result["deployment_versions"], "outcomes": dict(self.outcomes),
                    "native_type_identity_method": TYPE_IDENTITY_METHOD, "reasons": dict(cleanup["retained"]),
                    "note": "No name/token/content-only adoption; missing original native proof grants no authority.",
                }
            self.cleanup_complete = (not cleanup.get("retained") and absence["application"]
                and set(absence["types"]) == set(absence["uploads"]) == set(self.versions)
                == set(self.expected_versions))
            cleanup["safe_owner_cleanup"] = self.cleanup_complete
