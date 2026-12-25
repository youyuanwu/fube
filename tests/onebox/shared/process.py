"""Process identity and pidfd actions for deployed replication services."""

from contextlib import ExitStack
import json
import re
import subprocess
from urllib.parse import quote

from tests.onebox.shared import runtime
from tests.onebox.shared.commands import require, strict_json


DATA_PROCESS = r"""
import hashlib,json,os,select,signal,sys
from pathlib import Path
expected=json.loads(sys.argv[1]);action=sys.argv[2];pid=expected["native_pid"]
def require(value,message):
    if not value: raise RuntimeError(message)
def digest(path):
    value=hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda:file.read(1048576),b""):value.update(chunk)
    return value.hexdigest()
require(type(pid) is int and pid>1,"invalid native-deployed PID")
fd=os.pidfd_open(pid)
try:
    root=Path("/proc")/str(pid);exe=os.readlink(root/"exe")
    launcher=Path(expected["native_entry_point"])
    require(launcher.is_absolute() and launcher.name==expected["launcher_name"],"native launcher identity")
    require(not launcher.is_symlink() and launcher.is_file() and digest(launcher)==expected["launcher_sha256"],
            "deployed launcher SHA differs from bundle")
    require(exe==str(launcher.parent/expected["engine_name"]),"post-exec native executable identity")
    require(digest(root/"exe")==expected["engine_sha256"],"post-exec engine SHA differs from bundle")
    env=dict(item.split("=",1) for item in (root/"environ").read_bytes().decode().split("\0") if "=" in item)
    require(env["Fabric_ApplicationHostId"]==expected["host"],"native host identity drift")
    require(env["Fabric_ApplicationName"]==expected["application"],"application identity drift")
    require(env["Fabric_NodeName"]==expected["node"],"activated selector node mismatch")
    require(env["Fabric_ServicePackageName"]=="RustRuntimeService","service package identity drift")
    sequence=int(env["Fabric_CodePackageInstanceSeqNum"])
    require(sequence>0,"invalid activated code-package sequence")
    process_stat=(root/"stat").read_text().rsplit(") ",1)[1].split()
    start=int(process_stat[19])
    paths=sorted({row.split(maxsplit=5)[5] for row in (root/"maps").read_text().splitlines()
                  if len(row.split(maxsplit=5))==6 and row.split(maxsplit=5)[5].startswith("/")})
    libraries={name:any(name in path.lower() for path in paths)
               for name in ("fabricruntime","fabriccommon","fabricclient")}
    if expected["kind"]=="rust":
        require(not any(libraries.values()),"production Rust process maps native SF libraries")
    else:
        require(all(libraries.values()),
                "native oracle did not load actual native runtime/common/client")
    captured=expected.get("captured")
    if captured is not None:
        require(type(captured) is dict
                and all(field in captured for field in (
                    "pid","start_ticks","code_sequence","host","exe","launcher_sha256","executable_sha256"))
                and all(type(captured[field]) is int and captured[field]>0
                        for field in ("pid","start_ticks","code_sequence"))
                and all(type(captured[field]) is str and bool(captured[field])
                        for field in ("host","exe","launcher_sha256","executable_sha256")),
                "malformed captured native process identity")
        require(captured["start_ticks"]==start and captured["code_sequence"]==sequence
                and captured["pid"]==pid and captured["exe"]==exe
                and captured["launcher_sha256"]==expected["launcher_sha256"]
                and captured["executable_sha256"]==expected["engine_sha256"]
                and captured["host"]==env["Fabric_ApplicationHostId"],"process/code incarnation drift")
    result={"pid":pid,"exe":exe,"start_ticks":start,"code_sequence":sequence,
            "host":env["Fabric_ApplicationHostId"],"native_libraries":libraries,"loaded_files":paths,
            "classification":"native-free" if expected["kind"]=="rust" else "native-classic-dynamic",
            "launcher_sha256":digest(launcher),"executable_sha256":digest(root/"exe"),
            "activation_environment":{key:env[key] for key in (
                "Fabric_ApplicationId","Fabric_ApplicationName","Fabric_ApplicationHostId","Fabric_NodeName",
                "Fabric_ServicePackageName","Fabric_ServicePackageVersionInstance",
                "Fabric_CodePackageInstanceSeqNum","Fabric_ServicePackageInstanceSeqNum") if key in env},
            "action":action}
    if action!="inspect":
        require(captured is not None,"mutation requires a previously captured native process identity")
        require(action in ("kill","pause","resume"),"unknown pidfd action")
        signal.pidfd_send_signal(fd,{"kill":signal.SIGKILL,"pause":signal.SIGSTOP,"resume":signal.SIGCONT}[action])
        if action=="kill":
            poll=select.poll();poll.register(fd,select.POLLIN)
            require(bool(poll.poll(3000)),"verified killed process did not exit")
            result["old_process_exit_confirmed"]=True
        elif action=="pause":
            import time
            deadline=time.monotonic()+1
            while time.monotonic()<deadline and (root/"stat").read_text().rsplit(") ",1)[1].split()[0]!="T":
                time.sleep(.01)
            require((root/"stat").read_text().rsplit(") ",1)[1].split()[0]=="T","owned process not stopped")
    print(json.dumps(result))
finally:
    os.close(fd)
"""


def native_process_id(value) -> int:
    # Native REST represents its INT64 ProcessId as a decimal JSON string.
    require(type(value) is int or (type(value) is str
            and re.fullmatch(r"[1-9][0-9]{0,9}", value)), "invalid native process ID")
    number = int(value)
    require(0 < number <= 2**31 - 1, "invalid native process ID")
    return number


def deployed_code_package(allocation, service: str, replica: dict) -> dict:
    node, rpc = replica["node"], replica["rpc"]
    sid = service.rsplit("/", 1)[0].removeprefix("fabric:/").replace("/", "~")
    query = runtime.native_read(allocation,
        f"/Nodes/{quote(node, safe='')}/$/GetApplications/{quote(sid, safe='')}/$/GetCodePackages"
        "?api-version=6.0&ServiceManifestName=RustRuntimeService&CodePackageName=Code")
    packages = query if isinstance(query, list) else query["Items"]
    matches = [item for item in packages if item["Name"] == "Code"
               and item["ServiceManifestName"] == "RustRuntimeService"
               and native_process_id(item["MainEntryPoint"]["ProcessId"]) == rpc["pid"]]
    require(len(matches) == 1 and replica["deployed"]["host_process_id"] == rpc["pid"],
            "independent native code package/PID identity mismatch")
    return matches[0]


def expected(service: str, replica: dict, package: dict, *, kind: str, engine: str, engine_sha256: str,
             launcher: str, launcher_sha256: str) -> dict:
    return {
        "native_pid": replica["rpc"]["pid"],
        "native_entry_point": package["MainEntryPoint"]["EntryPointLocation"],
        "host": replica["rpc"]["host"], "node": replica["node"], "application": service.rsplit("/", 1)[0],
        "kind": kind, "engine_name": engine, "engine_sha256": engine_sha256,
        "launcher_name": launcher, "launcher_sha256": launcher_sha256,
    }


def inspect_process(allocation, expected: dict, action: str = "inspect") -> dict:
    return strict_json(allocation.execute("python3", "-c", DATA_PROCESS, json.dumps(expected), action, timeout=15))


class PausedProcesses:
    def __init__(self, allocation):
        self.allocation = allocation
        self.pending: list[dict] = []

    def pause(self, expected: dict) -> dict:
        # A lost signal response can still leave the original process stopped.
        self.pending.append(expected)
        return inspect_process(self.allocation, expected, "pause")

    def resume(self) -> list:
        evidence = []
        def resume_one(expected):
            try:
                value = inspect_process(self.allocation, expected, "resume")
            except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as error:
                evidence.append({"native_identity": expected, "error": str(error)})
            else:
                self.pending.remove(expected)
                evidence.append(value)
        # Attempt every original owner even on interruption, in the order CI verifies.
        with ExitStack() as cleanup:
            for expected in reversed(self.pending):
                cleanup.callback(resume_one, expected)
        return evidence
