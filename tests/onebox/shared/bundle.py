"""Shared artifact checks for the existing runtime, classic and transactional layouts."""

from contextlib import contextmanager
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import xml.etree.ElementTree as ET

from tests.onebox.shared.commands import require, run, strict_json


NS = "http://schemas.microsoft.com/2011/01/fabric"
SHARED_SCRIPTS = {
    name + "_script": Path(__file__).with_name(name + ".py")
    for name in ("bundle", "runtime", "deployment", "staging", "commands", "observer", "polling", "process")
}


def digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def script_digests(paths: dict[str, Path]) -> dict[str, str]:
    return {name + "_sha256": digest(path) for name, path in paths.items()}


def native_free_graph(graph: str) -> None:
    require(isinstance(graph, str) and graph.strip(), "missing application dependency graph")
    require(not any(name in graph.lower() for name in (
        "mssf-core", "mssf-com", "fabricruntime", "fabriccommon", "fabricclient")),
        "application dependency graph contains native SF adapters")


def elf_identity(path: Path, classification: str) -> dict:
    with path.open("rb") as file:
        header = file.read(64)
    require(len(header) == 64 and header[:6] == b"\x7fELF\x02\x01"
            and struct.unpack_from("<H", header, 18)[0] == 62, "expected Linux x86-64 ELF")
    dynamic = run("readelf", "-d", str(path))
    require(len(dynamic) <= 131072, "ELF dynamic evidence bound")
    if classification == "native-free":
        require(not any(token in dynamic.lower() for token in
                        ("fabricruntime", "fabriccommon", "fabricclient")), "native-free ELF imports native SF")
    return {"class": "ELF64", "machine": "EM_X86_64", "classification": classification,
            "dynamic": dynamic}


def copy_files(directory: Path, sources: dict[str, Path]) -> None:
    for name, source in sources.items():
        require(stat.S_ISREG(source.lstat().st_mode), f"expected regular build input: {name}")
        target = directory / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def check_inventory(directory: Path, names: set[str], limit: int) -> None:
    entries = list(islice(directory.rglob("*"), limit + 1))
    require(len(entries) <= limit, "bundle inventory bound")
    directories = {parent.as_posix() for name in names for parent in Path(name).parents
                   if parent != Path(".")}
    require(all(not path.is_symlink() and (path.is_file() or path.is_dir()) for path in entries),
            "bundle contains nonregular/symlinked entries")
    require({path.relative_to(directory).as_posix() for path in entries if path.is_file()} == names
            and {path.relative_to(directory).as_posix() for path in entries if path.is_dir()} == directories,
            "bundle exact inventory mismatch")


def read_manifest(directory: Path, names: set[str], *, filename: str = "build-info.json",
                  limit: int = 64, max_bytes: int = 1024 * 1024, mode: int | None = None) -> dict:
    require(not directory.is_symlink() and directory.is_dir(), "expected a regular bundle directory")
    check_inventory(directory, names | {filename}, limit)
    path = directory / filename
    info = path.stat()
    require(info.st_size <= max_bytes and (mode is None or stat.S_IMODE(info.st_mode) == mode),
            "bounded regular bundle metadata/mode")
    metadata = strict_json(path.read_text(encoding="utf-8"))
    require(isinstance(metadata, dict), "bundle metadata must be a JSON object")
    return metadata


def verify_hashes(directory: Path, hashes: dict, names: set[str], executables: set[str]) -> None:
    require(isinstance(hashes, dict) and set(hashes) == names, "artifact exact inventory")
    for name, expected in hashes.items():
        path = directory / name
        if name in executables:
            require(os.access(path, os.X_OK), f"missing regular executable in bundle: {name}")
        require(isinstance(expected, str) and re.fullmatch(r"[a-f0-9]{64}", expected)
                and digest(path) == expected, f"artifact hash mismatch: {name}")


def check_template(path: Path, *, required: bool = False) -> None:
    require(path.stat().st_size <= 65536, "application ownership template byte bound")
    root = ET.fromstring(path.read_text())
    require(root.tag == f"{{{NS}}}ApplicationManifest" and len(root.findall(f"{{{NS}}}Parameters")) <= 1,
            "application ownership template schema/parameter container")
    for parameter in ("FubeDataTypeCapability", "FubeDataCreationCapability"):
        matches = root.findall(f"{{{NS}}}Parameters/{{{NS}}}Parameter[@Name='{parameter}']")
        require(len(matches) <= 1 and (not required or matches)
                and (not matches or matches[0].get("DefaultValue") == ""),
                "bundle requires empty, unambiguous ownership parameter templates before allocation")


@contextmanager
def publish(path: Path, metadata: dict):
    """Keep the receipt only if the producer's consumer round trip succeeds."""
    file = path.open("x", encoding="utf-8")
    verified = False
    try:
        with file:
            json.dump(metadata, file, indent=2)
        yield
        verified = True
    finally:
        if not verified:
            path.unlink()
