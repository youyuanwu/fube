"""Bounded onebox evidence I/O, JSON projection and common receipt checks."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat

from tests.onebox.shared.bundle import digest as file_digest


SMALL = 1024 * 1024
REPORT = 512 * SMALL
INPUT = 4 * 1024 * SMALL


class ProofError(RuntimeError):
    pass


def require(value, message):
    if not value:
        raise ProofError(message)


def exact(value, keys, message):
    require(type(value) is dict and set(value) == set(keys), message)


def number(value, minimum=0):
    return type(value) in (int, float) and math.isfinite(value) and value >= minimum


def integer(value, minimum=0):
    return type(value) is int and value >= minimum


def text(value):
    return type(value) is str and 0 < len(value) <= 1024


def sha(value, length=64):
    return type(value) is str and re.fullmatch(r"[a-f0-9]{" + str(length) + "}", value)


def owner_hash(owner):
    require(sha(owner, 32), "original owner capability required")
    return hashlib.sha256(owner.encode("ascii")).hexdigest()


def safe_path(path):
    path = Path(os.path.abspath(path))
    require(not any(part.is_symlink() for part in (path, *path.parents)), "symlink path rejected")
    return path


def regular(path, limit):
    path = safe_path(path)
    info = path.stat()
    require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit, "regular file byte bound")
    return path


def snapshot(path):
    info = path.stat()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def identity(path, limit=INPUT):
    path = regular(path, limit)
    before = snapshot(path)
    digest = file_digest(path)
    require(snapshot(path) == before, "file changed while hashing")
    return {"sha256": digest, "bytes": before[2]}


def outside_bundle(path, bundle=None):
    path = safe_path(path)
    if bundle is not None:
        root = safe_path(bundle).resolve()
        require(path != root and root not in path.parents, "receipt must be outside strict bundle")
    require(not any((parent / "build-info.json").exists() for parent in path.parents),
            "receipt must be outside bundle metadata directories")
    return path


def reserve(path, bundle=None):
    path = outside_bundle(path, bundle)
    path.parent.mkdir(parents=True, exist_ok=True)
    safe_path(path.parent)
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY
                         | getattr(os, "O_NOFOLLOW", 0), 0o644)
    return os.fdopen(descriptor, "w", encoding="utf-8")


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def same(left, right):
    return encode(left) == encode(right)


def write(file, value, limit=SMALL):
    encoded = encode(value)
    require(len(encoded.encode("utf-8")) + 1 <= limit, "output byte bound")
    file.write(encoded + "\n")
    file.flush()
    os.fsync(file.fileno())


class PrefixSpec:
    """Select existing workload identities without retaining the whole ledger."""

    def __init__(self, prefix, spec):
        self.prefix, self.spec = prefix, spec


class DigestSpec:
    """Hash a bounded selected map locally, never trust a producer-supplied digest."""

    def __init__(self, spec):
        self.spec = spec


def content_digest(value):
    return {"count": len(value), "sha256": hashlib.sha256(encode(value).encode("utf-8")).hexdigest()}


class Projection:
    """Streaming strict JSON projection; even discarded objects reject duplicates.

    Only selected evidence is retained. Large ledgers, samples and diagnostics
    are read, syntax checked and discarded, never copied into worker proofs.
    """

    def __init__(self, file, limit=REPORT):
        self.file, self.buffer, self.pos, self.eof = file, "", 0, False
        self.retained, self.consumed, self.limit = 0, 0, limit
        self.decoder = json.JSONDecoder()

    def more(self):
        chunk = self.file.read(65536)
        self.consumed += len(chunk.encode("utf-8"))
        require(self.consumed <= self.limit, "streamed JSON byte bound")
        self.buffer = self.buffer[self.pos:] + chunk
        self.pos = 0
        if not self.buffer:
            self.eof = True

    def peek(self):
        while True:
            if self.pos >= len(self.buffer):
                if self.eof:
                    return ""
                self.more()
                continue
            char = self.buffer[self.pos]
            if char in " \t\r\n":
                self.pos += 1
                continue
            return char

    def take(self, expected):
        require(self.peek() == expected, "malformed JSON structure")
        self.pos += 1

    def scalar(self):
        self.peek()
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer, self.pos)
                require(type(value) not in (dict, list), "invalid JSON scalar")
                incomplete_number = (type(value) in (int, float) and end < len(self.buffer)
                                     and self.buffer[end] in ".eE+-")
                if (end == len(self.buffer) or incomplete_number) and not self.eof:
                    require(len(self.buffer) - self.pos <= 4 * SMALL, "JSON scalar byte bound")
                    old = len(self.buffer) - self.pos
                    self.more()
                    if len(self.buffer) == old:
                        self.eof = True
                    continue
                require(end == len(self.buffer) or self.buffer[end] in " \t\r\n,]}:",
                        "malformed JSON scalar delimiter")
                require(value is None or type(value) in (str, bool, int)
                        or (type(value) is float and math.isfinite(value)), "nonfinite JSON value")
                self.pos = end
                return value
            except json.JSONDecodeError:
                require(not self.eof and len(self.buffer) - self.pos <= 4 * SMALL,
                        "malformed or oversized JSON scalar")
                old = len(self.buffer) - self.pos
                self.more()
                if len(self.buffer) == old:
                    self.eof = True

    def value(self, spec, depth=0):
        if isinstance(spec, DigestSpec):
            retained = self.retained
            selected = self.value(spec.spec, depth)
            result = content_digest(selected)
            # The selected map is independently bounded during parsing, then
            # released. Account only its locally computed canonical digest.
            self.retained = retained + len(encode(result)) + 8
            require(self.retained <= SMALL, "selected evidence byte bound")
            return result
        require(depth <= 96, "JSON nesting bound")
        char = self.peek()
        require(char, "truncated JSON")
        require(not isinstance(spec, PrefixSpec) or char == "{", "workload identity map required")
        if char == "{":
            self.pos += 1
            seen, result = set(), {}
            if self.peek() != "}":
                while True:
                    require(self.peek() == '"', "JSON object key required")
                    key = self.scalar()
                    require(type(key) is str and len(key) <= 4096 and key not in seen,
                            "duplicate or oversized JSON key")
                    seen.add(key)
                    require(len(seen) <= 16384, "JSON object inventory bound")
                    self.take(":")
                    if isinstance(spec, PrefixSpec):
                        child = spec.spec if key.startswith(spec.prefix) else None
                    else:
                        child = True if spec is True else spec.get(key, spec.get("*")) if spec else None
                    value = self.value(child, depth + 1)
                    if child is not None:
                        result[key] = value
                        self.retained += len(key) + 8
                    if self.peek() == "}":
                        break
                    self.take(",")
            self.take("}")
            self.retained += 2 if spec is not None else 0
            require(self.retained <= SMALL, "selected evidence byte bound")
            return result if spec is not None else None
        if char == "[":
            self.pos += 1
            result, count = [], 0
            child = True if spec is True else spec.get("*") if spec else None
            if self.peek() != "]":
                while True:
                    value = self.value(child, depth + 1)
                    count += 1
                    require(count <= 1000000, "JSON array inventory bound")
                    if child is not None:
                        result.append(value)
                        self.retained += 8
                    if self.peek() == "]":
                        break
                    self.take(",")
            self.take("]")
            require(self.retained <= SMALL, "selected evidence byte bound")
            return result if spec is not None else None
        value = self.scalar()
        if spec is not None:
            self.retained += len(encode(value)) + 8
            require(self.retained <= SMALL, "selected evidence byte bound")
            return value
        return None


def read(path, limit=SMALL, spec=True):
    path = regular(path, limit)
    before = snapshot(path)
    with path.open(encoding="utf-8") as file:
        parser = Projection(file, limit)
        result = parser.value(spec)
        require(not parser.peek(), "trailing JSON data")
    require(snapshot(path) == before, "report changed while reading")
    require(type(result) is dict, "JSON object required")
    return result


def binding(name, owner, container=None):
    require(type(name) is str and re.fullmatch(r"[a-z][a-z0-9-]{0,39}", name), "allocation name")
    result = {"name": name, "owner_sha256": owner_hash(owner)}
    if container is not None:
        require(text(container), "original container identity required")
        result["container_id"] = container
    return result


def report_binding(report):
    return binding(report["onebox"], report["owner"], report["container_id"])


def true_fields(value, fields):
    require(type(value) is dict and all(value.get(key) is True for key in fields),
            "essential success/negative/cleanup field missing or false")


def nonempty(value):
    return type(value) in (dict, list) and bool(value)


def interval(value, start="started_at", end="finished_at"):
    require(number(value.get(start), 1) and number(value.get(end), 1)
            and value[start] <= value[end], "actual evidence timing endpoints")
    return [value[start], value[end]]


def absence(upload):
    require(type(upload) is dict and upload.get("absence_verified") is True
            and same(upload.get("native_response"), {"status": 404, "body": None})
            and text(upload.get("path")), "independent native ImageStore absence")


def fields(*names):
    return dict.fromkeys(names, True)
