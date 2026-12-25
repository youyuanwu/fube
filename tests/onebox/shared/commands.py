"""Command execution and strict JSON decoding shared by onebox probes."""

import json
import subprocess

from tests import ROOT

MAX_RESPONSE = 4 * 1024 * 1024


class CommandError(RuntimeError):
    """A command ran but did not return a successful observation."""


def run(*args: str, timeout: float = 120) -> str:
    result = subprocess.run(args, cwd=ROOT, text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise CommandError(f"{args[0]} failed ({result.returncode}): {result.stderr[-6000:]}")
    return result.stdout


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
