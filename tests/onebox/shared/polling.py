"""Poll read-only observations. Never retry mutations or failed invariants."""

import subprocess
import time

from tests.onebox.shared.commands import CommandError


class NotReady(RuntimeError):
    """An observation is valid but has not converged yet."""


def ready(condition, message: str) -> None:
    if not condition:
        raise NotReady(message)


TRANSIENT = (NotReady, CommandError, subprocess.TimeoutExpired)


def wait_condition(check, description: str, timeout: float = 60):
    deadline = time.monotonic() + timeout
    last = "condition not met"
    while time.monotonic() < deadline:
        try:
            value = check()
        except TRANSIENT as error:
            last = str(error)
        else:
            if value:
                if time.monotonic() <= deadline:
                    return value
                last = "observation completed after deadline"
                break
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.1, remaining))
    raise RuntimeError(f"{description} not established: {last}")
