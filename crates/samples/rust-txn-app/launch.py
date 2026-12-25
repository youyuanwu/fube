#!/usr/bin/env python3
"""Launch the onebox ExeHost and capture diagnostics in SF's work folder."""
import fcntl
import os
from pathlib import Path
import sys

package = Path(__file__).resolve().parent
work = Path(os.environ["Fabric_Folder_App_Work"])
if not work.is_absolute() or work.parent != package.parent or package != Path.cwd():
    raise SystemExit("invalid transaction activation paths")
program = package / "rust-txn-app"
if program.is_symlink() or not program.is_file() or not os.access(program, os.X_OK):
    raise SystemExit("missing or non-executable transaction program")
if sys.argv[1:] == ["--gate-relaunch"]:
    # The failover runner can hold this node's deployed launcher across a
    # process exit. The lock is released before exec, never held by the service.
    with Path(__file__).open("rb") as launcher:
        fcntl.flock(launcher, fcntl.LOCK_SH)
if len(list(work.glob("txn-*.stderr"))) < 8:
    with (work / f"txn-{os.getpid()}.stderr").open("xb") as log:
        os.dup2(log.fileno(), 1)
        os.dup2(log.fileno(), 2)
os.execv(program, [str(program)])
