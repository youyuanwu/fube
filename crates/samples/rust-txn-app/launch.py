#!/usr/bin/env python3
"""Keep failed Linux ExeHost startup diagnostics in the SF-issued work folder."""
import os
from pathlib import Path

package = Path(__file__).resolve().parent
work = Path(os.environ["Fabric_Folder_App_Work"])
if not work.is_absolute() or work.parent != package.parent or package != Path.cwd():
    raise SystemExit("invalid transaction activation paths")
program = package / "rust-txn-app"
if program.is_symlink() or not program.is_file() or not os.access(program, os.X_OK):
    raise SystemExit("missing or non-executable transaction program")
if len(list(work.glob("txn-*.stderr"))) < 8:
    with (work / f"txn-{os.getpid()}.stderr").open("xb") as log:
        os.dup2(log.fileno(), 1)
        os.dup2(log.fileno(), 2)
os.execv(program, [str(program)])
