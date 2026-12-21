"""Private, append-only audit records for the Gmail CLI."""

import fcntl
import json
import os
import socket
import stat
import subprocess
import sys
from datetime import datetime
from functools import lru_cache
from pathlib import Path


class AuditError(RuntimeError):
    """The operation could not be recorded before writing."""


@lru_cache(maxsize=1)
def _system_hostname():
    if sys.platform == "darwin":
        for key in ("LocalHostName", "ComputerName"):
            try:
                name = subprocess.run(
                    ["/usr/sbin/scutil", "--get", key], capture_output=True, text=True,
                    check=True, timeout=1,
                ).stdout.strip()
            except (OSError, subprocess.SubprocessError, UnicodeError):
                continue
            if name:
                return name
    return socket.gethostname()


def _append(path, record):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    parent = path.parent.lstat()
    if not stat.S_ISDIR(parent.st_mode) or parent.st_mode & 0o077 or parent.st_uid != os.getuid():
        raise PermissionError("Audit directory must be private")
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(path, flags, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_nlink != 1 or info.st_mode & 0o077):
            raise PermissionError("Audit file must be private")
        fcntl.flock(fd, fcntl.LOCK_EX)
        data = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
        while data:
            n = os.write(fd, data)
            if not n:
                raise OSError("Incomplete audit write")
            data = data[n:]
        os.fsync(fd)
    finally:
        os.close(fd)


def audit(args, result, *, before_write=False, exception=None):
    location = os.environ.get("MEGATON_GMAIL_AUDIT_LOG", "~/.local/state/megaton/gmail-audit.jsonl")
    if location == "off":
        return
    try:
        fields = ("draft_id", "message_id", "thread_id", "subject", "to", "cc", "bcc", "query")
        metadata = {k: result.get(k) or getattr(args, k, None) for k in fields}
        if args.command == "label":
            metadata.update(add=result.get("add", []), remove=result.get("remove", []),
                            changes=result.get("changes", {}), applied=result.get("applied"),
                            verified=result.get("verified"))
        if args.command in ("reply", "forward"):
            metadata["source_message_id"] = args.message_id
        items = result.get("items")
        if items is not None:
            metadata["items"] = [{k: row[k] for k in fields if k in row} for row in items]
        errors = result.get("errors", [])
        if errors and errors[0].startswith(("write_outcome_unknown:", "readback_failed:")):
            exception = errors[0].split(":", 1)[1]
        record = dict(metadata, timestamp=datetime.now().astimezone().isoformat(),
                      hostname=os.getenv("MEGATON_MACHINE") or _system_hostname(),
                      caller=os.getenv("MEGATON_CALLER") or os.getcwd(),
                      operation=args.command, account=result.get("account") or args.expected_email or args.account,
                      apply=getattr(args, "apply", False), phase="before_write" if before_write else "result",
                      result="ok" if result["ok"] else "error", exception=exception,
                      count=len(items) if items is not None else int(result["ok"] and not before_write))
        _append(Path(location).expanduser(), record)
    except Exception as exc:
        if before_write:
            raise AuditError("Cannot record Gmail audit log; write refused") from exc
        print("Warning: Gmail audit log unavailable", file=sys.stderr)
