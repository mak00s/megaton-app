"""Private, append-only audit records for service operations."""

import fcntl
import json
import os
import re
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


def _validate_service(service):
    if not isinstance(service, str) or not re.fullmatch(r"[a-z][a-z0-9_-]*", service):
        raise ValueError("Invalid audit service name")


def audit_path(service: str) -> Path | None:
    """Resolve the service override first, then the shared private directory."""
    _validate_service(service)
    key = service.upper().replace("-", "_")
    location = os.getenv(f"MEGATON_{key}_AUDIT_LOG")
    if location is not None:
        if not location.strip():
            raise ValueError(f"MEGATON_{key}_AUDIT_LOG cannot be blank")
        return None if location == "off" else Path(location).expanduser()
    directory = os.getenv("MEGATON_AUDIT_DIR", "~/.local/state/megaton")
    if not directory.strip():
        raise ValueError("MEGATON_AUDIT_DIR cannot be blank")
    if directory == "off":
        raise ValueError("MEGATON_AUDIT_DIR cannot disable logging")
    return Path(directory).expanduser() / f"{service}-audit.jsonl"


def write_audit(service, *, operation, account, apply, phase, ok, exception=None, count=None, details=None):
    """Record caller-selected metadata only. Never include credentials or private content."""
    _validate_service(service)
    record = dict(timestamp=None, hostname=None, caller=None, service=service, operation=operation,
                  account=account, apply=apply, phase=phase, result="ok" if ok else "error",
                  exception=exception, count=count)
    if details is not None:
        if record.keys() & details.keys():
            raise ValueError("Audit details cannot override common fields")
        record.update(details)
    if phase not in ("before_write", "result"):
        raise ValueError("Invalid audit phase")
    label = "Gmail" if service == "gmail" else service.capitalize()
    try:
        path = audit_path(service)
        if path is None:
            return
        record.update(timestamp=datetime.now().astimezone().isoformat(),
                      hostname=os.getenv("MEGATON_MACHINE") or _system_hostname(),
                      caller=os.getenv("MEGATON_CALLER") or os.getcwd())
        _append(path, record)
    except Exception as exc:
        if phase == "before_write":
            raise AuditError(f"Cannot record {label} audit log; write refused") from exc
        print(f"Warning: {label} audit log unavailable", file=sys.stderr)
