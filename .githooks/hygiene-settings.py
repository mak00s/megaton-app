"""Validate local hook settings without opening the key file."""

import os
import re
import stat
from pathlib import Path


def _in_worktree(path: Path) -> bool:
    root = Path.cwd()
    for parent in (path, *path.parents):
        try:
            if os.path.samefile(parent, root):
                return True
        except FileNotFoundError:
            continue
    return False


def _expected_set() -> bytes:
    directory = Path.home() / ".config" / "megaton-app"
    if _in_worktree(Path(os.path.abspath(directory))) or _in_worktree(directory.resolve()):
        raise ValueError
    key_file = Path(os.environ.get("REPOSITORY_HYGIENE_KEY_FILE") or directory / "repository-hygiene.key").expanduser()
    if _in_worktree(Path(os.path.abspath(key_file))) or _in_worktree(key_file.resolve()):
        raise ValueError

    selector = directory / "repository-hygiene.set"
    try:
        mode = selector.lstat().st_mode
    except FileNotFoundError:
        return b""
    if not stat.S_ISREG(mode) or _in_worktree(selector.resolve(strict=True)):
        raise ValueError
    value = selector.read_bytes()
    name = value.rstrip(b"\n")
    if name == b"legacy" or value.startswith(b"--") or not re.fullmatch(rb"[a-z0-9-]+\n?", value):
        raise ValueError
    return name


if __name__ == "__main__":
    try:
        print(_expected_set().decode("ascii"))
    except (OSError, ValueError, RuntimeError):
        raise SystemExit("Repository hygiene check failed: unsafe key path or invalid set selector.")
