"""Generate or verify hygiene MAC sets using private input files."""

from __future__ import annotations

import argparse
import os
import pprint
import re
import sys
from pathlib import Path

if __package__:
    from . import check_repository_hygiene as hygiene
else:
    import check_repository_hygiene as hygiene


WORKTREE = Path(__file__).resolve().parents[1]
MIN_KEY_BYTES = 32
SET_NAME = re.compile(r"[a-z0-9][a-z0-9-]*")
LIST_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class InputError(ValueError):
    """Input errors with diagnostic text safe to show to the operator."""


class PublicArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.exit(2, "Invalid arguments. See --help.\n")


def _private_path(value: str) -> Path:
    path = Path(value).expanduser()
    if not value or Path(os.path.abspath(path)).is_relative_to(WORKTREE):
        raise InputError("Input files must be outside the repository worktree.")
    resolved = path.resolve(strict=True)
    if resolved.is_relative_to(WORKTREE):
        raise InputError("Input files must be outside the repository worktree.")
    if not resolved.is_file():
        raise InputError("Inputs must be regular files.")
    return resolved


def _generate(args: argparse.Namespace) -> dict:
    if not LIST_VERSION.fullmatch(args.list_version):
        raise InputError("List versions must be public labels using letters, digits, dots, underscores or hyphens.")
    key_paths = {}
    for entry in args.key:
        name, sep, value = entry.partition("=")
        if not sep or not SET_NAME.fullmatch(name) or name in key_paths:
            raise InputError("Supply a unique lowercase set name for each key file.")
        key_paths[name] = _private_path(value)

    identifiers_path = _private_path(args.identifiers)
    identifiers = {
        hygiene._normalize_identifier(line.strip())
        for line in identifiers_path.read_text(encoding="utf-8").splitlines() if line.strip()
    }
    if not identifiers:
        raise InputError("The identifier list is empty.")

    sets = {}
    key_checks = set()
    for name, path in sorted(key_paths.items()):
        key = hygiene._read_key_file(path)
        if len(key) < MIN_KEY_BYTES:
            raise InputError(f"Each key must be at least {MIN_KEY_BYTES} bytes.")
        key_check = hygiene._token_mac(hygiene.KEY_CHECK_TEXT, key)
        if key_check in key_checks:
            raise InputError("Each set needs a distinct key.")
        key_checks.add(key_check)
        tokens = frozenset(hygiene._token_mac(identifier, key) for identifier in identifiers)
        if len(tokens) != len(identifiers):
            raise InputError("Token count differs from the normalized identifier count.")
        sets[name] = {"key_check": key_check, "tokens": tokens, "list_version": args.list_version}
    return sets


def main(argv: list[str] | None = None) -> int:
    parser = PublicArgumentParser(description=__doc__)
    parser.add_argument("--identifiers", required=True, metavar="PATH")
    parser.add_argument("--key", action="append", required=True, metavar="NAME=PATH")
    parser.add_argument("--list-version", required=True, metavar="VERSION")
    parser.add_argument("--verify", action="store_true", help="compare each requested set with the checker")
    args = parser.parse_args(argv)
    try:
        sets = _generate(args)
    except InputError as error:
        print(error, file=sys.stderr)
        return 1
    except (OSError, ValueError, RuntimeError):
        # Paths and decode errors may contain private input.
        print("Could not read the private inputs.", file=sys.stderr)
        return 1

    if args.verify:
        passed = True
        for name, expected in sets.items():
            actual = hygiene.DENYLISTS.get(name, {})
            matches = all(actual.get(field) == value for field, value in expected.items())
            print(f"{name}: {'PASS' if matches else 'FAIL'}")
            passed &= matches
        return 0 if passed else 1

    print(pprint.pformat(sets, sort_dicts=True))
    for name, denylist in sets.items():
        print(f"{name}: {len(denylist['tokens'])}; list version {args.list_version}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
