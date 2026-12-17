"""Prepare public hygiene MAC data.

For private inputs, run with python -I from a fresh, isolated export of the
reviewed main SHA. Only the checker next to this tool supplies the MAC logic.
Never run generation or verification using an unmerged working tree's code.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import pprint
import re
import runpy
import stat
import sys
import tempfile
from pathlib import Path


CHECKER = Path(__file__).resolve().with_name("check_repository_hygiene.py")
WORKTREE = CHECKER.parents[1]
BEGIN = b"# BEGIN HYGIENE DENYLIST DATA"
END = b"# END HYGIENE DENYLIST DATA"
MIN_KEY_BYTES = 32
SET_NAME = re.compile(r"[a-z0-9][a-z0-9-]*")
LIST_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
MAC = re.compile(r"[0-9a-f]{64}")


class InputError(ValueError):
    """An error with diagnostic text safe to show to the operator."""


class PublicArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.exit(2, "Invalid arguments. See --help.\n")


def _in_worktree(path: Path) -> bool:
    for parent in (path, *path.parents):
        try:
            if os.path.samefile(parent, WORKTREE):
                return True
        except FileNotFoundError:
            continue
    return False


def _private_path(value: str, *, output: bool = False) -> Path:
    path = Path(value).expanduser()
    resolved = path.resolve(strict=not output)
    if not value or _in_worktree(Path(os.path.abspath(path))) or _in_worktree(resolved):
        raise InputError("Private inputs and JSON output must be outside the repository worktree.")
    if not output and not resolved.is_file():
        raise InputError("Private inputs must be regular files.")
    return resolved


def _unique_fields(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise InputError("Denylist data contains duplicate fields.")
        result[name] = value
    return result


def _validated_sets(data) -> dict:
    if not isinstance(data, dict) or not data:
        raise InputError("Invalid denylist data.")
    normalized = {}
    for name, entry in sorted(data.items(), key=lambda pair: str(pair[0])):
        if not isinstance(name, str) or not SET_NAME.fullmatch(name) or not isinstance(entry, dict):
            raise InputError("Invalid denylist data.")
        if set(entry) != {"key_check", "tokens", "list_version", "retiring"}:
            raise InputError("Invalid denylist fields.")
        key_check, tokens = entry["key_check"], entry["tokens"]
        version, retiring = entry["list_version"], entry["retiring"]
        if not isinstance(key_check, str) or not MAC.fullmatch(key_check) or type(retiring) is not bool:
            raise InputError("Invalid denylist MAC or retirement flag.")
        if not (name == "legacy" and retiring and version is None) and (
            not isinstance(version, str) or not LIST_VERSION.fullmatch(version)
        ):
            raise InputError("Invalid denylist list version.")
        if (not isinstance(tokens, list) or not tokens
                or any(not isinstance(mac, str) or not MAC.fullmatch(mac) for mac in tokens)
                or len(tokens) != len(set(tokens))):
            raise InputError("Invalid denylist token MACs.")
        normalized[name] = {**entry, "tokens": sorted(tokens)}
    return normalized


def _checker_data(path: Path) -> tuple[bytes, dict, bytes]:
    lines = path.read_bytes().splitlines(keepends=True)
    starts = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == BEGIN]
    ends = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == END]
    if len(starts) != 1 or len(ends) != 1 or starts[0] >= ends[0]:
        raise InputError("Checker must contain exactly one marked denylist block.")
    start, end = starts[0], ends[0]
    prefix, block, suffix = (b"".join(section) for section in
                             (lines[:start + 1], lines[start + 1:end], lines[end:]))
    tree = ast.parse(block)
    if (len(tree.body) != 1 or not isinstance(tree.body[0], ast.Assign)
            or len(tree.body[0].targets) != 1 or not isinstance(tree.body[0].targets[0], ast.Name)
            or tree.body[0].targets[0].id != "DENYLISTS"):
        raise InputError("The marked block must contain a literal DENYLISTS assignment.")
    value = tree.body[0].value
    for node in ast.walk(value):
        if isinstance(node, ast.Dict):
            _unique_fields((ast.literal_eval(key), None) for key in node.keys)
    return prefix, _validated_sets(ast.literal_eval(value)), suffix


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
    hygiene = runpy.run_path(str(CHECKER))
    identifiers = []
    for number, line in enumerate(identifiers_path.read_text(encoding="utf-8").splitlines(), 1):
        identifier = line.strip()
        if not identifier:
            continue
        identifiers.append((number, identifier))
    if not identifiers:
        raise InputError("The identifier list is empty.")

    identifier_count = len({hygiene["_normalize_identifier"](value) for _, value in identifiers})
    sets = {}
    key_checks = set()
    for name, path in sorted(key_paths.items()):
        key = hygiene["_read_key_file"](path)
        if len(key) < MIN_KEY_BYTES:
            raise InputError(f"Each key must be at least {MIN_KEY_BYTES} bytes.")
        key_check = hygiene["_token_mac"](hygiene["KEY_CHECK_TEXT"], key)
        if key_check in key_checks:
            raise InputError("Each set needs a distinct key.")
        key_checks.add(key_check)
        tokens = set()
        for number, identifier in identifiers:
            mac = hygiene["_token_mac"](identifier, key)
            if not hygiene["_identifier_round_trips"](identifier, key, mac):
                raise InputError(f"Invalid identifier on line {number}.")
            tokens.add(mac)
        if len(tokens) != identifier_count:
            raise InputError("Token count differs from the normalized identifier count.")
        sets[name] = {"key_check": key_check, "tokens": sorted(tokens), "list_version": args.list_version,
                      "retiring": False}
    return sets


def _apply(args: argparse.Namespace) -> None:
    path = Path(args.checker)
    if path.is_symlink():
        raise InputError("The checker update target must not be a symbolic link.")
    resolved = path.resolve(strict=True)
    if resolved != Path(os.path.abspath(path)):
        raise InputError("The checker update target must not resolve to a different path.")
    path = resolved
    prefix, existing, suffix = _checker_data(path)
    incoming = _validated_sets(json.loads(Path(args.apply).read_text(encoding="utf-8"),
                                          object_pairs_hook=_unique_fields))
    keep, drop = set(args.keep_set), set(args.drop_set)
    if keep & drop or keep | drop != existing.keys() - incoming.keys():
        raise InputError("Explicitly keep or drop every existing set absent from the JSON.")
    updated = {**{name: existing[name] for name in keep}, **incoming}
    checks = {entry["key_check"] for entry in updated.values()}
    versions = {entry["list_version"] for entry in updated.values() if not entry["retiring"]}
    if len(checks) != len(updated) or len(versions) > 1:
        raise InputError("The resulting sets have duplicate key checks or inconsistent active versions.")
    # Use Python literals so the marked block stays directly readable by the checker.
    data = ("DENYLISTS = " + pprint.pformat(updated, sort_dicts=True) + "\n").encode("ascii")
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temp_path = Path(stream.name)
            stream.write(prefix + data + suffix)
            os.fchmod(stream.fileno(), stat.S_IMODE(path.stat().st_mode))
        temp_path.replace(path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def _verify(args: argparse.Namespace, expected: dict) -> int:
    _, actual, _ = _checker_data(Path(args.candidate) if args.candidate else CHECKER)
    keep = set(args.keep_set)
    if keep & expected.keys() or any(not actual.get(name, {}).get("retiring") for name in keep):
        raise InputError("Verification exemptions must name existing retiring sets without a supplied key.")
    if keep:
        _, trusted, _ = _checker_data(CHECKER)
        expected.update({name: trusted[name] for name in keep if trusted.get(name, {}).get("retiring")})
    passed = True
    for name in sorted(actual.keys() | expected.keys()):
        matches = name in expected and expected[name] == actual.get(name)
        print(f"{name}: {'PASS' if matches else 'FAIL'}")
        passed &= matches
    return 0 if passed else 1


def main(argv: list[str] | None = None) -> int:
    parser = PublicArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--apply", metavar="JSON", help="replace only the marked checker block without reading keys")
    modes.add_argument("--verify", action="store_true", help="compare the entire checker registry")
    parser.add_argument("--checker", metavar="PATH", help="checker to update with --apply")
    parser.add_argument("--candidate", metavar="PATH", help="checker data to read with --verify")
    parser.add_argument("--keep-set", action="append", default=[], metavar="NAME")
    parser.add_argument("--drop-set", action="append", default=[], metavar="NAME")
    parser.add_argument("--identifiers", metavar="PATH")
    parser.add_argument("--key", action="append", metavar="NAME=PATH")
    parser.add_argument("--list-version", metavar="VERSION")
    parser.add_argument("--output", metavar="JSON", help="new JSON file outside the worktree")
    args = parser.parse_args(argv)
    private_args = (args.identifiers, args.key, args.list_version)
    if args.apply:
        if not args.checker or any(private_args) or args.output or args.candidate:
            parser.error("invalid apply arguments")
    elif (not all(private_args) or args.checker or args.drop_set
          or (args.verify and args.output)
          or (not args.verify and (not args.output or args.candidate or args.keep_set))):
        parser.error("invalid generation or verification arguments")

    try:
        if args.apply:
            _apply(args)
            return 0
        output = _private_path(args.output, output=True) if args.output else None
        sets = _generate(args)
        if args.verify:
            return _verify(args, sets)
        with output.open("x", encoding="utf-8") as stream:
            json.dump(sets, stream, indent=2)
            stream.write("\n")
        for name, denylist in sets.items():
            print(f"{name}: {len(denylist['tokens'])}; list version {args.list_version}", file=sys.stderr)
        return 0
    except InputError as error:
        print(error, file=sys.stderr)
    except (OSError, ValueError, RuntimeError, TypeError, SyntaxError):
        print("Could not read or write the requested data.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
