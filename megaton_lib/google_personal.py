"""Shared CLI plumbing for personal Calendar and Drive operations."""

import argparse
import json
import os
from pathlib import Path
import shlex
import sys

from . import audit_log, credentials
from .cli_help import MegatonHelpFormatter
from .service_guard import AccountMismatchError, ReadbackFailed, WriteOutcomeUnknown

PREFIX = "https://www.googleapis.com/auth/"


class InputError(ValueError):
    """Safe guidance to include in the JSON response."""


def connect(service, account, requirements, *, home=None):
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    from googleapiclient.discovery import build
    from megaton.auth.store import DEFAULT_HOME, HOME_ENV

    store_home = home or os.environ.get(HOME_ENV)

    def check(scopes):
        missing = [
            PREFIX + group[0]
            for group in requirements
            if not any(PREFIX + scope in scopes for scope in group)
        ]
        if missing:
            command = "megaton auth"
            if store_home:
                location = Path(store_home).expanduser().resolve()
                if location != Path(DEFAULT_HOME).expanduser().resolve():
                    command += f" --home {shlex.quote(str(location))}"
            raise InputError(
                f"{command} login --account {shlex.quote(account)} "
                f"--scopes {','.join(missing)} --no-browser --port 8765"
            )

    kwargs = {'home': home} if home else {}
    path, expected = credentials.store_user_token(account, **kwargs)
    info = json.loads(Path(path).read_text())
    if (
        info.get("type", "authorized_user") != "authorized_user"
        or "private_key" in info
    ):
        raise InputError("Use a stored user OAuth token.")
    scopes = info.get("scopes") or []
    if isinstance(scopes, str):
        scopes = scopes.split()
    if not isinstance(scopes, list) or not all(isinstance(s, str) for s in scopes):
        raise InputError("Invalid stored scopes.")
    check(scopes)
    creds = Credentials.from_authorized_user_info(info, scopes=scopes)
    if creds.granted_scopes is not None:
        check(creds.granted_scopes)
    if not creds.valid:
        creds.refresh(Request())
    if creds.granted_scopes is not None:
        scopes = creds.granted_scopes
        check(scopes)
    api = build(
        service, "v3", credentials=creds, cache_discovery=False, static_discovery=True
    )
    return api, expected, frozenset(scopes)


def pages(method, key, limit=None, **params):
    rows = []
    token = None
    while True:
        page = method(pageToken=token, **params).execute()
        rows.extend(page.get(key, []))
        token = page.get("nextPageToken")
        if not token or (limit is not None and len(rows) >= limit):
            return rows[:limit]


def positive(value):
    if int(value) <= 0:
        raise argparse.ArgumentTypeError("Expected a positive integer")
    return int(value)


def invalid_args(message):
    raise InputError("Invalid arguments. See --help.")


def commands(parser, guard, scopes, names):
    parser.error = invalid_args
    subs = parser.add_subparsers(dest="command", required=True)
    if set(names) != set(scopes):
        raise RuntimeError("Missing command or scope declaration")
    for name in names:
        sub = subs.add_parser(
            name, formatter_class=MegatonHelpFormatter, allow_abbrev=False
        )
        sub.error = invalid_args
        sub.add_argument("--account", required=True, help="Stored user alias or email")
        sub.add_argument("--home", help="Credential store directory (default: MEGATON_HOME or the standard store)")
        if guard.is_write(name):
            sub.add_argument(
                "--apply", action="store_true", help="Apply once after preview"
            )
        yield name, sub


def main(argv, parser, guard, client):
    argv = sys.argv[1:] if argv is None else argv
    result = dict(
        schema_version=f"{guard.service}/v1",
        ok=False,
        exit_code=1,
        action=argv[0] if argv else None,
        applied=False,
        verified=False,
        account=None,
        errors=[],
        next_action=None,
    )
    try:
        args = parser.parse_args(argv)
        name = args.command
        requirements = client.SCOPES[name]
        if callable(requirements):
            requirements = requirements(args)
        home = {"home": args.home} if args.home else {}
        api, expected, args.grants = connect(guard.service, args.account, requirements, **home)
        result["account"] = guard.check_account(expected, client.identity(api))
        if guard.is_write(name):
            if args.apply and audit_log.audit_path(guard.service) is None:
                raise InputError("Enable the service audit log before applying.")
            data = client.run(api, args, result, guard)
            result.update(applied=args.apply, verified=args.apply)
            if not args.apply:
                result["next_action"] = "Review the preview before using --apply."
        else:
            try:
                data = client.run(api, args, result, guard)
            except Exception as exc:
                audit_log.write_audit(
                    guard.service,
                    operation=name,
                    account=result["account"],
                    apply=False,
                    phase="result",
                    ok=False,
                    exception=type(exc).__name__,
                )
                raise
            audit_log.write_audit(
                guard.service,
                operation=name,
                account=result["account"],
                apply=False,
                phase="result",
                ok=True,
                count=data.get("permission_count", len(data.get("items", [data]))),
                details={"owner_only": data["owner_only"]}
                if "owner_only" in data
                else None,
            )
        result.update(data, ok=True, exit_code=0)
    except Exception as exc:
        result["errors"] = [type(exc).__name__]
        if isinstance(exc, (WriteOutcomeUnknown, ReadbackFailed)):
            result["applied"] = True if isinstance(exc, ReadbackFailed) else None
            result["next_action"] = (
                "結果不明。再送せず、対象を読み取って確認してください。"
            )
            if guard.service == "drive" and not result.get("file_id"):
                result["next_action"] = (
                    "結果不明。再送せず、名前で検索して親フォルダーを確認してください。"
                )
            if isinstance(exc, ReadbackFailed) and isinstance(exc.original, InputError):
                result["next_action"] += str(exc.original)
        elif isinstance(exc, (InputError, AccountMismatchError, audit_log.AuditError)):
            result["next_action"] = str(exc)
        else:
            result["next_action"] = (
                "Check account, inputs and access. No automatic retry."
            )
    print(json.dumps(result, ensure_ascii=False))
    return result["exit_code"]
