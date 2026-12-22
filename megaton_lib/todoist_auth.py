"""Interactive Todoist authorization and offline token status."""

import argparse
import getpass
import json
from pathlib import Path
import secrets
import sys
from urllib.parse import parse_qs, urlencode, urlsplit
import warnings

from .todoist_client import TodoistAuthError, TodoistError, _id
from .todoist_oauth import TokenFile


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes unrecognized arguments, including accidental secrets.
        super().error("Invalid arguments. Use --help and enter credentials only at the hidden prompts.")


def _prompt(label):
    # Never allow getpass to fall back to echoed input.
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        value = getpass.getpass(label).strip()
    if not value:
        raise TodoistAuthError("Missing authorization input.")
    return value


def _init(args, source):
    _id(args.expected_user_id)
    source.check_destination(args.replace)
    state = secrets.token_urlsafe(32)
    params = dict(client_id=args.client_id, scope=args.scope, state=state)
    if args.redirect_uri:
        params["redirect_uri"] = args.redirect_uri
    print("https://app.todoist.com/oauth/authorize?" + urlencode(params), file=sys.stderr, flush=True)
    reply = _prompt("Redirect URL or authorization code: ")
    if "://" in reply:
        query = parse_qs(urlsplit(reply).query, keep_blank_values=True)
        if "error" in query or len(query.get("code", [])) != 1 or len(query.get("state", [])) != 1:
            raise TodoistAuthError("Invalid authorization redirect.")
        code, returned = query["code"][0], query["state"][0]
    else:
        code, returned = reply, _prompt("State from the redirect: ")
    if not code or not secrets.compare_digest(returned.encode(), state.encode()):
        raise TodoistAuthError("Invalid authorization code or state mismatch.")
    return source.initialize(client_id=args.client_id, client_secret=_prompt("Client secret: "),
                             code=code, scope=args.scope, redirect_uri=args.redirect_uri,
                             expected_user_id=args.expected_user_id, replace=args.replace)


def main(argv=None):
    parser = _Parser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", allow_abbrev=False)
    status = commands.add_parser("status", allow_abbrev=False)
    for sub in (init, status):
        sub.add_argument("--token-file", type=Path, required=True)
    init.add_argument("--client-id", required=True)
    init.add_argument("--scope", required=True)
    init.add_argument("--expected-user-id", required=True)
    init.add_argument("--redirect-uri")
    init.add_argument("--replace", action="store_true")
    args = parser.parse_args(argv)
    try:
        source = TokenFile(args.token_file)
        result = source.status() if args.command == "status" else _init(args, source)
    except TodoistError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (Exception, KeyboardInterrupt):
        print("Todoist authorization failed. Check the inputs and terminal.", file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
