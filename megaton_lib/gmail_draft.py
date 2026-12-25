"""Gmail read and draft CLI. No connector/browser fallback and no send command."""

from __future__ import annotations

import hashlib
import json
import mimetypes
import os
import shlex
import sys
from pathlib import Path

from urllib.parse import quote, urlencode

from .gmail_audit import AuditError, audit, audit_details
from .service_guard import NO_READBACK, Operation, ServiceGuard, WriteOutcomeUnknown
from .cli_help import build_parser, MegatonHelpFormatter


READ_COMMANDS = ("search", "message", "thread", "attachment", "drafts", "labels")
OPERATIONS = (
    *(Operation(name, "read") for name in (*READ_COMMANDS, "get", "verify")),
    *(Operation(name, "write", ("create",)) for name in ("create", "reply", "forward")),
    Operation("update", "write", ("update",)),
    Operation("label", "write", ("label",)),
)
GUARD = ServiceGuard("gmail", OPERATIONS)


def create_parser():
    parser = build_parser(
        description="Read Gmail and manage drafts. Never sends mail.",
        examples=[
            "python -m megaton_lib.gmail_draft reply --message-id ID --reply-all --body-file reply.txt",
            "python -m megaton_lib.gmail_draft get --draft-id ID --body-output draft.txt",
            "python -m megaton_lib.gmail_draft update --draft-id ID --expected-fingerprint HASH --attach report.pdf --apply",
            "python -m megaton_lib.gmail_draft update --draft-id ID --expected-fingerprint HASH --body-html-file body.html",
        ],
        notes=["Set GMAIL_DRAFT_TOKEN_PATH (user OAuth) and GMAIL_DRAFT_EXPECTED_EMAIL.",
               "Writes default to preview. --apply writes once and verifies by reading back.",
               "No automatic retry, alternative connector, browser fallback, or sending."],
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("create", "reply", "get", "update", "verify", "forward", "label", *READ_COMMANDS):
        sub = commands.add_parser(name, formatter_class=MegatonHelpFormatter, allow_abbrev=not GUARD.is_write(name))
        sub.add_argument("--account", help="Credential-store user (alias or email); replaces GMAIL_DRAFT_TOKEN_PATH")
        sub.add_argument("--expected-email", default=os.getenv("GMAIL_DRAFT_EXPECTED_EMAIL", ""),
                         help="Required OAuth mailbox identity; mismatches stop before writing")
        sub.add_argument("--format", choices=("json", "text"), default="json", help="Result output")
        sub.add_argument("--url-authuser", action="store_true", help="Include account email in Gmail URLs")
        if name == "label":
            target = sub.add_mutually_exclusive_group(required=True)
            target.add_argument("--message-id")
            target.add_argument("--thread-id")
            sub.add_argument("--add", action="append", default=[], help="Label name or ID")
            sub.add_argument("--remove", action="append", default=[], help="Label name or ID")
            for flag, dest, label in (("star", "add", "STARRED"), ("unstar", "remove", "STARRED"),
                                      ("read", "remove", "UNREAD"), ("unread", "add", "UNREAD")):
                sub.add_argument("--" + flag, action="append_const", dest=dest, const=label)
            archive = sub.add_mutually_exclusive_group()
            archive.add_argument("--archive", action="store_true", help="Remove INBOX")
            archive.add_argument("--unarchive", action="store_true", help="Add INBOX")
            sub.add_argument("--apply", action="store_true", help="Modify once and verify")
        if name in ("search", "drafts"):
            sub.add_argument("--query", required=name == "search", help="Gmail search expression")
            sub.add_argument("--max", type=int, default=20, help="Page size (1-100)")
            sub.add_argument("--page-token", help="next_page_token from the previous page")
        if name == "search":
            sub.add_argument("--by", choices=("message", "thread"), default="message")
            sub.add_argument("--snippet", action="store_true", help="Include sensitive message snippets")
        if name in ("message", "attachment"):
            sub.add_argument("--message-id", required=True)
        if name == "thread":
            sub.add_argument("--thread-id", required=True)
            sub.add_argument("--body-output-dir", type=Path, help="New private directory for message bodies")
        if name == "attachment":
            selector = sub.add_mutually_exclusive_group(required=True)
            selector.add_argument("--part-id", help="Gmail MIME part ID from message or thread (recommended)")
            selector.add_argument("--index", type=int, help="Zero-based index in this message's attachment list")
            selector.add_argument("--attachment-id", help="Legacy ID that can change between calls")
            selector.add_argument("--filename")
            sub.add_argument("--output", type=Path, required=True, help="New file only, mode 0600")
        if name in ("get", "update", "verify"):
            sub.add_argument("--draft-id", required=True, help="Gmail draft ID, not its message ID")
        if name in ("get", "message"):
            sub.add_argument("--body-output", type=Path, help="Explicit sensitive body export; new file only, mode 0600")
            sub.add_argument("--body-format", choices=("plain", "html"),
                             help="Body representation to export; default prefers plain, then HTML")
        if name == "verify":
            sub.add_argument("--expected-json", type=Path, required=True,
                             help="Saved preview/get/write JSON containing the expected content summary")
        if name in ("create", "reply", "update", "forward"):
            sub.add_argument("--apply", action="store_true", help="Create/update on Gmail; never send")
            sub.add_argument("--expect-signature", action="append", help="Expected signature text; repeat for alternatives")
            bodies = sub.add_mutually_exclusive_group(required=name in ("create", "reply"))
            bodies.add_argument("--body-file", type=Path, help="UTF-8 plain-text body")
            bodies.add_argument("--body-html-file", type=Path, help="UTF-8 HTML body; generates text/plain")
            if name == "forward":
                sub.add_argument("--message-id", required=True)
                sub.add_argument("--to", action="append", required=True)
                sub.add_argument("--no-attachments", action="store_true", help="Omit original attachments")
            files = sub.add_mutually_exclusive_group()
            files.add_argument("--attach", action="append", type=Path,
                               help="Repeat for each file; update replaces ordinary attachments, preserves inline parts")
            if name == "update":
                files.add_argument("--clear-attachments", action="store_true", help="Remove ordinary attachments; preserve inline parts")
                sub.add_argument("--expected-fingerprint", required=True, help="Fingerprint from get; refuses stale updates")
        if name in ("create", "update"):
            sub.add_argument("--to", action="append", required=name == "create", help="To addresses; repeatable")
            sub.add_argument("--cc", action="append", help="CC addresses; repeatable")
            sub.add_argument("--bcc", action="append", help="Explicit BCC addresses; never inherited from a reply source")
            sub.add_argument("--subject", required=name == "create", help="Subject; threaded drafts cannot change it")
            if name == "update":
                sub.add_argument("--clear-cc", action="store_true", help="Remove CC")
                sub.add_argument("--clear-bcc", action="store_true", help="Remove BCC")
        if name == "reply":
            sub.add_argument("--quote", action="store_true", help="Include original body")
            sub.add_argument("--quote-locale", choices=("ja", "en"), default="ja")
            sub.add_argument("--message-id", required=True, help="Source Gmail message ID, not RFC Message-ID or thread ID")
            recipients = sub.add_mutually_exclusive_group()
            recipients.add_argument("--reply-all", dest="reply_all", action="store_true", default=True,
                                    help="Include original To/CC, excluding self and duplicates (default)")
            recipients.add_argument("--sender-only", dest="reply_all", action="store_false",
                                    help="Reply only to Reply-To (or From); do not inherit original To/CC")
            sub.add_argument("--self-alias", action="append", default=[], help="Additional own address to exclude; repeatable")
    if set(commands.choices) != {op.name for op in OPERATIONS}:
        raise RuntimeError("Gmail commands and operation declarations differ")
    return parser


def _attachments(args):
    if getattr(args, "clear_attachments", False):
        return []
    paths = getattr(args, "attach", None)
    if paths is None:
        return None
    return [(p.name, p.read_bytes(), mimetypes.guess_type(p.name)[0] or "application/octet-stream") for p in paths]


def _write_private(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        output = os.fdopen(fd, "wb")
        fd = None
        with output:
            output.write(data)
    except Exception:
        try:
            if fd is not None:
                os.close(fd)
        finally:
            path.unlink(missing_ok=True)
        raise


def _save_body(client, view, row, path, *, index=None, body_format=None):
    warnings = []
    kind, data = client.export_body(view, body_format, body_warnings=warnings)
    if index is not None:
        path = path / f"{index:04d}.{'txt' if kind == 'plain' else 'html'}"
    _write_private(path, data)
    row["body_output"] = str(path)
    if index is None:
        row["body_format"] = kind
    if warnings:
        row["warnings"] = warnings


def _read(client, args):
    if args.command == "labels":
        return {"items": client.list_labels()}
    if args.command in ("search", "drafts"):
        options = dict(limit=args.max, page_token=args.page_token)
        if args.command == "drafts":
            return client.drafts_page(args.query, **options)
        return client.search_page(args.query, by=args.by, snippet=args.snippet, **options)
    if args.command == "thread":
        views = client.thread_views(args.thread_id)
        rows = [view.summary() for view in views]
        result = {"thread_id": args.thread_id, "items": rows}
        directory = args.body_output_dir
        if directory:
            from .gmail_client import GmailValidationError, RefreshError

            directory.mkdir(mode=0o700)
            failures = []
            refresh_failed = False
            for index, (view, row) in enumerate(zip(views, rows), 1):
                if not row["has_body"]:
                    continue
                try:
                    if refresh_failed:
                        _, parts = view.body_parts()
                        if any(part["body"].get("attachmentId") for part in parts):
                            raise RefreshError("Skipping fetch after authentication failure")
                    _save_body(client, view, row, directory, index=index)
                except Exception as exc:
                    if isinstance(exc, RefreshError):
                        refresh_failed = True
                    # Match the CLI error contract without exposing exception text.
                    error = "ValueError" if type(exc) is GmailValidationError else type(exc).__name__
                    row.update(body_output=None, errors=[error])
                    failures.append(row)
            if failures:
                result.update(ok=False, exit_code=1,
                              failed_message_ids=[row["message_id"] for row in failures],
                              errors=list(dict.fromkeys(row["errors"][0] for row in failures)))
        return result
    view = client.message_view(args.message_id)
    row = view.summary()
    if args.command == "attachment":
        part = view.select_attachment(part_id=args.part_id, index=args.index,
                                      attachment_id=args.attachment_id, filename=args.filename)
        data = client.part_bytes(view, part)
        _write_private(args.output, data)
        row.update(output=str(args.output), size=len(data), sha256=hashlib.sha256(data).hexdigest())
    elif args.body_output:
        _save_body(client, view, row, args.body_output, body_format=args.body_format)
    return row


def _add_urls(row, account, *, draft=False):
    root = "https://mail.google.com/mail/"
    query = "?" + urlencode({"authuser": account}) if account else ""
    if draft:
        message_id = row.get("message_id")
        # A failed update may retain the pre-write ID. Only a comparison
        # mismatch still has a freshly read active draft.
        active = all(error.startswith("mismatch:") for error in row.get("errors", []))
        row["draft_url_unverified"] = (
            root + "u/0/" + query + "#drafts?compose=" + quote(message_id, safe="")
            if message_id and row.get("draft_id") and active
            else None
        )
    root += query
    for key in ("message", "thread"):
        identifier = row.get(key + "_id")
        row[key + "_url"] = root + "#all/" + quote(identifier, safe="") if identifier else None
    row["url"] = row["thread_url"] or row["message_url"]


def _undo_commands(args, result):
    commands = []
    for message_id, change in result["changes"].items():
        added, removed = change["add"], change["remove"]
        if not added and not removed:
            continue
        command = ["python", "-m", "megaton_lib.gmail_draft", "label", "--message-id", message_id]
        if args.account:
            command.extend(["--account", args.account])
        command.extend(["--expected-email", result["account"]])
        for identifier in added:
            command.extend(["--archive"] if identifier == "INBOX" else ["--remove", identifier])
        for identifier in removed:
            command.extend(["--unarchive"] if identifier == "INBOX" else ["--add", identifier])
        commands.append(shlex.join(command))
    return commands


def _run(args):
    # Help works without the optional Google dependencies installed.
    from .gmail_client import (
        GmailClient, GmailDraftContent, GmailValidationError, SCOPES_DETECT, SCOPES_DRAFT,
        SCOPES_METADATA, SCOPES_MODIFY, SCOPES_REPLY, credentials_from_authorized_user_file,
        load_draft_credentials_from_env, mime_body, signature_missing,
    )

    token_path = None
    if getattr(args, "account", None):
        from .credentials import store_user_token

        token_path, store_email = store_user_token(args.account)
        args.expected_email = args.expected_email or store_email
    if not args.expected_email:
        raise GmailValidationError("Set GMAIL_DRAFT_EXPECTED_EMAIL or --expected-email before accessing Gmail")
    for field in ("cc", "bcc"):
        if getattr(args, f"clear_{field}", False) and getattr(args, field, None):
            raise GmailValidationError(f"--{field} and --clear-{field} cannot be combined")
    scopes = SCOPES_REPLY if args.command in ("reply", "forward") else SCOPES_DRAFT
    if args.command == "label":
        scopes = SCOPES_MODIFY
    if args.command in READ_COMMANDS:
        scopes = SCOPES_METADATA if args.command == "labels" else SCOPES_DETECT
    options = {"draft_read": True} if args.command in ("drafts", "get", "verify") else {}
    creds = (credentials_from_authorized_user_file(token_path, scopes, **options) if token_path
             else load_draft_credentials_from_env(scopes=scopes, **options))
    client = GmailClient(creds)
    account = client.assert_account(args.expected_email)
    base = {"schema_version": "gmail-draft/v1", "ok": True, "exit_code": 0,
            "action": args.command, "applied": False, "verified": False,
            "account": account, "draft_id": None, "message_id": None, "errors": []}
    if args.command in READ_COMMANDS:
        return {**base, **_read(client, args)}
    if args.command == "label":
        plan = client.change_labels(
            expected_email=account, message_id=args.message_id, thread_id=args.thread_id,
            add=args.add, remove=args.remove, archive=args.archive, unarchive=args.unarchive,
            apply=GUARD.is_write(args.command) and args.apply,
            before_write=lambda row: audit(args, {**base, **row}, before_write=True))
        result = {**base, **plan}
        result["undo_commands"] = _undo_commands(args, result)
        return result
    if args.command in ("get", "verify"):
        draft = client.get_draft(args.draft_id)
        result = {**base, **draft.summary()}
        if args.command == "get" and args.body_output:
            preference = (args.body_format,) if args.body_format else ("plain", "html")
            body = mime_body(draft.content.message, preference)
            if body is None:
                raise GmailValidationError("No exportable text body")
            _write_private(args.body_output, body.get_content().encode("utf-8"))
            result["body_output"] = str(args.body_output)
        if args.command == "verify":
            expected = json.loads(args.expected_json.read_text(encoding="utf-8"))
            result.update(client.verify_draft_summary(draft, expected=expected))
        return result
    body = args.body_file.read_text(encoding="utf-8") if args.body_file else None
    html = args.body_html_file.read_text(encoding="utf-8") if args.body_html_file else None
    attachments = _attachments(args)
    if args.command == "forward":
        content = client.prepare_forward(args.message_id, expected_email=account, to=args.to,
                                         body_text=body, body_html=html, attachments=attachments,
                                         include_attachments=not args.no_attachments)
    elif args.command == "reply":
        content = client.prepare_reply(args.message_id, expected_email=account, body_text=body,
                                       body_html=html, quote=args.quote, quote_locale=args.quote_locale,
                                       reply_all=args.reply_all, self_aliases=args.self_alias, attachments=attachments)
    elif args.command == "create":
        content = GmailDraftContent.new(sender=account, to=args.to, cc=args.cc, bcc=args.bcc,
                                       subject=args.subject, body_text=body, body_html=html, attachments=attachments)
    else:
        draft = client.get_draft(args.draft_id)
        if draft.fingerprint != args.expected_fingerprint:
            raise GmailValidationError("Draft changed since read; get and review it again")
        content = draft.content.updated(body_text=body, body_html=html, to=args.to,
                                        cc=[] if args.clear_cc else args.cc,
                                        bcc=[] if args.clear_bcc else args.bcc,
                                        subject=args.subject, attachments=attachments)
        base.update(draft_id=draft.id, message_id=draft.message_id, fingerprint=draft.fingerprint)
    signatures = args.expect_signature or [os.getenv("MEGATON_GMAIL_SIGNATURE", "")]
    signatures = [value for value in signatures if value.strip()]
    if not signatures:
        base["signature_check"] = "not_configured"
    elif signature_missing(content.message, signatures):
        base["signature_check"] = "missing"
        base["warnings"] = ["expected_signature_missing"]
    else:
        base["signature_check"] = "ok"
    preview = {**base, **content.summary()}

    def save():
        print("gmail-draft: writing once, then reading back for verification", file=sys.stderr)
        result = client.save_draft(content, expected_email=account,
                                   draft_id=args.draft_id if args.command == "update" else None,
                                   expected_fingerprint=args.expected_fingerprint if args.command == "update" else None)
        return {**base, **result, "action": args.command}

    try:
        return GUARD.run_write(args.command, account=account, apply=args.apply, preview=lambda: preview,
                               write=save, readback=NO_READBACK, details=audit_details(args, preview),
                               record_result=False)
    except WriteOutcomeUnknown as exc:
        # save_draft already returns structured write/readback failures. Keep
        # preflight exceptions in the CLI's existing error and audit contract.
        raise exc.original from None


def main(argv=None) -> int:
    args = create_parser().parse_args(argv)
    exception = None
    try:
        result = _run(args)
    except Exception as exc:
        exception = type(exc).__name__
        result = {"schema_version": "gmail-draft/v1", "ok": False, "exit_code": 1,
                  "action": args.command, "applied": False, "verified": False,
                  "draft_id": getattr(args, "draft_id", None),
                  "errors": [type(exc).__name__],
                  "next_action": str(exc) if isinstance(exc, AuditError) else
                  "Check user OAuth token/scopes, input files and network. No automatic fallback or retry."}
        if isinstance(exc, ValueError):
            from .gmail_client import AttachmentSelectionError, GmailDraftStateError, GmailValidationError, GmailScopeError

            if type(exc) is GmailValidationError:
                result["errors"] = ["ValueError"]  # Preserve the draft CLI error contract.
            if isinstance(exc, (GmailValidationError, GmailScopeError)):
                result["next_action"] = str(exc)
            if isinstance(exc, AttachmentSelectionError):
                result.update(exc.summary)

            if isinstance(exc, GmailDraftStateError):
                result.update(exc.result())
    audit(args, result, exception=exception)
    authuser = result.get("account") if args.url_authuser else None
    _add_urls(result, authuser, draft=args.command in ("create", "reply", "forward", "get", "update", "verify"))
    for item in result.get("items", []):
        _add_urls(item, authuser, draft=args.command == "drafts")
    result = {"account": None, "draft_id": None, "message_id": None, "thread_id": "",
              "fingerprint": None, "sender": [], "to": [], "cc": [], "bcc": [],
              "subject": "", "in_reply_to": "", "references": "",
              "attachments": [], "body_parts": [], **result}
    if args.format == "json":
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print(f"{result['action']}: ok={result['ok']} applied={result['applied']} verified={result['verified']}")
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return result["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
