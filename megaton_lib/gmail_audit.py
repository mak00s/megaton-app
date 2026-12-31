"""Gmail-specific audit metadata and compatibility exports."""

from .audit_log import (
    AuditError as AuditError, _append as _append, _system_hostname as _system_hostname,
    socket as socket, subprocess as subprocess, sys as sys, write_audit,
)


def audit_details(args, result):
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
    return metadata


def audit(args, result, *, before_write=False, exception=None):
    errors = result.get("errors", [])
    if errors and errors[0].startswith(("write_outcome_unknown:", "readback_failed:")):
        exception = errors[0].split(":", 1)[1]
    items = result.get("items")
    write_audit(
        "gmail", operation=args.command, account=result.get("account") or args.expected_email or args.account,
        apply=getattr(args, "apply", False), phase="before_write" if before_write else "result",
        ok=result["ok"], exception=exception, details=audit_details(args, result),
        count=len(items) if items is not None else int(result["ok"] and not before_write),
    )
