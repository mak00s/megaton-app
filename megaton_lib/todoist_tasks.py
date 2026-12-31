"""JSON CLI for caller-selected task handoffs, not general project management."""

from __future__ import annotations

import json
import os
from pathlib import Path

from .audit_log import AuditError
from .cli_help import build_parser
from .todoist_client import GUARD, OPERATIONS, SCHEMA_VERSION, TodoistClient, TodoistError, _timestamp, task_fingerprint


def _parser():
    parser = build_parser(
        description="Todoist task handoff: list/get/projects/completed/create/complete/rename/restore-occurrence/update/label/verify. Writes preview by default.",
        examples=[
            "TODOIST_TOKEN=... python -m megaton_lib.todoist_tasks list --label my-work",
            "python -m megaton_lib.todoist_tasks create --content 'Review report'",
            "python -m megaton_lib.todoist_tasks create --content 'Review report' --apply --receipt output/task.json",
            "python -m megaton_lib.todoist_tasks get --task-id TASK_ID",
            "python -m megaton_lib.todoist_tasks complete --task-id TASK_ID --expected-fingerprint HASH --apply --receipt output/complete.json",
            "python -m megaton_lib.todoist_tasks verify --receipt output/task.json",
        ],
        notes=["Set either TODOIST_TOKEN or TODOIST_TOKEN_FILE. No credential discovery or browser/connector fallback.",
               "Keep receipts private and durable. Never delete an unknown receipt to retry.",
               "Recurring completion requires --expected-occurrence and --expected-fingerprint. Applying update or label requires a confirmed account and private project."],
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("list", "get", "create", "complete", "rename", "restore-occurrence", "verify",
                 "projects", "completed", "update", "label"):
        sub = commands.add_parser(name, allow_abbrev=name not in {"update", "label"})
        sub.add_argument("--expected-user-id", help="Todoist account identity guard. Required to apply update or label.")
        if name in {"get", "complete", "rename", "restore-occurrence", "update", "label"}:
            sub.add_argument("--task-id", required=True, help="Explicit Todoist task ID, not a title or URL.")
        if GUARD.is_write(name) or name == "verify":
            sub.add_argument("--receipt", type=Path, required=name == "verify",
                             help="Private durable receipt; required when writing with --apply.")
        if GUARD.is_write(name):
            sub.add_argument("--apply", action="store_true", help="Perform one write after review; default is preview.")
        if name in {"create", "list"}:
            sub.add_argument("--label", action="append" if name == "create" else "store")
            sub.add_argument("--project-id")
        if name == "completed":
            sub.add_argument("--since", required=True, help="ISO timestamp with timezone, inclusive.")
            sub.add_argument("--until", required=True, help="ISO timestamp with timezone, exclusive.")
            sub.add_argument("--project-id")
        if name in {"update", "label"}:
            sub.add_argument("--expected-fingerprint", required=True)
        if name == "label":
            sub.add_argument("--add", action="append", default=[])
            sub.add_argument("--remove", action="append", default=[])
        if name in {"create", "update"}:
            sub.add_argument("--content", required=name == "create")
            sub.add_argument("--description", default="" if name == "create" else None)
            sub.add_argument("--priority", type=int, choices=(1, 2, 3, 4),
                             help="Native API value, passed unchanged; omitted uses Todoist's default.")
            sub.add_argument("--due", help="Natural-language due date, interpreted by Todoist in account context.")
        if name == "create":
            sub.add_argument("--parent-id")
        if name == "complete":
            sub.add_argument("--expected-fingerprint", help="From get/preview; rejects intervening task edits.")
            sub.add_argument("--expected-occurrence", help="Exact reviewed recurring due.date; completes only that occurrence.")
        if name == 'restore-occurrence':
            sub.add_argument('--expected-due', required=True, help='Current reviewed YYYY-MM-DD due date.')
            sub.add_argument('--occurrence-date', required=True, help='Earlier approved YYYY-MM-DD occurrence to restore.')
            sub.add_argument('--expected-fingerprint', required=True, help='Reviewed current task fingerprint.')
        if name == 'rename':
            sub.add_argument('--content', required=True, help='Reviewed new task name; schedule is preserved.')
            sub.add_argument('--expected-fingerprint', required=True, help='Reviewed current task fingerprint.')
    if set(commands.choices) != {op.name for op in OPERATIONS}:
        raise RuntimeError("Todoist commands and operation declarations differ.")
    return parser


def main(argv=None) -> int:
    args = _parser().parse_args(argv)
    try:
        if GUARD.is_write(args.command) and args.apply and args.receipt is None:
            raise TodoistError("--apply requires --receipt.")
        if args.command in {"update", "label"} and args.expected_user_id is None:
            args.expected_user_id = os.getenv("TODOIST_EXPECTED_USER_ID")
        client = TodoistClient.from_env(expected_user_id=args.expected_user_id)
        if args.command == "list":
            result = {"ok": True, "tasks": client.list_tasks(label=args.label, project_id=args.project_id)}
        elif args.command == "projects":
            result = {"ok": True, "projects": client.list_projects()}
        elif args.command == "completed":
            try:
                since, until = _timestamp(args.since), _timestamp(args.until)
            except ValueError:
                raise TodoistError("Use ISO timestamps with timezones for --since and --until.") from None
            result = {"ok": True, "tasks": client.list_completed_tasks(
                since=since, until=until, project_id=args.project_id)}
        elif args.command == "update":
            result = client.update_task(args.task_id, expected_fingerprint=args.expected_fingerprint,
                                        content=args.content, description=args.description, priority=args.priority,
                                        due_string=args.due, apply=args.apply, receipt_path=args.receipt)
        elif args.command == "label":
            result = client.set_labels(args.task_id, expected_fingerprint=args.expected_fingerprint,
                                       add=args.add, remove=args.remove, apply=args.apply, receipt_path=args.receipt)
        elif args.command == "get":
            task = client.get_task(args.task_id)
            result = {"ok": True, "task": task, "fingerprint": task_fingerprint(task)}
        elif args.command == "create":
            result = client.create_task(content=args.content, description=args.description,
                                        priority=args.priority, due_string=args.due, labels=args.label,
                                        project_id=args.project_id, parent_id=args.parent_id,
                                        apply=args.apply, receipt_path=args.receipt)
        elif args.command == "complete":
            result = client.complete_task(args.task_id, expected_fingerprint=args.expected_fingerprint,
                                          expected_occurrence=args.expected_occurrence,
                                          apply=args.apply, receipt_path=args.receipt)
        elif args.command == 'rename':
            result = client.rename_task(args.task_id, content=args.content,
                     expected_fingerprint=args.expected_fingerprint,
                     apply=args.apply, receipt_path=args.receipt)
        elif args.command == 'restore-occurrence':
            result = client.restore_recurring_occurrence(args.task_id, expected_due=args.expected_due,
                     occurrence_date=args.occurrence_date, expected_fingerprint=args.expected_fingerprint,
                     apply=args.apply, receipt_path=args.receipt)
        else:
            result = client.verify_receipt(args.receipt)
        print(json.dumps({"schema_version": SCHEMA_VERSION, "command": args.command, **result}, ensure_ascii=False))
        return 0 if result["ok"] else 1
    except Exception as exc:
        message = str(exc) if isinstance(exc, (TodoistError, AuditError)) else "Todoist operation failed; inspect local input/receipt. No automatic retry."
        print(json.dumps({"schema_version": SCHEMA_VERSION, "command": args.command, "ok": False,
                          "verified": False, "error": message, "next_step": "Inspect before retrying."}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
