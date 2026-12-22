# Todoist Consumer Runbook

Consumer scope and migration boundaries: [rollout inventory](todoist-consumers.md).

## Runtime

The canonical shared checkout is `~/Repos/megaton-app`. On this Mac, `.venv`
links to the shared uv-managed Python 3.13 runtime `~/.venvs/py313`, with the
local `megaton-app` checkout installed editable. Use the existing environment;
do not run `uv sync` or recreate it for task handoffs. Setup/rebuild is owned by
`~/Repos/dotfiles/shared-env.sh`. Check the actual module from a consumer root:

```bash
"$HOME/Repos/megaton-app/.venv/bin/python" -c 'import sys; import megaton_lib.todoist_client as t; print(sys.version, t.__file__)'
```

Other environments may use an explicitly selected runtime containing the reviewed
shared client. See the consumer's `docs/todoist.md`. No new scheduled task
completion hooks are installed.

From a consumer root (not from the shared source directory, which shadows installs):

```bash
TODOIST_PY="$HOME/Repos/megaton-app/.venv/bin/python"
"$TODOIST_PY" -c 'from importlib.metadata import version; import megaton_lib.todoist_client as t; print(version("megaton-app"), t.__file__)'
"$TODOIST_PY" -m megaton_lib.todoist_tasks --help
```

The module must come from the intended environment and reviewed source. Recurring
completion needs `complete --expected-occurrence` support; older releases reject
it. Never silently use a stale global Python.

The legacy `.venv-tasks` directory is retired on this Mac. Its remaining files
are not a supported runtime and must not be selected by agents or old commands.
Do not delete it without checking external callers; use the shared `.venv` above.

## Credentials and Selection

Supply `TODOIST_TOKEN` through the caller's approved local environment/secret
mechanism. The CLI does not read `.env`, discover tokens in other repos, authorize
accounts, or use a connector/browser fallback. Do not put the token on a command
line or in a shared log. For an interactive shell an explicitly supplied token
can be read without shell history (Bash syntax):

```bash
read -rs -p 'Todoist token: ' TODOIST_TOKEN; echo
export TODOIST_TOKEN
"$TODOIST_PY" -c 'from megaton_lib.todoist_client import TodoistClient; print(TodoistClient.from_env().account())'
```

Compare that account ID with the user's intended account; do not adopt any returned
account blindly. Then use the confirmed ID for `--expected-user-id`:

```bash
"$TODOIST_PY" -m megaton_lib.todoist_tasks list --expected-user-id ACCOUNT_ID --project-id PROJECT_ID
"$TODOIST_PY" -m megaton_lib.todoist_tasks get --expected-user-id ACCOUNT_ID --task-id TASK_ID
```

List/get output contains task text; keep it in protected local files if necessary.
Select one task unambiguously. A query, report, upload, draft or passing test does
not itself establish completion of delivery, payment, publication or acceptance.

## Projects, completed tasks and private edits

Run `python -m megaton_lib.todoist_tasks` with one of these argument lists.

```text
projects --expected-user-id ACCOUNT_ID
completed --since 2030-01-01T00:00:00Z --until 2030-01-08T00:00:00Z --project-id PROJECT_ID
update --task-id TASK_ID --expected-fingerprint HASH --expected-user-id ACCOUNT_ID --priority 3
label --task-id TASK_ID --expected-fingerprint HASH --expected-user-id ACCOUNT_ID --add review --remove pending
```

`projects` returns the ID, name, sharing and inbox flags. `completed` uses
completion time, includes the start and excludes the end. Supply timestamps
with offsets up to 89 days apart. The project filter is optional.

Use a fresh fingerprint from `get` for each edit. Preview first. After approval,
repeat the reviewed command with `--apply --receipt PRIVATE_PATH.json`.
Use full option names for `update` and `label`. Receipt filenames must end
in `.json` so completion can detect unresolved edits. Each preview and apply
checks that the project is private. Shared or unknown status stops the edit.
Apply also requires a matching account (`--expected-user-id` takes precedence over
`TODOIST_EXPECTED_USER_ID`). These
checks cannot prevent concurrent edits or sharing after the GET.

- `update` accepts one or more of `--content`, `--description`, `--priority`
  (1–4) and `--due`. Readback checks the requested values and preservation
  of other reviewed fields. Phase 1 excludes clearing dates and changing
  recurring schedules. The client refuses `--due` on recurring tasks.
  Readback must match the complete nonempty, nonrecurring `due` returned
  by the POST. Check Todoist's natural language interpretation separately.
- Create personal labels in Todoist first. The `label` command does not create
  labels. Preview and apply check each `--add` name against all pages of
  personal labels. Each `--remove` name must already be on the task.
  Repeat either option to edit multiple labels. The client posts the complete
  resulting list and compares it without regard to order. The Receipt keeps
  the previous list in `before.labels`.

The completion helper checks prior edit Receipts in the same directory.
An unresolved edit blocks completion of the same task until verified.

For compatibility, create, complete, rename and restore-occurrence do not
fetch sharing state or require an expected account. Check both before use.
Without an expected account, previews and new attempts include the warning
`expected_user_id_not_set`.
We plan to require `expected_user_id` once all consumers are ready.

Completing a task assigned by someone else can notify that person. Both
preview and apply refuse completion when the task's nonempty `assigned_by_uid`
differs from the authenticated account ID. A missing, null or empty value
leaves the existing completion checks unchanged.

## Write audit

The default private log is `~/.local/state/megaton/todoist-audit.jsonl`.
All writes, including create, complete, rename and restore-occurrence, now
require a pre-write audit entry by default. An unwritable log stops the
operation with `TodoistAuditError` (a `TodoistError`) before any POST.
Set `MEGATON_TODOIST_AUDIT_LOG` to a private file to change the path.
If logging fails, check that the current user owns the log directory
(`~/.local/state/megaton` by default) and file, with permissions `0700`
and `0600` respectively.
An enabled log must record the attempt before the client claims the Receipt
and posts once. A failed log append therefore leaves no ambiguous Receipt.
After Receipt persistence and any readback, a second entry records the status
and verification result. A failed result append only warns. Preview and
Receipt replay produce no new write entries. Audit details contain only task,
project and request IDs, action, write status and verification. Keep the
separate Receipt private even when logging is disabled.

## Preview, Apply, Verify

Use the reviewed fingerprint from `get`. Run the following preview first, show the
intended task/action, then apply only with the user's authorization:

```bash
"$TODOIST_PY" -m megaton_lib.todoist_tasks complete --expected-user-id ACCOUNT_ID \
  --task-id TASK_ID --expected-fingerprint FINGERPRINT
"$TODOIST_PY" -m megaton_lib.todoist_tasks complete --expected-user-id ACCOUNT_ID \
  --task-id TASK_ID --expected-fingerprint FINGERPRINT \
  --apply --receipt .todoist-receipts/ACCOUNT_ID/complete-OPERATION.json
"$TODOIST_PY" -m megaton_lib.todoist_tasks verify --expected-user-id ACCOUNT_ID \
  --receipt .todoist-receipts/ACCOUNT_ID/complete-OPERATION.json
```

Follow-up creation likewise needs reviewed content, project, due date and labels:

```bash
"$TODOIST_PY" -m megaton_lib.todoist_tasks create --expected-user-id ACCOUNT_ID \
  --content 'Review the completed report' --project-id PROJECT_ID
# After authorization, repeat that exact command with:
# --apply --receipt .todoist-receipts/ACCOUNT_ID/create-OPERATION.json
```

Receipt files contain task content: keep them private, durable, account-scoped and
Git-ignored. Do not reuse an attempt path for unrelated work. Operation names are
caller-selected; include the target period/milestone to avoid cross-month reuse.

## Recovery and Limits

- `not_attempted`: preview only; no write or persistent Receipt yet.
- `acknowledged` and `verified=true`: server acknowledged and readback matched.
- Failed readback: run `verify` only; do not repeat the write.
- `unknown`: inspect the task and Receipt; do not delete it or switch to a new
  path to write again. Resolve the uncertain result manually.
- `rejected`: preserve the Receipt. Correct the input/auth or wait for rate limits,
  review again, then use a new path only for an explicitly authorized new attempt.

Missing active tasks and HTTP 404 are not completion evidence. Shared completion
uses the original ID, project, saved time window and completed-task history.
Recurring completion requires `--expected-occurrence` equal to the reviewed
`due.date`, plus `--expected-fingerprint`. It closes only that occurrence, keeping
the recurring task active. Verification requires an advanced due date, unchanged
recurrence rule and increased server `completed_count`; date editing alone does
not prove completion. Keep one Receipt per occurrence and only verify it on retry.
Parents with active subtasks are rejected. Finish those subtasks
manually; never turn off the guard or substitute a raw close request. Other edits,
deletion and general project administration are outside this adapter.

Successful readback records a local `verified_at` timestamp in the Receipt.
Later verification still checks the current state; the timestamp only preserves
evidence that the original transition was successfully verified. It does not
authorize another write or turn a later mismatch into success.

The API contract remains in [REFERENCE](REFERENCE.md#todoist-task-handoffs-megaton_libtodoist_client)
and [USAGE](USAGE.md#todoistで作業の完了・後続タスクを記録する).
