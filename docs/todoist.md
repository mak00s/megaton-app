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

Choose one credential source per process. The task CLI does not read `.env`,
discover tokens in other repos, start consent or fall back to a connector.

### OAuth file

Use one private file on **one machine**. Never copy, sync or restore an old
copy of a rotating token file. Two machines refreshing independently can
reuse a spent refresh token and revoke all grants for that user and app.
Keep this file and its adjacent lock outside Git and Receipt directories.
Choose a directory you own with mode `0700` and a new filename.
Set `TOKEN_PATH` to that path and use the approved scope and expected user ID.

```bash
unset TODOIST_TOKEN
python -m megaton_lib.todoist_auth init --token-file "$TOKEN_PATH" \
  --client-id CLIENT_ID --scope data:read_write --expected-user-id ACCOUNT_ID
python -m megaton_lib.todoist_auth status --token-file "$TOKEN_PATH"
export TODOIST_TOKEN_FILE="$TOKEN_PATH"
python -m megaton_lib.todoist_tasks list --expected-user-id ACCOUNT_ID
```

Only run `init` with approval. Include `--redirect-uri` when the app has
multiple registered redirect URIs. Open the printed URL yourself in a trusted
browser. At the hidden prompts paste the full redirect URL, or the code followed
by the returned state, then the client secret. Keep these out of shell history.
The CLI checks state before exchanging the code once and checks the account
with `GET /user` before saving. Existing files require explicit `--replace`.
The file must be a single regular file owned by you with mode `0600`.
The parent directory must have mode `0700`. If the permission check fails,
verify ownership and set the private directory to `0700` before continuing.
`init` creates a missing token directory with that mode.

If the code exchange succeeds but account verification fails, credentials
have been issued and the CLI does not save them. For an account mismatch,
you can disconnect the app in Todoist settings. The CLI never revokes access.
If saving fails, the new file may already be visible. Never reuse the code.
Run `todoist_auth status` to check the destination. With `--replace`, an old
file may still be present. If the new credentials were not saved, obtain
approval and repeat `init` with a fresh authorization code.

The client checks expiry before reads and prepares the access token for a
task write before recording the attempt or claiming the Receipt. A failed
refresh at this stage sends no task POST and leaves the Receipt path available.
After the claim the client uses the prepared token once without another refresh.
Code exchanges and refreshes use dedicated HTTP sessions with no retries.
Each refresh token is sent at most once. One command can perform two
refreshes with different tokens. After an expiry-based refresh (default
window of five minutes), a GET returning HTTP 401 with `error_code=477`
can trigger one more refresh using the newly issued refresh token and
one replay of that GET. A task POST is never replayed, even on
401. Legacy files without a refresh token use the saved access token directly.

### Refresh recovery

The client locks the sibling `.lock` file, rereads credentials and saves a
start marker before posting a refresh. A successful rotation replaces both
tokens and clears the marker. After an interrupted request, timeout, error
response, malformed success or failed rotation save, inspect `status` offline.

If the client reports **No refresh request was sent**, the connection failed
before the request could reach Todoist. The client cleared the marker and
kept the original refresh token. No reauthorization or automatic retry
is needed. If Todoist acknowledged the task write, do not repeat it.
Run `verify` later with the existing Receipt. For a read or a failure
before the task POST, run the original command again later.

This recovery applies only to a connection timeout or a confirmed failure
to establish a new connection, including DNS resolution failure and
connection refusal. Read timeouts, disconnects, TLS and proxy errors leave
the outcome uncertain. If clearing the marker fails, inspect `status`
and follow the reauthorization guidance below.

If a response omits the replacement refresh token, the client keeps the new
access token and expiry, removes the spent refresh token and retains the marker.
With a marker, a still-valid access token can be used until expiry or rejection.
Never manually clear the marker, resubmit a spent refresh token or remove a live lock file.
After a forced shutdown, never restore credentials from leftover `.todoist-*`
temporary files. Once all writers have stopped, remove the abandoned temporary
files from the private token directory and check `todoist_auth status`.

When reauthorization is required, confirm the app credentials, account and
scope, obtain approval and repeat the `todoist_auth init` command above with
`--replace`. Check `status` again. If a task write was in progress, inspect
its Receipt and use `verify` only. Reauthorization does not resolve an
unknown task write.

### Pending live verification

The authorization code exchange omits `grant_type=authorization_code` as in Todoist's documented example. The error list suggests the parameter may be accepted, but this has not been verified live.

### Personal API token

Leave `TODOIST_TOKEN_FILE` unset and supply `TODOIST_TOKEN` through the
caller's approved local secret mechanism. Do not put the token on a command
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
operation with `TodoistAuditError` (a `TodoistError`) before any task POST.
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
