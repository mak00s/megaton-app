# Service Guard

`megaton_lib.service_guard` checks declared operations and sequences writes.
It relies on cooperating code. Other code in the same process can call the API
directly, so the guard provides no isolation.

## Effect boundaries

- `create` makes an item owned by the current user without sharing it or
  notifying anyone else.
- `update` changes the contents of an existing item.
- `label` adds or removes a classification such as a tag, label or archive
  status without changing content or who can access the item.

None covers notifications (including events with attendees and notification
flags), creating or moving items into shared folders or projects, comments
visible to others, or assigning work to another person. These actions can
effectively send, publish or change permissions. Propose an allow-list change
in a PR before adding any such operation.

[Calendar](calendar.md) maps solo primary event insertion to `create` and
conditional patch to `update`. [Drive](drive.md) maps private uploads to
`create` and content replacement or rename to `update`. Neither adapter
declares `label`. Both require an enabled audit log for apply.

Todoist maps completion, rename, occurrence restoration and field edits to
`update`, and label changes to `label`. Shared projects are outside scope.
Only the new `update` and `label` commands enforce project privacy at runtime.

## Adding an adapter

1. Declare each supported action with `Operation(name, kind, effects)` and
   construct `ServiceGuard(service, operations)`. Reads have no effects.
   Writes require at least one effect. The guard trims whitespace and lowercases
   each tag, then accepts only `create`, `update` and `label`. Adding an effect
   requires a PR changing `ALLOWED_EFFECTS`. The module rejects overlap with
   `FORBIDDEN_EFFECTS` at import. Duplicate names and unknown kinds are invalid.
   Check requested names with `guard.operation(name)`.
2. Fetch the authenticated identity from the service. Pass the result of
   `guard.check_account(expected, actual)` as the checked account.
3. Give `guard.run_write` a preview function and a single write function.
   Pass only safe metadata in `details`. The guard makes a shallow copy before
   the write for both audit records. Keep nested values immutable.
   Preview calls only `preview()`.
   Apply records the attempt first. An enabled log that cannot be written
   raises `AuditError` before the write. Disable transport retries too.
   For Google API writes use `megaton_lib.google_write.execute_once`.
4. Always pass `readback`. The guard calls `readback(write_result)` after a
   successful write. Return a nonempty, truthy value confirming the saved state.
   An exception or any falsy value raises `ReadbackFailed` and records an error.
   Truthy values are returned unchanged. Only when
   the adapter verifies the write itself, as Gmail's `save_draft` does, pass
   `readback=service_guard.NO_READBACK` to return the write result directly.
   A write exception raises `WriteOutcomeUnknown`. Inspect the saved state
   before deciding whether to retry. Both errors suppress the original
   traceback. Log only `exception_type`. Treat `original` as private.
5. Test previews, rejected declarations, wrong accounts, unavailable logs,
   interrupted responses, readback failures and a single write using fakes.

By default the guard also records the result. Use `record_result=False` when
the adapter records its own outcome, as Gmail does for its combined save and
verification. Use `audit_log.write_audit` for reads and adapter-owned results.
Keep credentials and private content out of metadata. See the
[audit path settings](REFERENCE.md#service-audit-logs). Unset a path variable to
use its default. Blank paths and `MEGATON_AUDIT_DIR=off` block writes when
selected. Only a service-specific log variable accepts `off`.

## Required adapter tests

1. Record the API methods and key arguments for each operation on a fake
   service. Compare them with the declared effects. Reject unexpected calls
   and arguments that trigger notifications or sharing.
2. Verify that `check_account` runs before writing and that an account
   mismatch produces zero write API calls.

See `test_gmail_write_contract` in `tests/test_service_guard.py` for both checks,
and `test_account_mismatch_stops_all_writes` in `tests/test_gmail_drafts.py`
for the draft client check.
