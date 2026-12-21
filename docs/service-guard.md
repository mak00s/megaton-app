# Service Guard

`megaton_lib.service_guard` checks declared operations and sequences writes.
It relies on cooperating code. Other code in the same process can call the API
directly, so the guard provides no isolation.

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
   successful write. An exception, `None` or `False` raises `ReadbackFailed`
   and records an error. All other values are returned unchanged. Only when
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
use its default. An empty or whitespace-only path blocks writes.
