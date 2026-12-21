# Service Guard

`megaton_lib.service_guard` checks declared operations and sequences writes.
It relies on cooperating code. Other code in the same process can call the API
directly, so the guard provides no isolation.

## Adding an adapter

1. Declare each supported action with `Operation(name, kind, effects)` and
   construct `ServiceGuard(service, operations)`. Reads have no effects.
   Writes require at least one effect. The guard rejects duplicate names,
   unknown kinds and the effects `send`, `delete`, `publish` and `permission_change`.
   Check requested names with `guard.operation(name)`.
2. Fetch the authenticated identity from the service. Pass the result of
   `guard.check_account(expected, actual)` as the checked account.
3. Give `guard.run_write` a preview function and a single write function.
   Pass only safe metadata in `details`. Preview calls only `preview()`.
   Apply records the attempt first. An enabled log that cannot be written
   raises `AuditError` before the write. Disable transport retries too.
   For Google API writes use `megaton_lib.google_write.execute_once`.
4. Supply `readback(write_result)` to fetch and verify the saved state.
   Return the verified result or raise on mismatch. A write exception raises
   `WriteOutcomeUnknown`. A failed check raises `ReadbackFailed` after the write.
   Inspect the saved state before deciding whether to retry. Both errors expose
   `exception_type`. With no readback callback the write result is returned.
5. Test previews, rejected declarations, wrong accounts, unavailable logs,
   interrupted responses, readback failures and a single write using fakes.

By default the guard also records the result. Use `record_result=False` when
the adapter records its own outcome, as Gmail does for its combined save and
verification. Use `audit_log.write_audit` for reads and adapter-owned results.
Keep credentials and private content out of metadata. See the
[audit path settings](REFERENCE.md#service-audit-logs).
