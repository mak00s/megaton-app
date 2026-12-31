# Changelog

Only user-impacting changes are listed here (feature additions, bug fixes, and behavior/spec changes). Minor wording edits are omitted.

## Unreleased

- Calendar updates clear stale date, date-time and time zone fields when switching between all-day and timed events.

- Calendar and Drive scope guidance now includes the selected non-default credential store.

- Preserve ordered MIME body sections in quoted Gmail replies and forwards.
  Reject ambiguous body layouts before creating a draft.

- **Behavior change** — `collect_site_frames()` raises `SiteCollectionError`
  by default when every attempted site fails. Pass `on_all_failed="warn"`
  to restore the previous warning and empty list behavior. Use
  `collect_site_frames_with_outcome()` for per-site failure details and counts.
  A blank property cell that pandas reads as `NaN` now counts as a missing
  property and is skipped instead of being attempted and failing.

- **Behavior change** — `ExecutionTracker.read_sheet_df` and `ReportRun.read_sheet_df`
  now propagate read errors by default. Pass `strict=False` to restore the warning
  and empty DataFrame on failure.

- Record zero-row report `save_sheet` calls as `skipped_write` with note
  `empty_dataframe` and `rows: null`. The megaton call and return value stay the same.
  Behavior change: the empty table is no longer cached for validation, so a later
  `open_sheet_df` in the same run returns the rows still on the sheet instead of an empty table.

- **Behavior change** — Automatic AA follow-up checks now keep `partial` and
  `incomplete` tasks pending and move their deadline to the next AA reflection time. Pass
  `recheck_results=()` to `mark_verification_task_completed_by_file()` or
  `finalize_followup_verification()` to complete every result as before.
  Existing stores are not rewritten or migrated.

- Save pending AA verification tasks atomically and serialize concurrent additions
  and completions on POSIX.

- Check inline Japanese Gmail body sizes against CP932 for Shift_JIS and a
  two-byte extension size estimate for ISO-2022-JP and EUC-JP before warning.
  Keep strict size checks for attachments and guide users to
  index or filename selection when a MIME part ID is empty.
- Close the file descriptor and remove the incomplete Gmail export if opening
  the output stream fails.

- Todoist OAuth refresh now preserves the existing grant after a confirmed
  connection failure before transmission. Run again later without renewed
  consent when the error confirms no refresh request was sent.

- Todoist now supports a private rotating OAuth file via `TODOIST_TOKEN_FILE`.
  Use `todoist_auth init` for authorization and `status` for offline checks.
  Interrupted refreshes block token reuse. Existing personal tokens still work.
  The token directory requires mode `0700`. A failed pre-write refresh
  leaves the task Receipt path available. If authorization succeeds but
  verification or saving fails, `init` explains how to recover safely.

- Gmail message and thread exports preserve the original bytes when sizes
  match. Only inline bodies that decode as UTF-8 can pass a size mismatch.
  An unexplained difference produces a warning. Attachments still require
  an exact size match.
- Gmail thread exports keep successful files after a per-message failure,
  list the failed message IDs and exit with status 1. After an authentication
  failure, exports continue with bodies already available locally.

- Add [Calendar](calendar.md) and [Drive](drive.md) reads and guarded personal
  writes with previews, one-shot apply and readback verification.

- Todoist now checks the audit log before all writes, including create,
  complete, rename and restore-occurrence. An unwritable log blocks the POST.
  Check that the current user owns the log directory (default
  `~/.local/state/megaton`, mode `0700`) and log file (mode `0600`).
- Todoist complete now refuses tasks assigned by another user to avoid
  notifying the assigner. Label edits require existing personal labels
  for additions and labels already on the task for removals.
- Todoist update and label check project privacy at preview and apply,
  require full options and `.json` Receipts, and verify due edits against
  the POST response. Clearing dates and editing recurring dates are unsupported.

- Add Todoist project and completion listings, reviewed private task edits
  and label changes. Audit write attempts and verification results alongside
  the existing private Receipts.

- Share operation checks, private audit logging and one-shot Google API
  writes across service adapters. Gmail audit records now include `service`.
  Set `MEGATON_AUDIT_DIR` to choose a shared audit directory.

- Select Gmail attachments by stable MIME part ID or zero-based index.
  Add `Re: ` to new replies unless already present, and prefer `MEGATON_MACHINE`
  or the local macOS name for the audit log hostname.

- Preserve Gmail reply and forward text when HTML omits the head end tag.
  Fall back to plain text or stop if filtering removes all visible text.
  Use the selected multipart/related root so related files stay out of the body.

- Prevent automatic Gmail write replays after disconnects. Exclude named
  inline attachments from quoted, forwarded and exported bodies, filter
  HTML in message history and flag unexpected label changes on readback.

- Add `draft_url_unverified` to Gmail draft results and report
  `signature_check` as `not_configured`, `ok` or `missing` when composing drafts.

- Add optional quoted replies, HTML composition, signature warnings and
  forwarding to Gmail drafts. List existing labels and preview or apply
  changes to one message or thread with readback and per-message undo commands.

- Add Gmail CLI search, message, thread, attachment and draft listing commands,
  private body and attachment exports, optional account-aware Gmail links and
  a private JSONL audit log. Draft writes require a successful audit entry
  before applying unless logging is explicitly disabled.

- Add `megaton_lib.page_ledger` for shared page metadata, manual report ordering
  and language-specific views. Reports read displayed strings and never
  rewrite cells entered by people. Saves require the original snapshot,
  recheck the sheet and write only appended rows and empty cells using
  `RAW`. Use `create_page_ledger` to initialize a missing or empty sheet.
- Fix `tracker.append_sheet` to append the supplied DataFrame instead of
  implicitly using `mg.report.data`. An empty DataFrame or `None` now returns
  `False` without opening the spreadsheet or recording an append.

- Open a public issue for the repository owner when the keyed hygiene scan job
  on `main` does not succeed. The issue contains run metadata only.
- Run keyed CI only after pushes to `main`. Its result job succeeds only when
  the keyed scan succeeds. Tag ancestry checks run without a key.
  Pre-push fetches the published main checker before scanning.
- Support separate hygiene keys with expected set names, versioned denylists and a key-free set listing.
  Generate public MAC data from a reviewed export and apply or verify candidate blocks without executing them.

- Extend reviewed Docs replacements to existing table cells and list paragraphs.
  Add guarded deletion of body tables, standalone image paragraphs and blank
  paragraphs identified by surrounding anchors.

- Change the default for new Docs mutation Plans from strict to scoped concurrency.
  Recheck each approved range and its boundaries before using the latest required
  revision, and record outside-scope changes separately. Specify `--concurrency strict`
  or `concurrency="strict"` when whole-document checking is required. Existing
  strict Plans retain their original digest and apply and verify in strict mode.

- Fix scoped paragraph styling after preceding edits shift the target. Use the
  reviewed style and bullet choice with the target paragraph's live position,
  and send the same requests as a strict Plan built from that live document.

- Preserve character styles and URL links when a reviewed Docs `replace_text`
  match fits inside one text run in a mixed-style paragraph. Show the resulting
  runs in the Plan and verify style and link preservation on readback.

- Pass GSC performance scope/type/data_state/aggregation_type from the common params
  CLI through query_gsc to the core service; validate AI dimensions and filters
  before auth. Preserve default overall callers and do not invent position.

- Add artifact `ensure_shared_link` and read-only `verify_shared_link`, returning
  effective access, expiry, validity and reuse/create/extend/recreate action metadata.
  Company writes require explicit per-call approval; required remaining lifetime is
  caller-supplied. Extend first, then recreate only on definite policy rejection or
  insufficient verified expiry, preserving known company-link permissions.
- Guard shared-link writes with ETags and readback. Unknown outcomes, auth/permission/
  rate-limit/concurrency errors stop without recreation. Legacy URL-string helpers
  and upload-batch policy remain unchanged.

- Box artifact uploads compare names using NFC Unicode normalization plus casefold,
  preserving the existing Box spelling when adding a version. Readback verification
  accepts equivalent names; batch validation rejects canonically equivalent duplicate
  names before authentication or writes.

## 0.48.0 - 2026-11-23

- Require Megaton >=2.9.0 and support external-account/WIF files in the explicit
  GA4 credential builder with unchanged caller scopes and eager core refresh.
- GA4/GSC routing accepts a directly named WIF file from MEGATON_CREDS_PATH, or
  GOOGLE_APPLICATION_CREDENTIALS when MEGATON_CREDS_PATH is unset. Existing
  directory and store scans continue to collect only service-account keys.

- `gtm_review auth --port PORT --no-browser` prints the consent URL instead of
  opening a browser and waits on a fixed loopback port, so consent can be relayed
  from another machine with `ssh -L PORT:127.0.0.1:PORT`. Empty speculative
  connections and redirects with another state are ignored until the expected
  redirect arrives; a denied consent or the 15-minute timeout saves nothing.
  `authorize_gtm_user(..., port=, open_browser=, timeout_seconds=)` exposes the same.
- GTM review reads are paced (about 28 queries/min) and wait out HTTP 429 up to three
  times, so `containers` no longer fails on accounts with many containers under the
  default 30 queries/min quota. Other HTTP errors still stop immediately.

## 0.47.0 - 2026-11-16

- Package guarded Target audience diagnostics; API checks remain prefetch-only and
  stop on missing diagnostic evidence. Debug-token storage is supplied by the consumer
  (`main(token_store=..., token_reader=...)`); the Keychain adapter is not packaged.
  Only attribute value changes stop a probe; timestamp-only updates are reported as
  `profileTouched`. Reports are written atomically and malformed cases stop with
  validation codes.
- Support explicit memory-only Adobe OAuth with `token_cache_file=None` while
  preserving existing cache defaults.
- Add event-correlated collection receipts for validation. Failed, pending,
  missing or unrelated requests cannot establish target-event HTTP receipt.
  Redirect hops join the original request, so the final response decides.
  A redirect into a different stream is rejected rather than attributed to either.
- Add `CollectionReceipts.attach(page, classify_request)` to track collection
  requests and redirect hops through browser events, including hops that bypass
  route handlers or change endpoint. Explicit stream changes remain failures.
- Receipt records omit raw payloads, identity values and request URLs.

## 0.46.0 - 2026-11-10

- Requires Megaton 2.7.0 or newer (for `mg.gs.sheet.worksheet`).
- Add `megaton_lib.todoist_completion`: the guarded per-operation completion
  flow (`completion_receipt_path`, `close_task`, `verify_completion`,
  `list_active_tasks`, `list_completed_tasks`) that consumers previously copied.
  It unifies the two copies on the stricter guard: rename/restore Receipts are
  recognized, and an earlier completion allows a later occurrence only when its
  Receipt verifies by readback (a recorded `verified_at` alone is no longer
  required or sufficient).
- `megaton_lib.sheets` and `report_validation` use Megaton's public accessors
  (`mg.save.to.sheet`, `mg.sheets.duplicate`, `mg.gs.workbook`,
  `mg.gs.sheet.worksheet`) instead of private attributes. Behavior is unchanged.
- `ga4_helpers.fetch_named_clinic_report_data_or_empty` is deprecated as
  project-specific and will be removed in the next release.
- `docs/architecture.md` now defines two tiers: analytics workflow orchestration
  and shared guarded adapters, with an admission test for each.

## 2026-11-10 (v0.45.0)

- Todoist rename and recurring-occurrence restore no longer stop on active
  subtasks; the subtask guard applies only to completion, as before.
- Work-log monthly apply ignores recomputed values when checking for edits, so
  tabs with volatile formulas (`TODAY()`, `IMPORTRANGE`) can be appended. A
  definite Sheets rejection (HTTP 400/401/403/404/429) is recorded as
  `status: "rejected"` and the same receipt may be retried; ambiguous failures
  still stop as pending. Existing month rows are matched regardless of order.
- `gmail_client.authorize()` re-consent requests the saved token's recorded
  scopes plus the required ones, so a shared token is never narrowed.
- Gmail draft summaries include body `content_id`/`content_location`; saved
  summaries from 0.44.0 without those keys still verify.
- Box authentication-challenge diagnostics after a reused storage state keep
  only sanitized metadata (no HTML, screenshot, query string or email).

- `gmail_client.authorize()` now starts a fresh consent flow when the saved
  token's refresh is rejected (`RefreshError`, e.g. a revoked or expired grant)
  instead of stopping. The saved token is replaced only after the new flow
  succeeds and the account matches.

- Treat blank or empty-angle-bracket Content-ID headers as absent when replacing
  or clearing draft attachments, so old ordinary attachments are removed while
  inline resources with nonempty Content-IDs remain preserved.

- Allow request work-log appends to preformatted empty tail rows. Emptiness is
  based on entered values rather than formatting; populated rows (including zero,
  false and formulas), stale row plans and intervening snapshot changes still stop
  before receipt creation or writing.

- Extend `report_work_log` with caller-reviewed request-scoped row completion,
  native formula/format preservation and receipt-bound readback. Monthly appends
  keep their existing policy. Empty or malformed existing receipts now fail closed
  instead of being treated as permission for another write.

- Box uploads confirm a stale folder list from a separate read-only tab instead of
  timing out, without reloading the uploading tab. A timeout now says the upload may
  still complete. Failures after login record only a coarse page kind and the error
  type (no URL, HTML, screenshot or page text), and enterprise `*.account.box.com`
  login pages stop as unauthenticated.

- Add `report_work_log` for preview-first monthly work-log appends to a Google Sheet.
  Apply requires a private receipt, writes once without retry and verifies by readback.
  Every receipt reuse compares the row's values and format with the expected cells, so
  later edits or a receipt without them stop for inspection instead of passing as verified.

- Support existing HTML draft body updates through `GmailDraftContent.updated(body_html=...)`
  and `gmail_draft update --body-html-file`. Regenerate text/plain from the same HTML,
  preserving recipients, reply metadata, attachments and CID resources. Support HTML-only
  drafts by adding a plain alternative; reject ambiguous body trees and lost/unresolved CID
  references. Plain-only updates keep their existing contract.
- Add `gmail_draft get --body-format plain|html` for explicit private body exports.
  Include available body Content-ID/Content-Location in summary/readback checks; fingerprint
  guards, preview-first updates, no write retry and draft-only operation remain unchanged.
  HTML conversion uses beautifulsoup4>=4.12 in the Google/local extras.

## 2026-10-23 (v0.44.0)

- Docs, structured Docs mutations, Gmail drafts and GTM review CLIs accept
  `--account <alias|email>` to select an existing credential-store token and
  expected identity. Explicit token/email settings remain supported; no new
  grants, interactive login or fallback occurs on read/edit paths.
- `MEGATON_CREDS_PATH=store:<sa-name>` explicitly selects one stored service
  account, without changing existing repository credential precedence.

- Require megaton>=2.6.0 for stored-user OAuth support. Synchronous GA4/GSC
  queries accept `--google-account` and `--quota-project`, verify the selected
  identity and use existing grants without interactive login or credential
  fallback. Python helpers expose `user_account` / `quota_project`; explicit
  GA4 results and CLI JSON include provider report metadata when available.
- Explicit-credential GA4 filters support full regular expressions (`=~`).
  Parse the field/operator pair before the value so literal `!=`, `==` and `=~`
  inside values cannot change the filter operator or corrupt the field name.

- Add read-only `TodoistClient.list_completed_tasks(since=, until=, project_id=)`
  for completed-task history. Consumers can use it as positive evidence that a
  task was already completed elsewhere; the window is bounded and every item must
  carry a `completed_at` inside it.

## 2026-10-19 (v0.43.1)

- The repository-key tip shell-quotes the suggested `megaton auth import --sa`
  path, so keys under paths with spaces produce a runnable command.

## 2026-10-19 (v0.43.0)

- Incomplete GA4/GSC query errors now say what to do from the count evidence:
  the exact limit to set when the GA4 total is known, a larger limit when the
  fetch stopped exactly at the limit, and splitting when the total exceeds the
  100,000 row maximum. CLI `INCOMPLETE_QUERY_RESULT` hints carry the same text.
- Service-account discovery falls back to the megaton credential store
  (`~/.config/megaton/sa`, `$MEGATON_HOME/sa`; megaton>=2.6.0) when no
  `credentials/` directory exists. `MEGATON_CREDS_PATH` and existing
  `credentials/` directories keep precedence, so current setups are unchanged.
- Repository keys missing from the store produce one stderr tip with the
  `megaton auth import` command (not in CI; `MEGATON_HINTS=0` silences it).
  Router-selected keys no longer trigger megaton's "pass sa=" tip.
- Requires no newer core: the store fallback activates with megaton>=2.6.0 and tip
  suppression with megaton>=2.6.1; older cores keep the previous behavior.

## 2026-10-17 (v0.42.0)

- Reject incomplete/unverifiable GA4/GSC query results by default using raw core
  pagination evidence, retained through GSC reaggregation, app pipelines and JSON
  output. Intentional partial extracts require `allow_incomplete=True`; older
  cores without metadata fail closed. Requires core v2.5.0 or newer. Explicit-credential
  GA4 extraction uses the same policy. AA/BQ semantics are unchanged.
- Anonymize the public consumer rollout record; concrete inventories stay in
  ignored local output. Add nonignored untracked-file checks, exact staged-blob
  checks, and opt-in-installed fail-closed pre-commit/pre-push hygiene hooks.

- Add a consumer Todoist runbook and agent execution rules: explicit account/token,
  a dedicated task runtime, reviewed task selection and durable Receipt recovery.
  Business completion gates remain in consumers, not automatic success hooks.
  Document consumer-side follow-up guards for filter-independent attempts,
  Gmail source binding and shared dry-run preflight; the released v0.41.0
  task client/CLI itself is unchanged.

## 2026-10-16 (v0.41.0)

- Add narrow Todoist task handoffs through `todoist_client` and the
  `todoist_tasks` JSON CLI. Writes preview by default, require a private durable
  receipt and never automatically retry. Paginated lookup rejects ambiguous
  matches; account identity, task fingerprints, bounded/project-filtered paginated
  completion history (exact original ID and completion timestamp), reopened-task
  checks and recurring-task rejection guard completion. Completion proof comes
  from history; the single-task state check accepts both documented 404 and
  live-observed 200/checked=true without trusting either alone. A controlled live
  task retained its ID across create/complete/history, passed receipt and CLI
  verification, and reused its receipt without another POST. Explicit HTTP rejection is recorded separately from
  ambiguous writes, allowing reviewed correction with a new receipt. No generic task updates,
  deletion, project management or automatic report-success completion hooks.

- Expose `megaton_lib.megaton_client.QUERY_LIMIT_CONTRACT = "total_rows"`
  so consumers can verify GA4/GSC query-limit semantics against installed
  metadata. This does not change Adobe Analytics pagination semantics.

- Structured Docs report plans support the scoped boolean `pageBreakBefore`
  paragraph style, with validation and readback checks. This does not insert
  standalone page-break nodes or replace the document body.

## 2026-10-13 (v0.40.0)

- GA4/GSC single-query execution delegates to the public
  Megaton query contract. Credential routing, DataFrame output and app pipelines
  remain compatible. Requires Megaton >=2.3.0, released before this version.
- Clarify ownership of installed single-query CLI versus app workflow interfaces.
- Query limits now cap fetched rows through the core contract. GSC dimensions
  require names rather than aliases; path conversion reaggregates clicks,
  impressions, CTR and weighted position. Invalid GA4 requests propagate errors
  instead of returning cached data. Consumers relying on all-row pagination via
  the app limit argument should explicitly plan larger/batched queries.

## 2026-10-07 (v0.39.0)

- Added dedicated non-publishing GTM user OAuth through `GtmClient` and
  `python -m megaton_lib.gtm_review auth|containers|review`. Initial consent verifies
  the account before privately saving a separate token; normal reads never open
  consent or fall back to SA/ADC. Snapshots include all workspaces, changes/conflicts
  and the actually published version. Workspace resources follow container feature
  flags, including server-side clients/transformations, zones and Google tag config;
  unsupported types are identified separately and supported-resource failures stop
  the review without replacing previous output. Explicit `auth --access edit` grants container/version
  editing without publication; review commands still never mutate GTM.
  Existing SA audit/export remains unchanged.

- Gmail OAuth loading now preserves an existing token's recorded scopes when
  refreshing, avoiding `invalid_scope` for `gmail.modify` tokens used by the
  draft CLI. Required operation scopes are checked before refresh and against
  reported granted scopes; no token rewriting, reauthorization, or send API.

- Fixed GTM preview routing when `id` is the first query parameter in `gtm.js`
  or `ns.html` requests. Previously those requests could load the live container
  instead of the requested workspace preview. Regression tests cover parameter
  order and reject other container IDs; the Talks consumer was checked on four
  live-site pages using its unpublished workspace preview.
- `write_sheet_blocks()` now uses named `values` and `range_name` arguments for
  compatibility with current gspread. Added optional `value_input_option`:
  `USER_ENTERED` parses formulas and date-like values, while `RAW` keeps literal
  values. Omitting the option preserves the worksheet driver's default.

## 2026-09-16 (v0.38.0)

- Live Docs checks now cover paragraph moves (preserving text direction), UTF-16
  replacement, style reset/patch, bullets, 6x6 tables and stale-revision rejection.
  Readback accounts for 8-bit RGB normalization, named-style inheritance of
  explicitly requested values and non-linkable newline characters, without
  accepting unspecified run-style overrides.
- Structured Docs plans reject table-start insertions and move destinations before
  approval. New/replaced text, table cells and moved paragraphs reset inherited
  text styles and verify that no unspecified overrides remain; existing style
  edits remain field-scoped. CLI validation failures include safe diagnostic messages.
- Added opt-in structured report editing through `DocsClient.plan_mutations`,
  `apply_mutation_plan`, `verify_mutation_plan` and `python -m megaton_lib.docs_mutate`.
  Versioned private plans, independently approved digests and execution receipts
  guard paragraphs/bullets, literal text replacement, scoped styles, inline images
  and rectangular tables. Each write uses requiredRevisionId with no retries;
  partial/unknown outcomes never trigger automatic replay or rollback.
- Added explicit user-OAuth temporary Drive image staging, opt-in public access,
  copy cleanup and image object-ID/size readback. No existing file permissions
  change. The single-edit `DocsEditPlan` and `docs_edit` CLI remain compatible.
- Added an offline-tested three-image-comment/chart/6x6-table report example.
  Live text/table structure and rendering have also been checked on a test document.
  A local PNG was also staged in an explicitly approved Drive folder, inserted,
  checked by object ID/position/size and visually after temporary-file deletion.
  Existing drive.file folders require per-app Picker authorization; this is now
  documented. Multi-tab edits were exercised through the megaton-notebooks CLI
  while preserving the original tab. Its legacy publishing function is AST-identical
  except for its name and the snapshot helper is unchanged; production report reruns
  were not performed. The Google extra now includes Pillow for local PNG/JPEG plans.

## 2026-09-16 (v0.37.0)

- Gmail replies now default to reply-all in both Python and the CLI, preserving
  original To/CC while excluding self and duplicates. Use `reply_all=False` or
  `--sender-only` for the previous sender-only behavior; explicit `--reply-all`
  remains supported. Bcc is never inherited.

- Gmail draft retrieval now requires the message's DRAFT label and rejects
  SENT/TRASH or missing labels. Old draft IDs returning sent messages no longer
  pass verification or update preflight; CLI/readback errors retain IDs and
  observed labels without automatically recreating a draft. Offline fakes of
  `drafts.get` must now include `"labelIds": ["DRAFT"]` on the message, as
  real responses do.

## 2026-09-15 (v0.36.0)

- Added narrow Google Docs get/plan/apply/verify support with explicit user OAuth
  identity, nested-tab retrieval, unique literal paragraph edits, reviewed plan
  validation, required-revision writes and text readback. Writes require explicit
  apply and are never retried automatically. Formatting, tables, document
  creation, sharing and deletion are not supported for editing.
- Clarified CDP cleanup through `context.browser` without changing the async
  context helper's return type or closing shared contexts merely to disconnect.

## 2026-09-14 (v0.35.0)

- Added draft-only Gmail reply/reply-all, threaded MIME headers, self/duplicate
  recipient exclusion, attachment replacement, raw draft retrieval, guarded
  updates and readback verification. `python -m megaton_lib.gmail_draft` defaults
  to preview, requires explicit `--apply` for writes and returns JSON summaries.
  It has no send operation or automatic connector/browser fallback.
- Gmail authentication rejects service accounts and checks the OAuth mailbox.
  The existing `create_draft()` now checks that From matches that mailbox;
  sender-alias impersonation is not supported. `authorize(expected_email=...)`
  verifies identity instead of only displaying an account hint, and saves new
  tokens atomically with private permissions. Replies require readonly+compose
  scopes; existing compose-only tokens may need explicit reauthorization.
- Email address parsing now preserves quoted display names and RFC groups,
  including empty undisclosed-recipient groups. BCC-only drafts can be updated.
  The draft CLI requests readonly only for replies; other commands use compose.

## 2026-09-14 (v0.34.0)

- Added `python -m megaton_lib.browser_workflow guide|doctor` for analytics browser
  workflow selection and local preflight. Browser launch is opt-in, uses a fresh
  context, and never navigates to a real site. JSON results distinguish unchecked
  login/workflow state from dependency and browser-runtime checks, and report the
  loaded `megaton_lib` path alongside the (possibly stale) distribution version.
- Clarified agent exploration versus repeatable consumer CLI ownership; existing
  browser APIs and stealth defaults are unchanged.

## 2026-09-12 (v0.33.0)

- Added public Tags `create_rule()` and `create_data_element()` operations;
  callers retain apply gating, library attachment, and build decisions.
- Added `megaton_lib.report_run_summary`, extracted from notebook delivery
  summaries while preserving `report-run-summary/v1`. An explicit empty env no
  longer inherits the process GitHub run URL.
- Added `scripts/check_consumer_contracts.py` to run selected offline consumer
  tests against an installed wheel or release and verify the loaded library path.

## 2026-09-12 (v0.32.0)

- Box folder downloads now retry lazy folder-list rendering and can wait for a caller-provided set of expected filenames before downloading.
- Added `megaton_lib.csv_validation.validate_generated_import_csv()` for comparing
  generated analytics CSVs with their source DataFrames. Key selection is explicit;
  ordered headers, row counts, unique keys, and optional per-key values are checked
  without API calls or file mutations. Extracted from the WITH notebook workflow.
- Adobe Tags `list_library_resources()` summaries now include `origin_id` alongside
  the library revision `id`, allowing consumers to remove the correct revision
  through the existing public API.
- Added `megaton_lib.query_normalization.group_queries()`: auditable lexical
  grouping of GSC queries (NFKC/case normalization, Japanese whitespace variants,
  explicitly allowed term reorderings via `QueryPolicy`). Clicks/impressions are
  conserved per partition/period and CTR is recomputed; no fuzzy merging.

## 2026-08-13 (v0.31.2)

- `megaton 2.1.2` is now on PyPI, so the dependency is back to the normal
  `megaton>=2.1.2` range (reverts the temporary v0.31.1 Git-tag pin).

## 2026-08-13 (v0.31.1)

- Pin the unreleased `megaton 2.1.2` dependency to its Git tag so installing
  megaton-app from its release tag works before the matching PyPI release.

## 2026-08-13 (v0.31.0)

- Requires `megaton>=2.1.2` and exposes
  `megaton_lib.gspread_lowlevel.fetch_worksheets_values()`, which reads many
  worksheet tabs with one `values.batchGet` request after one metadata lookup.
  Optional missing tabs and caller-owned metadata caches are supported.

## 2026-08-10 (v0.30.0)

- Adobe Classifications import helpers now accept `overwrite=None` to omit
  `keyOptions` for legacy datasets that otherwise return HTTP 500
  `Invalid key type specified`; the existing default remains
  `overwrite=True`.
- Adobe Target: `AdobeTargetClient.post()` (authenticated POST with retry)
  and `create_recs_resource()` — create a Recommendations resource with an
  exact-name duplicate guard (`dry_run=True` by default; never updates an
  existing same-name resource). Review fixes: the duplicate guard scans the
  FULL listing (previously capped at 10,000 items, letting a same-name
  resource beyond the cap slip through), and `create_recs_resource` is
  exported from the package root like its sibling helpers.
- Requires `megaton>=2.1.1` (batchUpdate no longer retries structural
  mutations — addSheet/deleteSheet/appendDimension are submitted once).

## 2026-08-10 (v0.29.0)

- `megaton_lib.gspread_lowlevel` is now a re-export shim over
  `megaton.gsheet_lowlevel` (megaton 2.1.0): the full stateless Sheets stack
  (retry core with quota-403 handling and nested-retry suppression, Retrying
  proxies, cell/serial parsers, batchUpdate builders, one-shot I/O helpers)
  moved into the megaton package so both Sheets entry styles share one
  implementation. All existing import sites keep working; requires
  `megaton>=2.1.0`. New Sheets work lands in megaton first (AGENTS.md rule;
  see docs/sheets-consolidation.md).

## 2026-08-01 (v0.28.0)

- Added fail-closed Chrome CDP health recovery: verify renderer responsiveness
  with a disposable local tab, terminate only an exact port/profile owner, wait
  for the owned PID to exit, and retry launch once.

## 2026-07-27 (v0.27.0)

- Added `megaton_lib.llm_advisor`: LLM chat providers (Anthropic / OpenAI / OpenRouter / disabled) with built-in per-call recording (exact prompts, raw response, generation ID, resolved model, token usage, finish reason, errors). SDKs import lazily; new optional extra `llm = ["anthropic", "openai"]`.
- Added `megaton_lib.llm_audit`: portable audit trail for LLM advisor runs — atomic local artifacts (`advice/latest.json` + per-run files), gzip-chunked idempotent Google Sheets mirror with run retention, restore-from-sheet, and summary/detail renderers. Report and workbook are duck-typed (extracted from example_finance, generalized).

## 2026-07-10 (v0.26.0)

- Added fail-closed CDP profile ownership checks: local listeners require an exact `--user-data-dir` match, while remote or unverifiable endpoints require explicit opt-in.

## 2026-07-10 (v0.25.0)

- Made `gspread_lowlevel.overwrite_worksheet()` atomic and missing-value safe; date-like strings now remain text instead of being parsed into Sheets date cells. Added shared retrying spreadsheet/worksheet facades that deliberately do not retry non-idempotent append/insert/delete/add operations.
- Retry policy now recognizes rate-limit-specific HTTP 403 responses while ordinary permission 403s still fail immediately.
- Added public CDP tab-planning/host helpers, exact hostname cleanup, `async_connected_browser_page()`, and `open_async_browser_context()` for async task runners.
- Added a CI lint gate for the installable `megaton_lib` package.

## 2026-07-04 (v0.24.0)

- **Requires `megaton>=2.0.0`** (raised from `>=1.5.0`). megaton 2.0.0 is a breaking major (GA3/UA removed, `mg.recipes` → `mg.load.config`, `filter_d` unified across report/search, `mg.set.retry`, `mg.report.set_dates` → `mg.report.set.dates`, `mg.show.ga.properties` → `mg.show.ga.property`). megaton-app uses none of the removed/renamed APIs — verified by grep and by running the full test suite against megaton 2.0.0 (1043 passed). Behavior note: `mg.report.run(limit=/max_retries=/timeout=)` now actually reach GA4 (megaton fixed a bug where they were silently dropped), so report paths that pass `limit=` now honor it.

## 2026-07-03 (v0.23.0)

- Delegated the date stack to `megaton.dates` (requires `megaton>=1.5.0`): date-token resolution now lives in megaton and megaton-app re-exports it, so the two share one date vocabulary.
- De-domained the traffic / GSC helpers (removed hardcoded Example Brand/clinic specifics) so they are reusable across analysis repos.

## 2026-07-02 (v0.22.0)

- Added `megaton_lib.playwright_browser.save_failure_artifact_sync()` for sync Playwright consumers, matching the async failure artifact capture behavior with JST timestamps, dotted-label-safe filenames, screenshot/HTML/URL outputs, and never-raise failure handling.
- Added `megaton_lib.playwright_browser.activate_app()` for best-effort macOS app foregrounding.

## 2026-07-02 (v0.21.0)

- Added `megaton_lib.run_journal`, generic worksheet journal maintenance helpers for caller-owned schemas: header/migration driving, append-triggered row trimming, and date-based retention.
- Added `megaton_lib.scrape_errors.ScrapeError`, a shared scrape failure vocabulary for future consumer retry/notification policy.

## 2026-07-02 (v0.20.0)

- Hardened `connected_browser_page()` CDP attach for scraping consumers (promoted from example_finance's `CDPAttachSession`): when `match` is given but nothing matches and there is no `target_url` to open, it now RAISES instead of silently yielding the last tab (a stale/unrelated tab parsed as fresh is the exact failure CDP scrapers guard against); `bring_to_front()` failures are suppressed (best-effort foregrounding); a failed `connect_over_cdp` raises a `RuntimeError` with an actionable `--remote-debugging-port` hint; attach/open now logs the tab URL and stale-tab close count.
- Added `ensure_chrome_cdp(port, user_data_dir, start_url, timeout)`, promoted from poimak4: idempotent "reuse the running debug Chrome or launch one without automation flags and poll `/json/version` until ready". Complements `launch_chrome_with_debug_port()` (fire-and-forget) for sites that reject Playwright-launched Chrome.

## 2026-07-02 (v0.19.0)

- Added `megaton_lib.login_gate`, promoted from example_finance broker/bank login helpers: runtime notices, login/ready gates, generic login error detection, and shared login form JS helpers. Consumer repos can pass their own exception class to preserve existing error handling.
- Extended `megaton_lib.playwright_browser` with async retry/page-settle helpers promoted from poimak4, plus `save_failure_artifact()` for screenshot/HTML/URL failure captures.

## 2026-07-02 (v0.18.1)

- `megaton_lib.notify.post_webhook()` now honors its never-raises contract for unserializable payloads too: JSON serialization happens inside the guard, so a circular reference (`ValueError`) or non-str dict key (`TypeError`) fails the notification (returns False, logged) instead of the run that produced it.
- Added `megaton_lib.http_fetch.safe_fetch_text()` to complete the `fetch_*` / `safe_fetch_*` pairing.
- Added `beautifulsoup4` / `lxml` to the all-in `local` extra so `pip install -e ".[local]"` environments can use `fetch_html()` without also installing the `scrape` extra.

## 2026-07-02 (v0.18.0)

- Added scraping-pipeline utility modules, promoted from consumer repos (example_finance/poimak4) so the shared plumbing lives in one place:
  - `megaton_lib.tz_utils.JST`: shared fixed +09:00 offset constant (unnamed, byte-compatible with the inline `timezone(timedelta(hours=9))` consumers used to define).
  - `megaton_lib.jptext`: number parsing for Japanese financial text — `NUM_RE` / `MONEY_RE` / `YEAR_RATE_RE` / `AMT_RATE_RE` regexes, `parse_number()` / `parse_money()` / `strip_currency()`, and pandas `coerce_numeric()` that strips currency symbols (`¥￥$€£,%％`) before `to_numeric` so formatted Sheets cells survive a read-modify-write round trip.
  - `megaton_lib.http_fetch`: requests-based `fetch_text` / `fetch_html` / `fetch_json` (+ `safe_*` variants returning None) with one shared retry policy (3 attempts, exponential backoff), one User-Agent, and one timeout. BeautifulSoup is imported lazily; new `scrape` extra installs `beautifulsoup4` + `lxml`.
  - `megaton_lib.json_cache`: JSON-file cache with atomic writes and per-entry `fetched_at` TTL checks (`load_cache` / `save_cache` / `is_fresh` / `stamp`), JST-stamped, resilient to missing/corrupt files.
  - `megaton_lib.notify.post_webhook()`: stdlib-only, never-raising JSON POST for fire-and-forget webhook notifications (Make.com, Slack, …).

## 2026-07-01 (v0.17.2)

- Added `megaton_lib.google_workspace.build_service()` for callers that prepare or validate Google credentials themselves but still need service construction to go through the shared Google Workspace helper.

## 2026-07-01 (v0.17.1)

- Hardened Box shared-link creation when Box UI wording drifts: `invited` links can still return the already-enabled URL when the default access cannot be re-confirmed, while broader `company` / `open` links now fail loudly instead of returning a potentially mis-scoped invite-only URL.

## 2026-06-29 (v0.17.0)

- Promoted `megaton_lib.gspread_lowlevel.cell_value()` as the public helper for building Sheets API `userEnteredValue` dicts; the previous private `_cell_value()` remains as a compatibility alias.
- Added a robust CDP tab-cleanup helper to `connected_browser_page()` (`match`/`cleanup_host`/`keep_open_on_success`): priority-ordered tab match, same-host stale-tab pruning before and after the block, and interrupt-safe best-effort close. `target_url`-only callers keep the historical startswith behavior.

## 2026-06-28 (v0.16.0)

- Added a `tags ensure-rule-component` workspace CLI command to idempotently create or patch a single Adobe Tags rule component (dry-run unless `--apply`; resolves the extension by name when `--extension-id` is omitted; `--settings` accepts inline JSON or `@path`). Refuses to update a matched component that belongs to a different extension instead of silently leaving the relationship stale.
- Added `find_extension_by_name`, `create_rule_component`, and `ensure_rule_component` to `megaton_lib.audit.providers.tag_config`.
- Unified the Adobe Tags workspace CLI error handling so Reactor API failures (auth, unknown rule/extension) print a clean `ERROR:` line and exit 1 across all commands instead of a traceback.
- Added `megaton_lib.audit.providers.analytics.cloud_locations`: a REST client, idempotent `ensure_gcp_account` / `ensure_gcp_dw_location` helpers (refuse to mutate on project_id / bucket / prefix mismatch), a `build_gcs_iam_command` helper, and a CLI. The ensure command is **dry-run by default** and only prints (never runs) the GCS IAM command; pass `--apply` to create Adobe resources.
- Added low-level DataFrame-to-Sheets request builders to `megaton_lib.gspread_lowlevel` (`cell_data`, `dataframe_update_cells_rows`, `contiguous_runs`, `atomic_replace_dataframe_requests`) for atomic clear→resize→write→format sheet replacement.

## 2026-06-04 (v0.15.0)

- Hardened Box shared-link creation for invite-only dialogs: `invited` access now accepts Box UI states that show `Add names or email addresses` with `Shared link` but no access dropdown, and falls back to the Box item/folder URL when no copyable shared-link control is exposed.
- Unified the Playwright launch path: `megaton_lib.validation` page sessions (`run_page`, `run_page_session`, `capture_storage_state`, `run_page_with_bootstrapped_state`) now build on `megaton_lib.playwright_browser.browser_page` instead of a parallel implementation. Behavior is preserved; `browser_page()` / `async_browser_page()` gained `stealth=` (default `False`), `slow_mo=`, and `locale=None` (omit locale) options.
- `run_page_with_bootstrapped_state()` now accepts `cookies`, threaded to the bootstrap phase so the established session is captured into the reused storage state (matches the documented session options).
- Added `megaton_lib.playwright_browser.load_storage_state(path)`, a validating read-side counterpart to `save_page_storage_state()`.
- Added `megaton_lib.gspread_lowlevel.fetch_worksheet_values(spreadsheet, sheet_name, *, missing_ok=False)`; `sheets.read_sheet_table()` now reads through it instead of calling `get_all_values()` directly.
- Added `megaton_lib.tz_utils.resolve_timezone()`, a shared timezone resolver used by `date_template` and `date_utils`.

## 2026-05-28 (v0.14.0)

- Warn when Adobe Analytics report rows omit expected columns instead of failing with opaque downstream errors.
- Hardened `ClassificationsClient.import_classification_chunked()` by sanitizing chunk filenames and retrying transient chunk upload failures.
- Adobe Classifications import jobs now set `keyOptions.overwrite=true` so chunked retries can safely re-commit already-imported keys instead of depending on Adobe's dataset defaults.
- Improved CAPY validation helpers with answer-token detection, viewport centering, drag-source validation diagnostics, and storefront login handling for solved CAPY challenges.
- Added richer Adobe Edge beacon matching helpers to storefront validation, including analytics path requirements and rejected-candidate diagnostics.
- Added `megaton_lib.playwright_browser`, a lazy-loaded optional Playwright helper module for browser scraping, async/sync managed page sessions, persistent-profile runs, macOS Chrome debug-port launch, and CDP attach workflows.
- Added `storage_state_path` and `save_storage_state` support to `megaton_lib.playwright_browser.browser_page()` / `scrape_with_playwright()` so consuming repos can reuse login state without hand-rolling browser context setup.
- Added `save_page_storage_state(page, storage_state_path)` for workflows that must save login state only after a caller-defined success point.
- Added `wait_for_url_not_contains()` / `async_wait_for_url_not_contains()` for headed login handoff flows.
- Added `CanvasClipScreenshotter` to `megaton_lib.playwright_browser` for report workflows that need fixed-coordinate screenshots relative to a browser-rendered canvas, such as Google Sheets report captures.
- Added `megaton_lib.box_ui`, a shared Box web-UI helper for Playwright download/upload, subfolder creation, and shared-link creation.
- Made checkout-local CLIs more self-describing by adding shared help formatting, runnable examples, clearer argument metavars, and operational notes to query, audit, notebook, validation, Gmail draft, classification verification, and Data Warehouse helper commands.

## 2026-05-16 (v0.13.0)

- Added optional CAPY puzzle helpers for Playwright validation and a `captcha_solver` hook for `perform_storefront_login()`. CAPY image decoding now uses Pillow, and storefront login re-checks that a CAPTCHA challenge is gone before submitting.
- Refactored `AdobeTargetClient` so `base_url` no longer includes the `/recs` suffix: Recommendations helpers now pass `/recs/...` endpoints explicitly, and Admin API endpoints such as `/activities` are reachable through the same client. Added `list_activities()` for paginated Target Admin API activity listing. **Breaking:** `export_activities()` and `fetch_activity()` no longer take a `tenant_id` argument (the client config already carries the tenant), and code calling `AdobeTargetClient.get()` / `patch()` / `put()` directly must now prefix Recommendations endpoints with `/recs/`.

## 2026-05-15 (v0.12.0)

- Fixed `ClassificationsClient.verify_column_via_report()` resolving the classification dimension by 1-based column index (`variables/evar30.19`); Adobe Reporting API exposes each classification under an arbitrary slug (e.g. `variables/evar30.stepd-202404202603`), so the index could return data for an unrelated classification. `_resolve_classification_dim()` now queries `/dimensions?rsid=...` and matches by human-readable column name, falling back to the legacy index only when the endpoint is unreachable, and logs a `WARNING` whenever it falls back so silent regressions are visible.
- Added `ClassificationsClient.import_classification_chunked()` for uploading large classification TSVs (Adobe's importer rejects single uploads above ~10 MB / a few hundred thousand rows). `upload_file()` no longer auto-gzips the payload because gzip-compressed bodies were silently failing validation; use the chunked helper for production-sized files.
- Added `date_filter_start` and `keys` parameters to `ClassificationsClient.create_export_job()`, `export_classification()`, and `export_column_as_dict()`. `verify_column()` now restricts the export to the expected keys and defaults to a wide window so legacy imports are not silently hidden by Adobe's six-month default filter.
- Added optional `notification_emails` / `notification_states` parameters to `create_import_job()`, `import_classification()`, and `import_classification_chunked()` for forwarding Adobe Analytics email notifications on import job state changes.
- Fixed `TagsLaunchOverride` so dynamically injected `satelliteLib-*.js` requests are replaced, launch-asset fetch failures are reported as a JS 502 without leaking Playwright route exceptions, and callbacks can inspect runtime override counters with `get_tags_launch_override_report(page)`.
- Added classification of non-public dev / staging hostnames as `direct` traffic in `megaton_lib.traffic` so internal QA traffic is not mis-attributed to referral.

## 2026-05-02 (v0.11.0)

- Added `megaton_lib.gmail_client`, a shared Gmail API wrapper for readonly message lookup, attachment extraction, OAuth token refresh, and draft creation.
- Added `megaton_lib.report_gmail_draft`, a reusable post-report Gmail draft helper and module CLI (`python -m megaton_lib.report_gmail_draft`) that reads report execution summaries, validates success, fills report templates, and creates Gmail drafts from `GMAIL_DRAFT_*` / `{PREFIX}_GMAIL_DRAFT_*` environment settings.
- Gmail OAuth token files written by the interactive helper are now saved with owner-only permissions, and draft creation uses the minimum `gmail.compose` scope.

## 2026-05-01 (v0.10.0)

- Added `analysis_tags_workspace_main()` for analysis repos that need the standard Adobe Tags workspace CLI plus repo-local credentials and per-account token caches.
- Added `build_repo_tags_config_factory()`, `account_token_cache_file()`, and `resolve_first_existing_path()` to reduce duplicated `tags/__main__.py` and credential factory code across ACCOUNT_A / ACCOUNT_C / ACCOUNT_B analysis repos.
- Added package extras for UI, notebook, Google, validation, audit, dev, and full checkout-local installs; documented that `scripts/` and `app/` remain checkout-local entrypoints while `pip install -e .` installs `megaton_lib`.
- Made `megaton_lib.query_runner` the shared source execution path behind `scripts/query.py`, and documented the BigQuery / Sheets helper boundaries to avoid parallel APIs drifting.
- Updated `save_sheet_table()` to use megaton's public `mg.sheet.*` formatting helpers for optional row/column sizing, gridline visibility, and tab color.
- Moved direct-gspread and Sheets batchUpdate helpers into `megaton_lib.gspread_lowlevel`, with short canonical helper names and compatibility re-exports from `megaton_lib.sheets`.
- Replaced query-runner monkey-patching with explicit query executor injection, added GSC `page_to_path` params support, and fixed BigQuery `ensure_table()` `created` metadata.
- Updated shared Playwright page helpers to use stealth defaults for Adobe Analytics validation traffic, with `stealth=False` and `user_agent=...` opt-outs on the common wrappers.

## 2026-04-25 (v0.9.0)

- Added library-scope Adobe Tags workspace helpers for analysis repo wrappers:
  - destructive `checkout`, non-destructive `pull`, drift `status`, fast local `status --since-pull`, explicit `add`, guarded `push`, build-only, and `full-export`
  - bounded remote snapshot parallelism via `TAGS_SNAPSHOT_WORKERS` or wrapper `--workers`
  - structured result JSON with schema, severity, exit code, grouped warnings, summary-only output, and stderr progress
- Added shared account env bootstrap and a reusable `tags_workspace_main()` runner for thin `python -m tags` wrappers.
- Added `.tag-conflicts.json` helpers and CLI support for conflict list/show/resolve, including baseline/local/remote diffs backed by saved `baseline_text`.
- Normalized `tags conflict --list --format json` to the workspace result schema, and made explicit `--account` bootstrap override stale account env values.
- Separated outside-scope local files from remote-removed files in workspace warnings; dry-run `push` now returns outside-scope findings as structured output, while apply mode still aborts before mutation.
- Documented agent gotchas, workspace mode values, schema-version compatibility expectations, and ACCOUNT_A snapshot-worker benchmark results.
- Exported the new workspace helpers from `megaton_lib.audit.providers.tag_config`.

## 2026-04-23

- Hardened Adobe Tags export/apply safety and operator clarity:
  - export now refreshes `.apply-baseline.json` for stale-base detection
  - apply now blocks stale-base conflicts by default while auto-skipping remote-only drift
  - auto-build Step 5 re-export now defaults to `rules,data-elements` to reduce metadata noise
  - CLI help/output now explains default workflow, re-export scope, and stale-base behavior without requiring README lookup
  - CLI now exits `3` when post-build marker verification fails and `4` on stale-base conflicts

## 2026-04-23 (v0.8.2)

- Fixed Adobe Target `fetch_activity` for XT / options-backed activities:
  - now uses Admin API v3 and falls back from `ab` to `xt` on 404, resolving the v1 `409 Cannot access activity with options in this version of API` failure
  - non-404 errors bubble up immediately without trying the alternate activity type
- Added `AdobeTargetClient.with_accept_header()` to spawn a sibling client that reuses auth / session / retry settings with a different `Accept` header

## 2026-04-11 (v0.8.1)

- Fixed CI compatibility for `tests/test_ga4_helpers.py`:
  - `TestToDatetimeCol.test_converts_date_column` no longer assumes the source column keeps pandas `object` dtype
  - accepts pandas string-backed dtypes while still verifying that `to_datetime_col()` returns a converted copy
  - restores GitHub Actions compatibility on Python 3.12 / newer pandas combinations

## 2026-04-10 (v0.8.0)

Summary since `v0.7.0`:

- Expanded shared validation/session APIs in `megaton_lib.validation`:
  - `AppMeasurementCapture` and `execute_appmeasurement_scenario()` for multi-step AA beacon scenarios
  - `run_page_session()` and `run_storefront_validation_session()` for longer Playwright flows with cookie/session reuse
  - Adobe credential/file helpers plus `run_aa_api_followup_verifier()` and `finalize_followup_verification()` for follow-up verification flows
  - auth-profile and pending-task helpers, with shared CLI entrypoint `python scripts/check_pending_verifications.py`
- Added Adobe Analytics operational helpers:
  - `ClassificationsClient` plus `verify_classification.py` CLI for export/import/verification workflows
  - `AdobeDataWarehouseClient` plus `dw.cli` helpers for scheduled-request search, describe, dry-run, and create flows
- Expanded tag-management support:
  - GTM / Adobe Tags shared export CLI helpers
  - Adobe Tags sidecar sync for both custom code and data-element settings
  - GTM audit export now reports `has_changes` from full-container diffs
- Expanded Adobe Target Recommendations support:
  - export prune mode for full unfiltered snapshots
  - improved criteria/design apply behavior and sidecar compatibility
- Added user-facing quality-of-life helpers:
  - `read_sheet_table(..., header_row=...)` and stricter sheet-loading options
  - report tracker dry-run write skipping
  - `megaton_lib.docs_sites` helpers for generated Markdown table maintenance
- Added broad regression coverage across validation, AA classifications, DW scheduling, GTM/Adobe Tags sync, sheets, and tracker flows

Detailed changes by date:

### 2026-04-10

- Expanded shared validation APIs in `megaton_lib.validation`:
  - `AppMeasurementCapture` plus `execute_appmeasurement_scenario()` for reusable multi-step AA beacon scenarios
  - `run_page_session()` as the higher-level browser/context/page session primitive for long Playwright flows
  - `run_storefront_validation_session()` plus storefront session cookie load/save helpers for storefront validation scripts
  - `aa_api.py` with `resolve_adobe_credentials_path()`, `build_adobe_analytics_client()`, and `run_aa_api_followup_verifier()`
  - `finalize_followup_verification()` for shared follow-up metadata/save/task-complete flows
- Expanded shared AA runner behavior:
  - AppMeasurement `b/ss` parsing now supports POST body payloads in addition to query strings
  - `run_aa_validation()` now supports named hooks such as `bootstrapPage`, `captureRuntime`, `storageState`, `viewport`, and `ignoreHttpsErrors`
  - AA beacon summaries now include `pageUrl`, `prop1`, `eVar1`, and `linkName`
- Expanded Adobe Tags export/apply support in `megaton_lib.audit.providers.tag_config`:
  - export now writes data-element settings sidecars
  - apply now supports both custom-code sidecars and data-element settings sidecars via `apply_exported_changes_tree()`
  - added generic component/data-element settings helpers for direct PATCH-based updates
- Added shared pending follow-up task management:
  - `scripts/check_pending_verifications.py` as the reusable CLI entrypoint for overdue/all/complete task flows
  - auth-profile helpers for named validation credentials in one local JSON store
- Expanded Adobe Target Recommendations export:
  - `export_recs(..., prune=True)` can delete stale files after a full unfiltered export
- Added regression tests for the new validation/session/follow-up APIs and Adobe Tags settings sync flows

### 2026-04-05

- Added Adobe Analytics Data Warehouse scheduling support in `megaton_lib.audit.providers.analytics.dw`:
  - `AdobeDataWarehouseClient` for scheduled request list/get/create/update and generated report metadata
  - `build_adobe_auth()` / `build_dw_client()` runtime helpers for Adobe credential resolution
  - template discovery helpers `find_template_requests()`, `resolve_template_request()`, and `summarize_template_detail()`
  - template clone helpers `build_cloned_request_body()`, `create_request_from_template()`, and `bulk_create_requests_from_template()`
  - CLI module `python -m megaton_lib.audit.providers.analytics.dw.cli` with `--find-template`, `--describe-template`, `--list`, `--status`, and manifest-based `--dry-run` / `--create`
- Exported `AdobeDataWarehouseClient` from `megaton_lib.audit.providers.analytics`
- Added regression tests for DW template filtering and clone payload generation

### 2026-04-04

- Added Adobe Analytics classifications support in `megaton_lib.audit.providers.analytics`:
  - `ClassificationsClient` for dataset discovery, export, import, column inspection, and post-upload verification
  - `verify_classification.py` CLI (`python -m megaton_lib.audit.providers.analytics.verify_classification`) for reflection checks using `--keys` or `--diff-tsv`
  - Level 2 report verification via `--report` flag (AA Reporting API breakdown check)
  - `--creds-file` option using shared `load_adobe_oauth_credentials` (supports `org_id` / `ims_org_id` / `imsOrgId`)
  - exported `ClassificationsClient` and `print_verify_results` from `megaton_lib.audit.providers.analytics`
- Fixed classifications verification edge cases:
  - CLI no longer crashes when `--token-cache` is omitted
  - dataset lookup now requires exact dimension matching, avoiding prefix collisions such as `evar2` vs `evar29`
  - no-traffic keys in Level 2 are SKIP (not NG) and do not affect exit code
- Expanded shared notebook/report helpers:
  - `read_sheet_table(..., header_row=...)` for non-zero header rows in Sheets inputs
  - report tracker dry-run write skipping for notebook jobs that should skip Sheets writes
- Added regression tests for classifications dimension matching and CLI default token-cache behavior

### 2026-03-28 (v0.7.0)

- Added shared validation helpers in `megaton_lib.validation`:
  - `adobe_analytics.py` for reusable Playwright-based AA beacon validation flows
  - `metadata.py` for stable result metadata and JSON save helpers
  - `storefront_runtime.py` for shared storefront auth, embed override, beacon capture, and ECID capture
  - expanded `playwright_pages.py` with config-driven Tags override builders and exact-match production launch replacement
- Added shared validation guidance and tooling:
  - `docs/VALIDATION.md` for shared-first validation policy, result schema, and override rules
  - `docs/templates/validation_thin_entrypoint.py` as the recommended starting point for analysis-repo validators
  - `scripts/check_validation_usage.py` to detect direct Playwright / raw route usage and missing validation metadata patterns
- Expanded credential auto-discovery and Adobe routing:
  - `megaton_lib.credentials` now distinguishes Google service-account JSON and Adobe OAuth JSON during `credentials/` scanning
  - Adobe Analytics can auto-discover multiple Adobe OAuth files from `ADOBE_CREDS_PATH` or local `credentials/` and resolve the right credential by `company_id`
  - Streamlit, CLI, and shared Adobe clients can use credential files as fallback to `ADOBE_CLIENT_ID` / `ADOBE_CLIENT_SECRET` / `ADOBE_ORG_ID`
- Added shared Adobe Tags workflow helpers in `megaton_lib.audit.providers.tag_config`:
  - `bootstrap.py` for OAuth/env/bootstrap config assembly
  - `build_workflow.py` for apply → refresh → build → verify → re-export flows
- Expanded site-mapping markdown parsing:
  - `parse_mapping_markdown()` now supports section scoping via `allowed_sections`
- Added tests for validation metadata handling
- Made Playwright imports optional in shared validation modules so CI/test environments without Playwright can still import `megaton_lib.validation`
- Updated GitHub Actions workflow dependencies to Node 24-compatible action versions
- Updated README / USAGE / AGENTS to document the validation shared-first policy and new guidance
- Added `AAQueryContext` class and `AdobeAnalyticsClient.query_context()` factory method
  - Eliminates repetitive passing of rsid/date_from/date_to/segment across chained report and breakdown calls
  - Supports `ctx.report()` and `ctx.breakdown()` with stored defaults
  - Subclassable for domain-specific composite queries (e.g. page → prop12 → child breakdown chains)

### 2026-03-08 (v0.6.1)

- Expanded Adobe Analytics query/list support:
  - Added `scripts/query.py --list-aa-segments` with optional name filter and definition expansion
  - AA query params now accept inline `segment_definition` and `breakdown` objects
- Expanded Playwright validation helpers:
  - Added `run_page()` and `TagsLaunchOverride` for reusable page checks with optional Adobe Tags launch override
  - Added `run_with_launch_override()` compatibility wrapper for legacy `satelliteLib-*.js` replacement flows
- Added shared validation and sync helpers:
  - `megaton_lib.validation` now exposes JSON path-contract checks and reusable Playwright page/delivery capture utilities
  - `megaton_lib.audit.providers.tag_config.sync` adds exported custom-code tree apply helpers for Adobe Tags
  - `megaton_lib.audit.providers.target.activities` adds Adobe Target activity export helpers
- Expanded Adobe Tags (Reactor) library operations in `megaton_lib.audit.providers.tag_config.adobe_tags`:
  - Added `list_rule_revisions()`, `list_library_resources()`, `revise_library_rules()`, `find_dirty_origin_rules()`, `build_library()`, and `deploy_library()`
  - Added 409-conflict recovery in `revise_library_rules()` by removing existing revision copies and retrying revise
  - Added warning log when a library rule has no `origin` relationship and is skipped in dirty-origin detection
- Updated Adobe Target Recommendations apply behavior:
  - Added `AdobeTargetClient.put()` and switched `apply_recs()` to use `PUT` for `designs` updates (PATCH path kept for other resources)
  - `apply_recs()` now strips server-managed metadata keys from outbound PATCH/PUT payloads before sending
  - `detect_getoffer_scope()` now auto-detects design/template names from delivery `responseTokens` / `option.content` and scopes design export when available
- Fixed Adobe Tags export stability:
  - `export_property()` no longer crashes on export startup
  - Exported Adobe Tags resource files now use `id_slug` basenames to avoid silent overwrite when names collide
- Unified `site` alias resolution across CLI, batch execution, and Streamlit `input/params.json` loading
- Expanded tests for Adobe Tags provider and Target Recs apply path, including metadata-strip and designs PUT behavior

### 2026-03-06 (v0.6.0)

- Added shared Adobe IMS OAuth layer (`megaton_lib/audit/providers/adobe_auth.py`):
  - `AdobeOAuthClient` handles `client_credentials` token flow with disk cache and auto-refresh
  - Shared by Adobe Analytics, Adobe Tags (Reactor), and Adobe Target clients
  - AA client (`aa.py`) refactored to delegate auth to `AdobeOAuthClient`
- Added Adobe Target Recommendations provider set (`megaton_lib/audit/providers/target/`):
  - `client.py` — `AdobeTargetClient` with GET/PATCH, pagination, retry, 401 re-auth
  - `recs.py` — `export_recs()` and `apply_recs()` with per-resource filters, design sidecar merge, metadata stripping
  - `feeds.py` — `export_feeds()` with sensitive field auto-redaction
  - `getoffer_scope.py` — getOffer scope detection from delivery captures + scoped export logic
- Refined Target export/scope behavior:
  - `getoffer_scope.detect_getoffer_scope()` now parses `option.content` JSON (`recs.activity`) as fallback for criteria/algorithm/activity ID extraction
  - `export_getoffer_scope()` now skips unscoped export when no scope filters are detected (returns empty `export_summary`)
  - `feeds.export_feeds()` redaction now includes `username` keys
- Refined Target criteria export/apply endpoint behavior:
  - `export_recs()` now resolves criteria sub-type detail endpoints (e.g. `/criteria/popularity/{id}`) to export full criteria configuration
  - `apply_recs()` now uses PUT for resolved criteria sub-type endpoints and falls back to PATCH on generic `/criteria/{id}` when sub-type is unknown
- Fixed Target getOffer scoped export behavior:
  - `export_getoffer_scope(..., include_designs=True, designs_name_regex=...)` now always applies explicit `designs_name_regex` as override when provided
- Expanded Target design apply compatibility:
  - `apply_recs()` now resolves design sidecar templates from both flat layout and `designs/code/` layout (`<id>.<ext>`, `<stem>.<ext>`, `code/<stem>.<ext>`, `code/<id>.<ext>`)
- Extended Adobe Tags (Reactor) auth to support OAuth alongside legacy bearer token:
  - `AdobeTagsConfig.oauth` field added
  - Config loader supports both `oauth: { ... }` and `oauth: true` shorthand
- Improved Streamlit table UX:
  - Extracted table/date formatting logic into `app/ui/table_format.py`
  - Added configurable table display options (date format, thousands separators, decimals, per-column type hints)
  - Added `column_types` support in params schema/validator/query builder
  - Added config templates and ignore rules for local column-type hints
- Added and expanded tests for Adobe OAuth, Target providers, table formatting, and datetime axis detection

### 2026-03-06 (v0.5.0)

- Expanded Adobe Analytics support in Streamlit:
  - Company ID and RSID are now auto-discovered and selectable from dropdowns
  - Dimension and metric options are fetched from AA metadata APIs (with manual input fallback)
  - Removed Org ID input from the UI (uses runtime config/env as internal auth context)
- Hardened AA API handling in the shared client:
  - Added support for array-style JSON payloads from `/dimensions` and `/metrics`
  - Improved paging stop conditions (`lastPage` default handling + `totalPages/number` fallback)
  - Discovery requests no longer require proxy company header
  - Refactored duplicated dimension/metric catalog fetch logic into a shared implementation
- Reduced Streamlit validation side effects by removing per-rerun `importlib.reload()` of the params validator
- Updated site alias configuration for public-repo safety:
  - Added `configs/sites.example.json` template
  - Switched CLI alias loading to layered config resolution:
    `sites.example.json` < `sites.json` < `sites.local.json`
  - Stopped tracking `configs/sites.json` in Git; treat `sites.json` / `sites.local.json` as local files
- Updated docs (`README.md`, `docs/USAGE.md`, `docs/REFERENCE.md`, `AGENTS.md`) to reflect AA UI behavior and local alias config policy

### 2026-03-05 (v0.4.2)

- Expanded default credentials discovery in `megaton_lib.credentials`:
  - If `credentials/` is not found from CWD/parent traversal, fallback to package-parent `megaton-app/credentials/`
- Improved Streamlit query execution feedback:
  - Run button now shows running state and prevents duplicate clicks while processing
- Improved Streamlit chart UX:
  - Datetime-like columns are auto-selected as default X-axis candidates
  - Added optional series split (pivoted multi-series charts by second dimension)
  - Added top-series cap for readability when category cardinality is high
- Updated authentication resolution docs in `docs/REFERENCE.md` to include full fallback order
- Updated docs (`README.md`, `docs/USAGE.md`, `docs/REFERENCE.md`) for new Streamlit behavior

### 2026-03-03 (v0.4.1) — Consolidated updates since last GitHub release

- Fixed JSON mode output stability in `scripts/query.py`: non-JSON log lines emitted by underlying calls are now captured instead of contaminating stdout
- Added `warnings` payload support for JSON responses (`list_*` and sync query paths)
- Preserved captured warning lines even when query/list execution raises exceptions (available in error `details.warnings`)
- Expanded docs with GA4 alias usage (`"site": "corp"`), Spike Investigation template, and explicit note that delta comparison is computed outside one-shot CLI
- Expanded `megaton_lib.date_utils` with timezone-aware helpers: `now_in_tz()`, `previous_month_range()`, `month_start_months_ago()`, `previous_year_start()`, `month_suffix_months_ago()`
- Added month parsing/filter helpers for tabular workflows: `parse_year_month_series()`, `drop_current_month_rows()`, `select_recent_months()`
- Added `megaton_lib.gsc_utils`:
  - `aggregate_search_console_data()` for page normalization + metric aggregation
  - `deduplicate_queries()` for whitespace-variant query merge with weighted position
  - `filter_by_clinic_thresholds()` for clinic-specific row filtering
  - `force_text_on_numeric_column()` for Sheets-safe text handling
- Added `megaton_lib.table_utils`:
  - `apply_pattern_map()` and `classify_by_pattern_map()` for regex-based mapping/classification
- Expanded helper modules:
  - `megaton_lib.ga4_helpers.report_data_or_empty()` for stable GA4 DataFrame shape
  - `megaton_lib.ga4_helpers.collect_site_frames()` for shared per-site GA4 collection loops
  - `megaton_lib.ga4_helpers.run_report_data_or_empty()` for stable report-data extraction
  - `megaton_lib.ga4_helpers.run_report_merge()` for multi-report merges by shared keys
  - `megaton_lib.ga4_helpers.merge_dataframes()` for ordered DataFrame merges with optional int coercion
  - `megaton_lib.sheets.read_sheet_table()` for worksheet-to-DataFrame loading
  - `megaton_lib.sheets.load_pattern_map()` for loading regex maps from Sheets
  - `megaton_lib.sheets.replace_sheet_by_group_keys()` for monthly group refresh workflows
  - `megaton_lib.sheets.update_cells()` for batched A1 cell updates
- Added `megaton_lib.traffic`:
  - `normalize_domain()` for source-domain normalization
  - `ensure_trailing_slash()` for URL path normalization
  - `apply_source_normalization()` for regex-based source normalization
  - `classify_channel()` for channel reclassification heuristics
  - `reclassify_source_channel()` for paired source/channel reclassification with configurable regex rules
- Expanded meaningful branch coverage tests for `scripts/query.py` (batch/list/job/alias/error paths) to satisfy CI coverage gate

### 2026-02-25 (v0.4.0) — AI Agent DX improvements

- Added `--inline` CLI option: pass JSON params directly without a temp file
- Added site alias system (`configs/sites.json`): use `"site": "corp"` instead of full URLs/property IDs
- GA4 date columns now auto-convert to `YYYY-MM-DD` strings (instead of epoch ms in JSON output)
- Improved GA4 403 error messages: now shows property ID and suggests checking service account permissions
- CLI GSC queries now keep full URLs by default (`page_to_path=False`); use pipeline `transform: "page:path_only"` when needed

### 2026-02-21

- Added multilingual support to the Streamlit UI (Japanese and English)
- Unified internal representations in the filter/aggregation UI to be language-independent

### 2026-02-16

- Added support for parameterized BigQuery queries (`query_bq()` / `get_bq_client()`)
- Standardized GA4 result handling to use `result.df`
- Added analysis helpers and extracted shared GA4 helpers
- Structured public API input validation and batch error reporting

### 2026-02-07

- Consolidated the CLI and added `scripts/query.py` (automatic source routing via `--params`)
- Removed `query_ga4.py`, `query_gsc.py`, and `query_bq.py`
- Unified Streamlit and CLI operation under a shared schema (`schema_version: "1.0"`)
- Added job management features (`--submit`, `--status`, `--result`, `--cancel`, `--list-jobs`)
- Added result pipeline options (`--where`, `--sort`, `--columns`, `--group-by`, `--aggregate`)

### 2026-02-06

- Migrated from Gradio to Streamlit
- Added BigQuery support in the Streamlit UI
- Increased the maximum row limit to 100,000

### 2026-02-04

- Built the Gradio UI and added CLI scripts

### 2026-02-03

- Added authentication checks

### Unreleased: Box API artifact transfer

- Add owner-verified User OAuth file rotation and narrow report upload/download.
- Verify SHA1 and destination; refuse unknown-write retries and public sharing.
- Add dedicated artifact OAuth setup CLI; read-only Analytics Ops auth stays separate.

### Unreleased: Box API review fixes

- Accept enterprise shared URLs, remove header query/fragment, and reject non-string folder inputs before writes.
- Preserve uploaded IDs with separate link failure results; reject existing ZIP before downloading contents.
- Allow retry after pre-send ConnectTimeout; keep uncertain refresh outcomes blocked.
- Explicit Gmail authorize supports reconsent for insufficient grants; extend documented mail-scope implications.
