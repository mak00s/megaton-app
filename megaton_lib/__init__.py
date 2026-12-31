"""megaton_lib – notebook/automation helper library for megaton-based reports.

Modules are imported by path (``from megaton_lib.<module> import ...``);
this package ``__init__`` intentionally does not eagerly import submodules
so optional dependencies (playwright, gspread, matplotlib, …) stay lazy.
The map below is the curated index of what lives where — keep it in sync
when adding or removing a module.

Query & clients:
    megaton_client   : get_ga4() factory + query_ga4/query_gsc/query_bq/query_aa
    ga4_helpers      : run_report_df, build_filter, to_datetime_col, to_numeric_cols
    gsc_utils        : Search Console DataFrame post-processing helpers
    query_normalization: auditable lexical GSC query grouping (group_queries)
    bigquery_utils   : BigQuery load/append/replace + schema/query helpers
    query_runner     : execute params-style query configs in-process
    batch_runner     : run a directory of query configs in order
    job_manager      : file-based job state tracking

Params & config:
    params_validator : validate/normalize params.json schema
    params_diff      : canonicalize_json() for effective-diff checks
    site_aliases     : resolve site aliases in params
    cli_help         : argparse helpers for the script CLIs

Dates:
    dates            : SINGLE ENTRY POINT for all date/period helpers — import
                       dates from here (resolve_date, resolve_month, windows,
                       month ranges, parse_summary_tokens, ...). Generic
                       vocabulary lives in megaton.dates since megaton 1.5;
                       app-specific bits (resolve_effective_months_ago,
                       summary tokens, DATE_TEMPLATE_TZ compat) stay here.
    date_template    : (compat) thin wrapper over megaton.dates (+DATE_TEMPLATE_TZ)
    date_utils       : (compat) re-exports from megaton.dates
    periods          : (impl) summary-token parsing (quarters/years/relative months)
    tz_utils         : (impl) shared timezone resolution (stdlib-only)

Sheets & output:
    sheets           : high-level save/read/upsert helpers for Google Sheets
    gspread_lowlevel : low-level gspread + batchUpdate request wrappers
    table_utils      : regex-based mapping/classification helpers
    traffic          : source normalization and channel reclassification
    result_inspector : pipeline transforms + CSV summary for query results
    analysis         : show()/properties()/sites() display helpers
    docs_sites       : generated-markdown table helpers

Reporting & delivery:
    report_run       : start_report_run() scaffold (dates+client+tracker in one)
    report_run_summary: normalize report delivery summaries (pure JSON contract)
    browser_workflow : browser route guide and opt-in local runtime doctor
    google_workspace : Sheets/Docs/Drive client builders (user OAuth + SA)
    docs_client      : reviewed, revision-guarded edits to selected Google Docs
    docs_edit        : Google Docs get/plan/apply/verify JSON CLI
    docs_mutations   : reviewed structured report plans and structural readback
    docs_mutate      : private-file structured report editing CLI
    docs_assets      : explicitly approved temporary image copies for Docs
    env_utils        : .env loading / required-env checks
    report_validation: ExecutionTracker for report runs + sheet caching
    report_work_log  : preview-first monthly work-log append with private receipts
    csv_validation   : validate generated import CSVs against source DataFrames
    audit_log        : private JSONL audit records for service adapters
    service_guard    : declared operations, account checks and one-shot writes
    google_write     : Google API transport for one-shot writes
    google_personal  : shared Calendar and Drive OAuth and CLI helpers
    calendar_client  : Calendar reads and personal event writes
    calendar_events  : Calendar JSON CLI
    drive_client     : Drive reads and private file writes
    drive_files      : Drive JSON CLI
    report_gmail_draft: build Gmail drafts from execution summaries
    gmail_client     : user-OAuth message reads and draft-only reply/update/verification
    gmail_audit      : private Gmail CLI operation records
    gmail_draft      : Gmail read and draft CLI with preview, explicit apply and JSON readback
    todoist_client   : guarded task handoffs (list/get/create/complete/verify)
    todoist_tasks    : JSON CLI, preview by default and durable private receipts
    credentials      : credential discovery/loading

Browser automation:
    playwright_browser : generic Playwright browser (ephemeral/persistent/CDP),
                         stealth, storage-state, canvas screenshots
    box_ui           : Box.com upload + shared-link UI automation
    notebook         : notebook init helpers

Subpackages:
    audit            : reusable GTM/Adobe Tags + GA4/AA audit framework
    validation       : Playwright page checks, AA beacon + GTM/Tags overrides
                       (validation.playwright_pages builds on playwright_browser)
"""
