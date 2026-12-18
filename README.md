# megaton-app

A toolkit for orchestrating analytics workflows across GA4, Search Console, Adobe Analytics, and BigQuery.
For a single GA4/GSC/BQ query without this checkout, use Megaton 2.3.0's
`megaton query` or `megaton.query.run_query`. This repository adds credential
routing, Adobe, pipelines, jobs, audit, validation and delivery. Its GA4/GSC
query adapters use the same core execution contract.
Three interfaces — **Streamlit UI**, **CLI**, and **Jupyter Notebook** — share the same library, so you can explore interactively and automate with the same code.
AI agents can drive the entire workflow through a simple JSON file, with no MCP server or special protocol required.

The product boundary is analytics workflow orchestration: integration, execution, validation, audit, and delivery. It is not a generic SaaS automation framework. See [docs/architecture.md](docs/architecture.md).

## Features

- **AI Agent ready** — File-based integration works with any agent; zero context overhead
- **Streamlit UI** — Browse GA4/GSC/AA/BQ data with filtering, table/chart tabs, and CSV export
- **CLI** — Run queries from JSON, async jobs, batch execution, and result pipelines
- **Audit CLI** — Reusable audits for GTM/Adobe Tags + GA4/AA (`scripts/audit.py`)
- **Validation Helpers** — Shared Playwright / AA validation runners, auth profiles, and follow-up task helpers
- **Adobe Helpers** — Shared OAuth, AA segment listing, classifications export/import/verify, and Data Warehouse scheduling helpers
- **Workflow-bound Browser Automation** — Playwright validation and narrow Box/Gmail delivery adapters used only when an analytics workflow cannot rely on an API
- **Safer Adobe Tags apply flow** — Export writes `.apply-baseline.json`, apply stays dry-run by default, and stale-base conflicts are blocked before PATCH
- **Library-scope Adobe Tags workflows** — Shared helpers for destructive `checkout`, non-destructive `pull`, fast local `status --since-pull`, explicit `add`, guarded `push`, build-only, and `full-export`
- **Notebook** — Develop analyses interactively, then run them as scheduled jobs

![Streamlit UI](docs/images/megaton-app.png)

### AI Agent Integration

AI agents (Cursor, Claude Code, GitHub Copilot, etc.) can drive the entire analysis workflow:

```
User: "Show me the organic search trend for the last 7 days"
  ↓
Agent writes input/params.json     ← structured query (schema-validated)
  ↓
Streamlit UI auto-syncs (2s poll)  ← human reviews & adjusts if needed
  ↓
Execute → results displayed        ← auto-execute or manual click
  ↓
Agent reads output/result_*.csv    ← continues analysis in context
```

- **CLI path** — Agents can also bypass the UI entirely: `python scripts/query.py --params input/params.json --json`
- **AGENTS.md** — Project instructions auto-loaded by Cursor / Claude Code / Codex

Unlike MCP-based integrations, this file-based approach requires no server setup, consumes zero agent context for tool definitions, and lets humans review parameters before execution.

## Setup

Megaton >=2.9.0 is installed as a dependency, including keyless WIF authentication.
Incomplete or unverifiable GA4/GSC results are rejected by default;
intentional partial extracts require `allow_incomplete=True`. See
[query completeness](docs/USAGE.md#query-completeness).

For this public repository, install the local pre-commit/index and pre-push/history
hygiene hooks with `python3 tools/install_git_hooks.py` after cloning. Pre-commit
uses the local `origin/main` for early feedback. The pre-push gate fetches the
checker from `origin` before publication. The checker selects the denylist set
matching the assigned key. Set the local expected name in
`~/.config/megaton-app/repository-hygiene.set`. Keyed CI scans published
history only after pushes to `main`. See
[publication safety](docs/USAGE.md#publication-safety-checks) and the
[owner procedure for keyed CI](docs/hygiene-keyed-rollout.md).

Changes reach `main` only through a pull request. Work on a branch, run the
tests, let the hygiene hooks pass before pushing, and keep additions to
`megaton_lib` generic: client-specific rules and identifiers belong in the
repository that uses the library. Releases and version pins in consumers are
separate steps.

The distribution is currently named `megaton-app`, but it installs only the
reusable `megaton_lib` package. The `scripts/` and `app/` directories are
checkout-local entrypoints, not installed packages or console commands. See
the [packaging contract](docs/architecture.md#packaging-contract).

`megaton_lib.query_normalization.group_queries` provides auditable lexical query
grouping for reporting: NFKC/case normalization, Japanese whitespace variants,
and explicitly allowed Japanese search-term reorderings. Callers supply a
`QueryPolicy` and language/brand/page partitions; no site vocabulary is embedded
in the library. Joint-period representatives preserve clicks and impressions
per partition/period and recompute CTR. It does not fuzzy-merge similar intents
or sort individual characters. See `tests/test_query_normalization.py` for the
conservative grouping contract.

```bash
python --version  # Python 3.11+

# Full checkout setup for Streamlit, scripts, notebooks, validation, and tests
pip install -r requirements.txt

# Library-only setup for repos that import megaton_lib
pip install -e .

# Optional groups install dependencies for checkout-local interfaces.
# They do not add app/ or scripts/ to the installed wheel.
pip install -e ".[ui]"
pip install -e ".[notebook,google]"

# Place Google service-account JSON file(s) in credentials/
# Optional: place Adobe OAuth JSON file(s) in credentials/ too
# Fallback: ADOBE_CLIENT_ID / ADOBE_CLIENT_SECRET / ADOBE_ORG_ID
```

## Quick Start

```bash
# Streamlit UI
streamlit run app/streamlit_app.py

# CLI
python scripts/query.py --params input/params.json

# AA classifications verify
python -m megaton_lib.audit.providers.analytics.verify_classification --company-id example-commerce1 --rsid example-commerce-all --dimension evar29 --column "関係者" --keys A100012345=社員

# AA Data Warehouse template search
python -m megaton_lib.audit.providers.analytics.dw.cli --company-id example-commerce1 --find-template --rsid example-commerce-all --name-contains tmpl_step_ --updated-after 2026-01-01T00:00:00Z

# AA follow-up task listing
python scripts/check_pending_verifications.py --all

# Audit CLI (shared 1-9 features)
python scripts/audit.py site-mapping --project example --config-root configs/audit/projects --output output/audit

# Tests
python -m pytest -q
```

## Documentation

| Document | Contents |
|----------|----------|
| [docs/architecture.md](docs/architecture.md) | Core purpose, ownership boundaries, scope contract, and feature admission test |
| [docs/USAGE.md](docs/USAGE.md) | Setup, quick start, recipes, and how-to for Notebook / CLI / Streamlit |
| [docs/REFERENCE.md](docs/REFERENCE.md) | JSON schema, CLI options, audit/validation/AA DW helpers, Target helpers, and auth |
| [docs/PYTHON_API.md](docs/PYTHON_API.md) | Python API quickstart: notebook facade, chain API, dates, report_run scaffold |
| [docs/VALIDATION.md](docs/VALIDATION.md) | Shared-first validation policy, result schema, thin entrypoint template, follow-up task flow, and detection rule |
| [docs/CHANGELOG.md](docs/CHANGELOG.md) | Change history |

## Site Alias Config (Public Repo Safe)

- Commit only `configs/sites.example.json` (template)
- Keep `configs/sites.json` / `configs/sites.local.json` as local files (gitignored)
- CLI resolves aliases with layered precedence:
  - `sites.example.json` < `sites.json` < `sites.local.json`
- Optional table display hints template: `configs/column_types.example.json`

## Structure

```
megaton-app/
├── megaton_lib/        # Shared library (reusable via pip install -e)
│   ├── megaton_client.py   # GA4/GSC/BQ/AA query execution (core)
│   ├── query_runner.py     # Params-style shared query execution
│   ├── bigquery_utils.py   # Native BigQuery job/table helpers
│   ├── ga4_helpers.py      # GA4 report helpers
│   ├── gsc_utils.py        # GSC aggregation helpers
│   ├── sheets.py           # Megaton-instance Sheets helpers
│   ├── gspread_lowlevel.py # Direct gspread / batchUpdate helpers
│   ├── playwright_browser.py # Browser sessions for analytics validation/workflows
│   ├── box_ui.py           # Narrow analytics-artifact delivery adapter
│   ├── gmail_client.py     # Narrow analytics-result draft delivery adapter
│   ├── validation/         # JSON contract and Playwright capture helpers
│   └── audit/              # Reusable audit framework
│       ├── config.py           # Project config model & loader
│       └── providers/
│           ├── adobe_auth.py   # Shared Adobe IMS OAuth
│           ├── analytics/      # AA query/classifications/DW + GA4 audit providers
│           ├── tag_config/     # Adobe Tags & GTM providers (+ sync helpers)
│           └── target/         # Adobe Target Recs/Activities API helpers
├── scripts/            # Checkout-local CLI tools (query.py, run_notebook.py, audit.py)
├── app/                # Checkout-local Streamlit UI
├── credentials/        # Service account JSON (.gitignore)
├── input/              # AI Agent <-> UI parameter handoff
├── output/             # Query results and job artifacts
├── configs/            # Site aliases, batch configs, audit project configs
├── tests/              # pytest
└── docs/               # Documentation
```

## Related Repositories

| Repository | Role |
|---|---|
| [megaton](https://github.com/mak00s/megaton) | GA4/GSC/Sheets API wrapper (PyPI package) |
| megaton-notebooks | Notebook collection for scheduled reporting (private) |

## Audit Scope

- `megaton-app` keeps reusable audit features `1-9` (providers, runner, common tasks, CLI).
- Project-specific audit logic `10-12` stays in each analysis repository.
- See `configs/audit/projects/README.md` for boundaries and config examples.

## License

MIT. See [LICENSE](LICENSE).
