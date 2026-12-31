# Technical Reference

For setup and how-to, see [USAGE.md](USAGE.md). For the Python usage idiom
(notebook facade, chain API, dates, report scaffold), see
[PYTHON_API.md](PYTHON_API.md) — this file is the CLI + spec reference.

---

## CLI (`scripts/query.py`)

`scripts/query.py` delegates params-style source execution to
`megaton_lib.query_runner`. Keep source branching, GSC filter parsing, AA
segment/breakdown handling, and result header construction in
`megaton_lib.query_runner` so CLI, notebooks, and agent wrappers share one
contract.

### Options

| Option | Description | Default |
|--------|------------|---------|
| `--params` | Schema-validated JSON input | `input/params.json` |
| `--inline` | Inline JSON params string (takes precedence over `--params`) | - |
| `--google-account` | Stored user OAuth alias/email for synchronous GA4/GSC queries; no interactive login | - |
| `--quota-project` | Google API quota project; requires `--google-account` | - |
| `--submit` | Submit as async job | OFF |
| `--status <job_id>` | Show job status | - |
| `--cancel <job_id>` | Cancel queued/running job | - |
| `--result <job_id>` | Show job result | - |
| `--head <N>` | First N rows (with `--result`) | - |
| `--summary` | Summary stats (with `--result`) | OFF |
| `--transform` | Column transform (`col:func`) | - |
| `--where` | Row filter (pandas query) | - |
| `--sort` | Sort (`col DESC,col2 ASC`) | - |
| `--columns` | Column selection (comma-separated) | - |
| `--group-by` | Group columns (comma-separated) | - |
| `--aggregate` | Aggregation (`sum:clicks,mean:ctr`) | - |
| `--batch <path>` | Batch execute all JSON in a directory, or one JSON file | - |
| `--list-jobs` | List jobs | OFF |
| `--job-limit` | Max jobs to list | 20 |
| `--list-ga4-properties` | List GA4 properties | OFF |
| `--list-gsc-sites` | List GSC sites | OFF |
| `--list-bq-datasets` | List BQ datasets | OFF |
| `--list-aa-segments` | List Adobe Analytics segments | OFF |
| `--project` | GCP project for dataset listing | - |
| `--aa-company-id` | Adobe company ID for segment listing | - |
| `--aa-rsid` | Adobe RSID for segment listing | - |
| `--aa-org-id` | Adobe Org ID override for segment listing | - |
| `--aa-segment-name` | Segment name filter for segment listing | - |
| `--aa-segment-definition` | Include segment definitions in listing output | OFF |
| `--json` | JSON output | table |
| `--output` | Save to CSV file | - |

**Constraints:**
- `--google-account` requires megaton>=2.6.0 and is limited to synchronous GA4/GSC extraction; listing, batch and job modes are rejected. The stored token's identity must match the selected account. No service-account fallback or automatic scope expansion occurs.
- `--params`: validates `schema_version: "1.0"` and source-key consistency
- `--inline`: validates the same schema as `--params` and is used first when both are present
- `site` alias resolution (`configs/sites*.json`) is applied consistently in CLI `--params`, `--batch`, and Streamlit `input/params.json` handoff
- direct query execution (`--params` / `--inline`): pipeline must be in the JSON payload (CLI args not allowed)
- `--head` and `--summary`: require `--result`
- `--group-by` and `--aggregate`: must be used together
- `--summary`: exclusive with pipeline options
- `--list-aa-segments`: requires `--aa-company-id` and `--aa-rsid`

### AA Segment Listing

Use this when you need Adobe segment IDs, descriptions, or raw definitions.

```bash
python scripts/query.py \
  --list-aa-segments \
  --aa-company-id example-commerce1 \
  --aa-rsid example-commerce-all \
  --aa-segment-name "bot除外" \
  --aa-segment-definition \
  --json
```

### Result Pipeline

Transforms query results (from `--result` or `--params` sync execution).

**Processing order (fixed):**
`read CSV → transform → where → group-by+aggregate → sort → columns → head → output`

#### Transform Functions (`--transform`)

| Function | Syntax | Description |
|----------|--------|-------------|
| `date_format` | `date:date_format` | YYYYMMDD → YYYY-MM-DD |
| `url_decode` | `page:url_decode` | Decode %xx |
| `path_only` | `page:path_only` | Extract path (remove domain) |
| `strip_qs` | `page:strip_qs` | Remove all query params |
| `strip_qs` | `page:strip_qs:id,ref` | Keep only specified params |

**strip_qs args:** Without args → remove all. With args → keep listed params only.

**Comma disambiguation:** In `page:strip_qs:id,ref`, `ref` is a strip_qs argument (not a new transform). Segments without colons are appended to the preceding transform.

#### Aggregate Functions

`sum`, `mean`, `count`, `min`, `max`, `median`

#### Pipeline Error Codes

| Code | Condition |
|------|-----------|
| `INVALID_TRANSFORM` | Invalid transform function/column/expression |
| `INVALID_WHERE` | Invalid where expression |
| `INVALID_SORT` | Invalid sort syntax or column |
| `INVALID_COLUMNS` | Non-existent column |
| `INVALID_AGGREGATE` | Invalid aggregate function/column |

### `--json` Response Format

Success:

```json
{
  "status": "ok",
  "mode": "query",
  "data": {}
}
```

---

## Audit CLI (`scripts/audit.py`)

Reusable audit runner for shared features `1-9`:

1. project config model
2. common runner
3. GTM extraction
4. Adobe Tags extraction
5. GA4 extraction
6. AA extraction
7. site mapping audit
8. JSON/CSV reporting
9. unified CLI

Project-specific logic (`10-12`) should stay in each analysis repository.

### Commands

| Command | Description |
|---|---|
| `site-mapping` | Tag mapping vs GA4/AA observed values |
| `export-tag-config` | Export tag config snapshot to a local directory. GTM exports the full container and reports `has_changes`; Adobe Tags exports the current mapping snapshot. |

### Common options

| Option | Description |
|---|---|
| `--project` | Project ID or config path |
| `--config-root` | Config directory (default: `configs/audit/projects`) |
| `--output` | Output directory |
| `--json` | JSON output |

Notes:
- `export-tag-config` requires `--output`
- `site-mapping` can print a console summary or emit JSON/CSV artifacts under `--output`

### `site-mapping` options

| Option | Description |
|---|---|
| `--days` | Period length when start/end are omitted |
| `--start-date` | Start date (`YYYY-MM-DD`) |
| `--end-date` | End date (`YYYY-MM-DD`) |
| `--with-aa` | Include Adobe Analytics comparison |

### Project config

- Directory: `configs/audit/projects/`
- Format: YAML or JSON (e.g., `example-brand.yaml`, `example-site-example-site.yaml`)
- Keys:
  - `tag_source` (`gtm` or `adobe_tags`)
  - `ga4` (`property_id`, dimensions, metrics)
  - optional `aa` (`company_id`, `rsid`, `dimension`, `metric`)
  - optional `fallback_mapping_path` (markdown table fallback)
  - GTM-specific: `export_resources` (default: all) to limit exported resource types

### Audit Runtime Environment Variables

| Area | Variables |
|---|---|
| Adobe Tags | `ADOBE_TAGS_API_KEY`, `ADOBE_TAGS_BEARER_TOKEN`, optional `ADOBE_TAGS_IMS_ORG_ID` |
| Adobe Analytics | `ADOBE_CLIENT_ID`, `ADOBE_CLIENT_SECRET`, `ADOBE_ORG_ID` |

Notes:
- AA integration uses a built-in Adobe Analytics 2.0 REST client (OAuth + retry/backoff + paging).
- Existing audit/export GTM access uses service-account credentials resolved by `MEGATON_CREDS_PATH` / `credentials/`.
- Dedicated user-OAuth review uses `GtmClient` / `gtm_review` below; it never falls back to service accounts.
- Adobe Analytics can also auto-detect OAuth JSON files in `ADOBE_CREDS_PATH` or `credentials/`.
- Adobe OAuth JSON shape: `client_id`, `client_secret`, `org_id` (or `ims_org_id`), optional `scopes`.

### Read-only GTM user OAuth (`megaton_lib.gtm_client` / `gtm_review`)

| Entry | Contract |
|---|---|
| `authorize_gtm_user(client_secrets_path=..., token_path=..., expected_email=..., access="read")` | Explicit initial desktop consent. `access="edit"` also requests container/version editing, never publication. Existing token is verified/reused, never overwritten or upgraded. Verifies identity before private atomic save. |
| `GtmClient.from_oauth_file(token_path, expected_email=...)` | Existing dedicated user token only. Requires recorded readonly + userinfo.email scopes; accepts optional container/version edit scopes but rejects SA, publish/delete/access administration and other API scopes. Verifies the Google account before GTM access. No interactive/ADC/SA fallback. |
| `client.containers()` | Paginated inventory of accessible accounts/containers. |
| `client.review(container_path)` | Reads every workspace, supported resource snapshots selected by container `features`, workspace status and the live published version. No writes or conflict resolution. |

CLI: `python -m megaton_lib.gtm_review {auth,containers,review}`.
All commands accept `--account <alias|email>` for an existing stored token, or
explicit `--token` and `--expected-email` (which take precedence). Initial consent
without an existing stored token still uses the explicit file/email form.
`auth` requires `--client-secrets`,
reads require `--output`, and `review` requires one or more `--container-path` values.
`auth --access read|edit` selects the initial grant (default read); review commands remain read-only.
`auth --port PORT --no-browser` prints the consent URL and waits on `127.0.0.1:PORT`
without opening a browser (fixed port required). Relay it from the machine whose browser
is used: `ssh -L PORT:127.0.0.1:PORT <host>`, then open the URL there. Unrelated or stale
redirects are ignored until the expected `state` arrives; denial or timeout (15 minutes)
saves nothing.
Paths are numeric API paths (`accounts/123/containers/456`), not public `GTM-*` IDs or browser URLs.
No project-specific IDs/accounts or credential-path discovery defaults are built in.

Authorization requests `https://www.googleapis.com/auth/tagmanager.readonly` and
`https://www.googleapis.com/auth/userinfo.email`. Recorded `openid` is also accepted.
Explicit edit consent additionally requests `tagmanager.edit.containers` and
`tagmanager.edit.containerversions`; `tagmanager.publish` is never requested or accepted.
Missing scope metadata fails closed; adding scope strings to JSON cannot grant access.
Saved scopes are preserved on refresh and reported granted scopes rechecked when available.
If oauthlib reports a changed grant (for example, added `openid`), both its reported scopes
and token-response scopes must pass the same allowlist before credentials can be recovered.
No global scope-relaxation setting is enabled.
The token is never rewritten during reads. Refresh failure never starts new consent.

Review schema v1: `mode=read_only`, `container`, `live_version`, `workspaces[]`
(`workspace`, `status`, `resources`, `unsupported_resources`), `fetched_at` (UTC), `snapshot_atomic=false`.
Resource types are tags, triggers, variables, folders, templates, built-in variables,
clients, transformations, zones and Google tag config (`gtag_config`). Only types with
a true corresponding container `features.support*` flag are fetched. False or omitted
flags identify unsupported types in `unsupported_resources`; these are not represented
as empty fetched lists. Missing/invalid feature metadata stops the review. A supported
resource API failure also stops it rather than silently producing a partial snapshot.
This is the `client.review()` result. The `review` CLI wraps these results in
`{schema_version: 1, mode: "read_only", reviews: [...]}`; `containers` outputs
`{schema_version: 1, mode: "read_only", containers: [...], fetched_at: ...}`.
`status` is GTM's delta from the workspace base, not automatically the delta from live.
Calls are paced to stay under GTM's default 30 queries/min quota; HTTP 429 is waited out
up to three times (other errors stop immediately). No published-version baseline is synthesized if the live API fails. API failures stop the
command without replacing a previous output. Outputs are atomically written with mode 0600.
API/OAuth exception contents are not dumped to terminal because they can contain secrets.
This snapshot supports static review; it does not prove endpoint reachability or production tag delivery.

## Consumer Contract Check (`scripts/check_consumer_contracts.py`)

Runs explicitly selected offline tests of a consumer repo against an installed
candidate of this library, so a release tag or wheel can be validated before
consumers move their pins. Install the candidate into a separate directory first:

```bash
python -m pip install --no-deps --target /tmp/megaton-contract-lib DIST_OR_TAG
python scripts/check_consumer_contracts.py --repo /path/to/consumer \
  --library-path /tmp/megaton-contract-lib --test tests/test_example.py
```

- Repeat `--test` to select multiple files; each must be a `.py` inside `--repo`.
- The pytest process verifies that the loaded `megaton_lib` resolves under
  `--library-path` (a wrong import fails closed) and preserves pytest exit codes.
- Tests are trusted executable code; nothing is sandboxed. Dependencies and
  pytest must already exist in the invoking environment (`--no-deps` installs
  only this library — `megaton` core still comes from that environment).
- For partial commits, point `--repo` at an isolated index snapshot.
- A green run proves import/API compatibility only, not Adobe/Sheets delivery;
  the check never publishes or builds remote resources.

## Browser / Box Workflow Overview

### Browser Workflow Entry Point

`python -m megaton_lib.browser_workflow` is installed with the library and is
cwd-independent. It guides analytics workflow selection, not arbitrary browser
control. For task ownership and examples see [USAGE.md](USAGE.md#aiからのブラウザ操作を選ぶ).

| Command | Options | Effects |
|---|---|---|
| `guide` | `--task {explore,validate,extract,deliver}`, `--format {text,json}` | None; omitted task lists all routes |
| `doctor` | `--check-browser`, `--format {text,json}` | Default: package metadata inspection only. Opt-in: temporary bundled Chromium / about:blank / JS probe, then close |

Python entry points: `workflow_guide(task=None)` and
`browser_doctor(check_browser=False)` in `megaton_lib.browser_workflow`.
JSON uses `schema_version="browser-workflow/v1"`, `command`, `ok`, `exit_code`,
and `effects`. Guide adds `workflows` and `session_policy`; doctor adds `scope`,
`python`, `megaton_app_version`, `megaton_lib_path`, `checks`, and `next_actions`.
`megaton_app_version` is distribution metadata and can lag an editable checkout
until reinstall; `megaton_lib_path` (the imported package directory) is the
authoritative signal for which code actually runs.
Doctor checks are `passed`, `failed`, or `not_checked`. Exit 0 means requested
checks passed; 1 means doctor failure; argparse errors exit 2. `not_checked`
does not establish success. Default doctor only checks installed Playwright
package metadata; a working browser executable is tested only with the flag.
Site login, CDP ownership, and workflow results are never tested by doctor.
The optional Playwright dependency is not imported by guide/default doctor.

`megaton_lib.playwright_browser` is the shared home for non-validation browser
automation such as notebook scraping, headed login handoff, CDP attach, and
canvas screenshots. Keep detailed API options in
[Browser Scraping Helpers](#browser-scraping-helpers-megaton_libplaywright_browser);
this section only lists workflow entry points that notebook/report code usually
chooses from.

## Box UI Helpers

`megaton_lib.box_ui` contains shared Playwright web-UI helpers for Box
download/upload workflows used by report notebooks. It builds on
`async_browser_page()` so Box-specific selectors and fallbacks do not leak into
generic Playwright helpers.

Primary functions:

| Function | Description |
|---|---|
| `download_from_box()` | Log in to a Box file/folder URL and download the current item. Folder downloads wait for lazily rendered rows; callers may require exact names with `expected_folder_file_names`. |
| `upload_file_to_box_folder_via_ui()` | Log in, open/create an optional subfolder, upload one file, and optionally create a shared link. |
| `upload_files_to_box_folder_via_ui()` | Upload multiple files in one Box browser session. |
| `upload_file_to_box_folder_via_ui_sync()` | Synchronous wrapper for notebook/report code. |

Shared-link access supports `invited`, `company`, and `open`. For `invited`,
the helper also handles Box dialogs that show invite-only controls such as
`Add names or email addresses` plus `Shared link` without exposing an access
dropdown. If Box does not expose a copyable shared-link input/button, the helper
falls back to the Box item/folder URL instead of failing the upload.

### Adobe Analytics Classifications CLI

Module entrypoint:

```bash
python -m megaton_lib.audit.providers.analytics.verify_classification ...
```

Use this when you need to verify whether uploaded classification values have been reflected in Adobe Analytics.

| Option | Description |
|---|---|
| `--company-id` | Adobe Analytics company ID |
| `--rsid` | Report suite ID |
| `--dimension` | AA dimension such as `evar29` or `prop10` |
| `--column` | Classification column name to verify |
| `--keys` | Comma-separated `key=value` pairs |
| `--diff-tsv` | TSV file containing `Key` and target column |
| `--sample` | Randomly sample N keys from `--diff-tsv` |
| `--creds-file` | JSON file with `client_id`, `client_secret`, `org_id` |
| `--org-id` | Optional Adobe Org ID override |
| `--token-cache` | Optional token cache file override |
| `--report` | Also verify via AA Reporting API breakdown (Level 2) |
| `--report-sample` | Keys to spot-check in report mode (default: 10) |

Constraints:
- `--keys` and `--diff-tsv` are mutually exclusive
- `--diff-tsv` must contain a `Key` column and the target `--column`
- dimension matching is exact (`evar2` does not match `evar29`)
- omitting `--token-cache` falls back to the auth client's default cache path

Examples:

```bash
python -m megaton_lib.audit.providers.analytics.verify_classification \
  --company-id example-commerce1 \
  --rsid example-commerce-all \
  --dimension evar29 \
  --column "関係者" \
  --keys A100012345=社員,A100067890=業者
```

```bash
python -m megaton_lib.audit.providers.analytics.verify_classification \
  --company-id example-commerce1 \
  --rsid example-commerce-all \
  --dimension evar29 \
  --column "関係者" \
  --diff-tsv output/classification_diff.tsv \
  --sample 20
```

- With `pipeline` in params.json: `data.pipeline` includes `input_rows` / `output_rows`
- `--result` jobs: use CLI args (`--where` / `--sort` etc.)

Failure:

```json
{
  "status": "error",
  "error_code": "PARAMS_VALIDATION_FAILED",
  "message": "Params validation failed.",
  "hint": "Fix params based on details[].",
  "details": {}
}
```

### Report Validation / ExecutionTracker

`megaton_lib.report_validation` は notebook のレポート実行を追跡するユーティリティ。

#### `init_report_tracker(report_name, *, write_enabled=True, **window_values)`

`ExecutionTracker` を初期化する。`MEGATON_RUN_SUMMARY_PATH` 環境変数が設定されている場合、実行サマリー JSON を書き出す。

**パラメータ:**
- `report_name` (str) - レポート名（サマリーに記録）
- `write_enabled` (bool) - `False` にすると全 Sheets 書き込みをスキップ。`WRITE_TO_SHEETS` パラメータと組み合わせて使う
- `**window_values` - レポート期間情報（`last_month_from`, `last_month_to` 等）

#### `finish_report_tracker(tracker, *, status="skipped", notes=None, errors=None)`

実行サマリーを確定し、コンソールに表示する。GitHub Actions では job summary に出力される。

#### `ExecutionTracker` の Sheets 書き込みメソッド

| メソッド | 説明 |
|---|---|
| `tracker.save_sheet(mg, gs_url=, sheet_name=, df=)` | 全行上書き |
| `tracker.upsert_sheet(mg, gs_url=, sheet_name=, df=, keys=)` | キーで upsert |
| `tracker.save_sheet_from_template(mg, gs_url=, sheet_name=, df=)` | テンプレートシートから複製して保存 |
| `tracker.replace_sheet_groups(mg, gs_url=, sheet_name=, df_new=, remove_group_keys=)` | グループ単位で置換 |
| `tracker.duplicate_sheet(mg, gs_url=, source_sheet_name=, new_sheet_name=)` | シート複製 |
| `tracker.update_sheet_cells(mg, gs_url=, cells_to_update=)` | セル更新 |
| `tracker.append_sheet(mg, gs_url=, sheet_name=, df=)` | 指定した `df` を追記。空の表または `None` の場合は追記せず `False` を返す |

全メソッドは `write_enabled=False` 時にスキップし、run summary に `mode="skipped_write"` として記録する。
0 行の表を `save_sheet`（`start_row` 指定時を含む）に渡すと、従来どおり megaton の保存を呼び、正常終了時は `True` を返す。実行概要には `mode="skipped_write"`、`note="empty_dataframe"`、`rows=null` を記録する。
実行概要の `entries` を読む側は、`skipped_write` を書き込み件数や行数の集計から除外する。
これは書き込みが有効なときの挙動。空の表は検証用のキャッシュに入れないので、同じ実行の中でそのタブを `open_sheet_df` で読むと、空の表ではなく、シートに残っている行が返る。

読み取りは `tracker.read_sheet_df(mg, gs_url, sheet_name, *, strict=True)`。既定（`strict=True`）では読み取りエラーをそのまま送出する。`strict=False` を明示した場合は警告を出して空 DataFrame を返す。正常に読めて行がないシートは、どちらの場合も空 DataFrame を返す。`ReportRun.read_sheet_df` はキーワード引数をそのまま渡すので、同じ既定になる。

### Google Docs Edits

複合レポート編集は別契約の [Structured Google Docs Mutations](#structured-google-docs-mutations)。
以下の制限は既存の単一行編集APIに適用する。

`megaton_lib.docs_client` / `python -m megaton_lib.docs_edit`。v0.36.0以降。
レポート・提案書・議事録等の呼び出し元指定文書に限定し、Drive管理は含まない。

| API | 契約 |
|---|---|
| `DocsClient.from_oauth_file(token_path, expected_email=...)` | documents + userinfo.email scopeの既存ユーザーOAuth。検証済みメールアドレスを照合。tokenの書き戻し・対話認可・SA/ADCなし |
| `DocsClient(service)` | 既に認証・identity検証されたDocs serviceの注入。主にモック用。標準利用は上記loader |
| `client.get(document_id)` | includeTabsContent=true、SUGGESTIONS_INLINEで生のDocument JSON。子タブ・見出し・表も構造を保持 |
| `client.plan(document_id, match=..., text=..., operation="replace", tab_id=None)` | read-onlyの計画作成。複数タブ時はtab_id必須 |
| `plan_edit(document, ...)` | 保存済みsnapshotから同じ計画を作る純粋関数。revisionId必須 |
| `DocsEditPlan.preview()` | schema_version=1、mode=dry_run、plan、diff。planは本文を含む |
| `client.apply(plan, apply=False)` | 既定はpreview。True時は再計画と完全一致確認後、requiredRevisionId指定のbatchUpdateを1回実行 |
| `client.verify(plan)` | read-only。指定タブ・段落開始位置の本文がafterと一致するかを確認 |

operationは `replace` / `insert_after`。本文直下の段落だけを検索し、一意の一致が必須。
編集対象段落は単一textRunのみ。改行・制御文字・サロゲート・BMP私用文字、複数一致、提案を
含む選択タブは拒否する。表内、ヘッダー、フッター、脚注、複数runにまたがる編集は非対応。
replaceの空textは該当文字列の削除であり、段落終端の改行は削除しない。
API位置はUTF-16単位で算出する。書式の明示指定・全文再生成・作成・共有・削除は提供しない。

CLIは `get DOCUMENT_ID` / `plan DOCUMENT_ID` / `apply --plan FILE [--apply]` /
`verify --plan FILE`。`--account <alias|email>`、または明示的な`--token`と
`--expected-email`はサブコマンドより前に置く。`docs_mutate`も同じ認証指定を使う。
accountは既存ストアtokenと本人確認メールを補完し、明示値が優先する。
stdoutはJSON、診断はstderr。成功/previewはexit 0、検証失敗・競合・APIエラーはexit 1、
argparseの引数エラーはexit 2。getは`document`、planは`plan`/`diff`を返す。
apply結果はdocument_id、url、tab_id、operation、start_index、end_index、ok、verified、
write_statusを含む。verifyのscopeは `target_paragraph_text` であり、書式や文書全体の
不変性・公開状態を保証しない。共同編集がreadbackへ影響する場合もある。

- `write_status=acknowledged`: API成功応答あり。verified=falseなら変更済みの可能性を前提に再検証する。
- `write_status=rejected`: APIが400/401/403/404/409/412/429を返して拒否。再計画・権限確認が必要。
- `write_status=unknown`: 通信切断・5xx等で確定できない。自動再試行禁止。

保存planはreview対象のローカルデータであり、署名済み承認証跡ではない。変更されたplanも
再計算と不一致なら拒否するが、承認後にファイルを書き換えないことは呼び出し側の責務。
Googleの[WriteControl仕様](https://developers.google.com/workspace/docs/api/reference/rest/v1/documents/batchUpdate#writecontrol)と
[タブ仕様](https://developers.google.com/workspace/docs/api/how-tos/tabs)に従う。

### Structured Google Docs Mutations

`megaton_lib.docs_mutations` / `python -m megaton_lib.docs_mutate`。v0.38.0以降。
`DocsClient.plan_mutations(document_id, operations=, tab_id=)` は読み取りのみ。
`apply_mutation_plan(plan, apply=False, approved_digest=None, receipt_path=None, image_stager=None)` は
既定preview。適用には承認時に別途保持したdigestと新規Receiptパスを要求する。
`verify_mutation_plan(plan, receipt=None)` は再取得だけ。画像検証にはobjectIdを含むReceiptが必要。

Plan (`docs-mutations/v1`) はdocument/tab/revision、操作一覧、段階ごとの前後構造、
範囲（本文blockの半開区間）、隣接アンカー、画像ファイルのSHA-256、digestを保持する。
APIのUTF-16 indexは各段階の最新snapshotから内部解決し、利用者は固定indexを持たない。
CLI保存形式は `{"schema_version":"docs-mutations/v1","mode":"dry_run","plan":...}`。
Planは本文を含む。ハッシュは認証署名ではないため、承認済みdigestをPlanとは別に保持する。

新しい Plan の既定は `scoped`。文書全体の revision と予想結果を照合したい場合は
`docs_mutate plan --concurrency strict` または `DocsClient.plan_mutations(..., concurrency="strict")`
を指定する。モードは承認した Plan に固定され、apply 時に切り替えることはできない。
`strict` は従来どおり `concurrency` 項目を持たず、同じ入力なら digest も変わらない。
保存済みの旧形式の Plan は引き続き `strict` として apply・verify される。
preview の `guarded_range` は対象本文ブロックと前後各1ブロックを含む。挿入では挿入位置の両隣、
移動では移動元から移動先までの区間と両隣を保護する。セルの置換では表全体とその両隣、
空段落の削除では前後の非空アンカーと、その間の空段落を保護する。
同じ表の複数セルを編集するときは元の fingerprint を指定し、各バッチで直前までの予想結果に
一致する表を特定して、行・列・段落と現在のインデックスを解決する。所属見出しと境界を照合し、
候補が一意に再特定できない場合、対象・境界・名前付きスタイルが変わった場合は停止する。

scoped では各バッチ直前に最新 snapshot を取得し、UTF-16 index を解決し直す。
`requiredRevisionId` にその revision を指定するため、取得と書き込みの間に更新が入ると
Docs がバッチ全体を拒否する。競合時にサーバーが変更を合成する `targetRevisionId` は使わない。
拒否・partial・結果不明のときは Receipt を確認し、再適用は自動で行わない。
表の挿入途中は、応答 revision と最初の読み戻しが一致した場合だけ、中間状態を次のバッチの基準にする。
その読み戻しより前に別の編集が入ったときは、表の内部が誰に変更されたか判定できないため停止する。

scoped の読み戻しでは対象と境界を検証し、範囲外の変化を失敗条件から分ける。
Receipt の `outside_before_write` は承認時との差、`outside_during_readback` は直前の snapshot との差、
`outside_scope_changes` は最終時点の承認済み Plan との差を、本文・文書コンテキスト・別タブの区分で返す。
`outside_readback_state` でバッチ応答と同じ revision の変化か、より後の revision で観測した変化かを区別する。
範囲外の差があるときは、どの編集者の変更かまでは特定できない。scoped の `verified` は対象範囲の確認を示す。
見出しIDのない段落には不変の識別子がない。文面も境界も同一の範囲を同じ節に移し替えた場合の
同一性までは保証できないため、そのような編集を並行して行う場合は `strict` を使う。

対応操作（各操作の `id` は一意な英数字・ハイフン等）:
- `insert_paragraphs`: `anchor`, `position=before|after`, `paragraphs`。各段落は文字列または
  `text/paragraph_style/text_style/bullet`。改行を含む本文は段落リストへ分ける。
- `replace_text`: 本文または既存の表のセルの1段落内で、一意な `match` を `text` に置換する。
  段落に複数の textRun があっても、対象が1つの run 内なら、その文字書式と URL リンクを引き継ぐ。
  箇条書きのリスト設定は保持し、空の箇条書きになる置換は拒否する。
  `match` が空なら Plan 作成時に拒否する。置換後の `text` が空なら範囲を削除する。
  文字を挿入するだけなら `insert_text` を使う。改行、run をまたぐ一致、対象 run の未対応書式・文書内リンク、
  テキスト以外の要素を含む段落は拒否する。たとえばリンク付きの `旧版` を `最新版` に
  差し替えると、リンク先はそのまま引き継がれる。承認前に保存 Plan の
  `plan.stages[].after[].runs`（セルなら `after[].cells[row][column].paragraphs[paragraph].runs`）で
  各区間の文字・書式・リンク先を確認する。
  読み戻しでは置換範囲の内外を検証し、範囲外への書式やリンクの漏れも検出する。
  更新前に保存した `replace_text` の Plan を適用するには再計画・再承認が必要。
  セルのアンカーは `{"kind":"table_cell","fingerprint":"…","row":0,"column":1}`。
  行・列および任意の `paragraph` は0始まり。選んだセルに複数段落がある場合は
  `paragraph` が必須。fingerprint は選択したタブの `get_normalized_outline` から取得する。
  同じ Plan で既存表の複数セルを編集する場合も元の fingerprint を使う。
  表内の結合セル・ネスト表・テキスト以外の要素、同一 fingerprint の複数表は拒否する。
- `insert_text`: 単一textRun段落内の `match`（省略時は段落全文）の直前/直後へ単一行 `text` を挿入。
- `delete_paragraphs` / `replace_paragraphs`: `anchor` から `last` までの段落ブロック。
- `delete_table`: `{"kind":"table","fingerprint":"…"}` で既存の本文の表を丸ごと削除する。
  前後の段落は削除範囲に含めない。
- `delete_image_paragraph`: `{"kind":"image","object_id":"…"}` で、単独のインライン画像と
  改行だけの本文段落を削除する。
- `delete_empty_paragraph`: `{"kind":"empty_paragraph","before":〈アンカー〉,"after":〈アンカー〉,"index":0}`。
  前後の非空要素が一意で、間に既存の通常の空段落だけが並ぶ区間から、1段落を削除する。
  区間に空段落が複数あるときは、区間内の0始まりの `index` が必須。
  いずれの削除も本文末尾は対象外。画像・空段落では表などの構造要素に直前する改行の削除も拒否する。
- `move_paragraphs`: `anchor/last/destination/position`。現在は非箇条書き・単一textRunの
  再現可能な書式のみ。mixed runs、特殊要素、末尾段落の削除・移動は拒否。
- `style_paragraph`: `paragraph_style/text_style/bullet`。箇条書きはフラットなDISC preset。
  `scoped` では書式と箇条書きの指定を承認済みの Plan から取り、範囲は最新文書の対象段落で解決する。
  両モードとも `bullet: true` は対象段落の箇条書きを解除してから作り直し、`bullet: false` は解除だけを行う。
  本文段落の `paragraph_style.pageBreakBefore`（boolean）で段落前の改ページを指定できる。
  表内・ヘッダー・フッターの段落は対象外。
- `insert_image`: `image_path/width_pt/height_pt`。ローカルPNG/JPEG、50MB未満・25MP以下。
- `insert_table`: `values`（矩形の文字列配列）、`column_widths_pt`、`header_rows/total_rows`、
  `header_color/total_color`。セル内改行も対応。`style_table_rows` で行指定の追加装飾が可能。

`paragraph_anchor(text, named_style_type=, within_heading=)`、画像objectId、表fingerprintで
一意照合する。同一見出しが複数ある文書ではセクションを指定する。新規単一要素への参照は
`{"operation_id":"news-chart"}`。`find_unique_paragraph`、`find_inline_object_after_heading`、
`get_normalized_outline` は検索・確認用。画像アンカーは独立したinline image段落に限定。
挿入先が表の開始位置になるplanは、段落・画像・表の挿入と段落移動のいずれも拒否する。
表の前の段落をanchorに `position="before"` を指定し、変更後の位置を確認する。自動補正はしない。
最終段落の後ろへの挿入は未対応なので末尾空段落の前を指定する。
結合セル、ネスト表、suggestions、脚注、数式、smart chip、コメント等の移動・編集は対象外。

新規・置換段落と新規セル内容の文字書式は「未指定をリセット、指定を適用」。
bold/italic/underline/strikethrough、fontSize、foregroundColor/backgroundColor、link、
weightedFontFamily、smallCaps、baselineOffsetを改行・空段落を含めてリセット対象とする。
段落移動は同じリセット後に移動元の書式を適用する。既存の `style_paragraph` /
`style_table_rows` は指定フィールドのみ更新し、他の書式を維持する。
新規・移動内容のreadbackでは、期待集合にない文字書式キーが残れば不一致とする
（未設定、または真偽値フィールドの既定falseは許容）。継承される文書既定スタイルの
固定値を仮定する検証ではない。未リリース版で作った旧planは再生成・再確認する。
CLIの `validation_failed` は安全な `DocsEditError` の `message` を返す。
その他のAPI例外メッセージは出力しない。

Receipt (`docs-mutation-receipt/v1`) はplan_digest、target、revision、段階とoperationごとの
結果、生成objectId、一時画像ID・cleanup状態を保持。write_statusは
`not_started/unknown/rejected/partial/acknowledged`。検証だけでReceiptがなければ `not_observed`。
部分成功や結果不明の自動再開・再適用・rollbackはない。各batchは `requiredRevisionId` 固定、
再取得revisionが返却revisionと一致しなければ次段へ進まない。

検証は本文構造、指定書式、箇条書き、表値・列幅・セル装飾、画像ID/位置/サイズ、
対象外本文・他タブ・文書スタイルを比較する。寸法許容差は0.05pt。
RGBは実APIの8bit丸めを考慮し、各成分の許容差を0.5/255 + 1e-6とする。
明示した文字書式がreadbackで省略される場合は対象タブのnamed styleの実値で照合し、
固定フォント等を仮定しない。改行にはlinkを設定できないため改行のみ期待linkを除外する。
未指定のrun書式の残留検査は維持する。段落移動では `direction` も保持する。
画像の視覚的な正しさ、改ページ、業務値の正確さ、コメント関係の維持を保証するものではない。
`verified` は構造検証、`ok` は構造検証と既知のcleanup成功。通常ログには本文を出さない。
全体構造不一致ならoperation結果も保守的に未検証とする。

画像ステージングは `DriveImageStager.from_oauth_file(token, expected_email=, folder_id=, allow_public=True)`。
Docsと別途 `drive.file + userinfo.email` の承認済みユーザーOAuthが必要。指定folderへ新規コピーを
作成し、一時的なanyone-readerを付け、試行後にコピーを削除する。元ファイル権限は変更しない。
`drive.file` はユーザーの全フォルダへのアクセス権ではない。既存folderは同じOAuthアプリへ
Google Picker等で許可しておく。URL/IDの指定だけでは許可されず、404になり得る。
Googleの[desktop Picker手順](https://developers.google.com/workspace/drive/picker/guides/desktop-mobile-picker)
では `drive.file` 単独で `trigger_onepick=true`、`allow_folder_selection=true`、
`file_ids=<folder_id>` を指定して選択できる。本人確認用scopeを持つ画像tokenとは別の
選択フローにし、既存tokenを上書きしない。Drive全体のscopeへ自動拡大しない。
upload結果不明はfileIdが分からない場合もある。Receiptのplan_digest/operation_idとDrive上の
appPropertiesを管理者が確認する。cleanup失敗は `ok=false`。共有ポリシーにより公開不可なら停止。

### Service audit logs

[Service Guard](service-guard.md) records one JSON object per line, including
`service` and `operation`. The default path is
`~/.local/state/megaton/<service>-audit.jsonl`. Set `MEGATON_AUDIT_DIR` to
choose another private directory. `MEGATON_<SERVICE>_AUDIT_LOG` takes precedence
and selects a file. Service names match `[a-z][a-z0-9_-]*`. Uppercase the
name and replace hyphens with underscores for the environment variable.
Only `MEGATON_<SERVICE>_AUDIT_LOG=off` disables logging for that service.
When the shared directory is selected, `MEGATON_AUDIT_DIR=off` is invalid.
That setting or a blank selected path makes `audit_path` raise `ValueError`.
The pre-write log then raises `AuditError` and blocks the
write. Result logging warns on stderr. Neither falls back to the working directory.

Service Guard trims and lowercases effect tags and allows only `create`,
`update` and `label`. `run_write` takes a shallow copy of `details` for both
records. The required `readback` callback receives the write result and must
return a nonempty, truthy confirmation. Exceptions and all falsy values, including
`None`, `False`, `{}`, `[]`, `0` and `""`, raise `ReadbackFailed`. Truthy results
pass through unchanged. Pass `service_guard.NO_READBACK` only for adapters
that perform their own verification. Both `WriteOutcomeUnknown` and
`ReadbackFailed` expose the exception type without displaying the private
`original` exception in ordinary tracebacks.

### Personal Calendar and Drive

- [Calendar](calendar.md) — `python -m megaton_lib.calendar_events` で予定と空き時間を取得し、本人だけの非公開予定を作成・更新する。
- [Drive](drive.md) — `python -m megaton_lib.drive_files` で検索・取得、権限の件数と本人だけが所有するかの確認、非共有ファイルの作成・更新を行う。

どちらも `--account` で本人を照合し、書き込みは下見が既定。`--apply` で一度だけ実行し、読み戻して確認する。

### Gmail Draft Helpers

`megaton_lib.gmail_client` は Gmail API の薄い共通 wrapper。

| API | 説明 |
|---|---|
| `SCOPES_DRAFT` | Gmail draft 作成用 scope。`gmail.compose` のみ |
| `authorize(client_secrets_path, token_path, scopes, expected_email=None)` | desktop OAuth を実行し、token JSON を `0600` で保存。保存済み token の refresh が拒否された（取り消し・期限切れ）ときは認可をやり直す |
| `credentials_from_authorized_user_info(token_info, scopes)` | GitHub Actions secrets などの token JSON 文字列から認証情報を読み込み refresh |
| `credentials_from_authorized_user_file(token_path, scopes)` | token JSON file から認証情報を読み込み refresh |
| `parse_email_list(value)` | comma / semicolon / newline 区切りの宛先文字列を list 化 |
| `GmailClient.create_draft(sender=, to=, subject=, body_text=, cc=None, bcc=None)` | Gmail draft を作成。Bcc は Gmail が送信するまで draft MIME に保持される |

#### Gmail の認証と下書き操作

通常メールの検索・取得、下書き操作、選択したメールのラベル変更を扱う。送信・自動返信・監視は提供しない。
認証は authorized-user OAuth のみ。サービスアカウント/ADC は拒否する。
`SCOPES_REPLY` は `gmail.readonly` + `gmail.compose`。`reply` と `forward` に必要。
`create/update` は `SCOPES_DRAFT` (gmail.compose)、`search/message/thread/attachment` は
`SCOPES_DETECT` (gmail.readonly) が必要。`drafts/get/verify` は Gmail v1 の
`users.drafts.list` と `users.drafts.get` の定義に従い gmail.readonly または
gmail.compose を受け付ける。scope 情報のない旧 token では drafts は readonly、
get/verify は従来の compose を指定する。既に付与されたscopeをこの選択で取り消すわけではない。
token JSONにscopeが記録されている場合、必要な操作のscopeを満たすか確認し、記録された
scopeのままrefreshする。既存の`gmail.modify`（または`https://mail.google.com/`）は
readonly/composeを包含するものとして扱う。権限不足はrefresh前に停止し、refresh応答に
granted scopesがある場合も検証する。scope情報のない旧tokenは `label` の場合は拒否し、既存操作では従来通り要求scopeで読み込む。
tokenの書き戻し・自動再認可はしない。
compose 自体は送信可能な
OAuth scope であり、「下書き専用」は実装の制限であってトークンの権限制限ではない。

| API | 契約 |
|---|---|
| `load_draft_credentials_from_env(env_prefix="", scopes=None)` | 明示した token JSON/path のみ。既定scopeは既存のcompose。環境変数は下表と共通 |
| `client.assert_account(expected_email)` | `users.getProfile` の実メールアドレスと照合。不一致は停止 |
| `GmailDraftContent.new(sender=, to=, subject=, body_text=None, body_html=None, cc=None, bcc=None, attachments=None)` | 書き込みのない新規MIME組み立て |
| `client.prepare_reply(message_id, expected_email=, body_text=None, body_html=None, quote=False, quote_locale="ja", reply_all=True, self_aliases=(), attachments=None)` | `GmailDraftContent` を返す。元メール取得のみ。既定は全員返信 |
| `client.prepare_forward(message_id, expected_email=, to=, body_text=None, body_html=None, attachments=None, include_attachments=True)` | 転送用の新規下書きの MIME を返す |
| `client.list_labels()` | 既存ラベルの id、name、type |
| `client.change_labels(expected_email=, message_id=None, thread_id=None, add=(), remove=(), archive=False, unarchive=False, apply=False)` | 1 件の変更計画。apply 時は変更と再取得検証 |
| `client.create_reply_draft(message_id, expected_email=, **reply_options)` | 作成と再取得検証。構造化結果を返す |
| `client.get_draft(draft_id)` | `DRAFT` ラベルを確認して `GmailDraft(id, message_id, content, fingerprint)` を返す。content.message は本文を含むMIME |
| `content.updated(body_text=None, body_html=None, to=None, cc=None, bcc=None, subject=None, attachments=None)` | コピーを編集。Noneは保持、空listはクリア。body_htmlは既存HTML本文を置換しplain本文を再生成 |
| `client.save_draft(content, expected_email=, draft_id=None, expected_fingerprint=None)` | 新規作成/更新と再取得検証。Fromは実アカウントと一致必須 |
| `client.update_draft(draft_id, expected_email=, expected_fingerprint=, **changes)` | 取得・変更検知・更新・検証をまとめて実行 |
| `client.verify_draft(draft_id, expected=content)` | MIMEから計算した期待値と再取得結果を比較 |
| `client.verify_draft_summary(draft, expected=json_result)` | 保存したCLI結果の完全なcontent summaryと比較 |

`message_id` は Gmail内部ID。`In-Reply-To` は元メールのRFC `Message-ID`。
`threadId` を維持し、Referencesに元の祖先と親を設定する。reply は元の件名の先頭に
`Re: ` を付ける。`Re:` で始まる場合は大文字・小文字や半角・全角のコロンを問わずそのまま使う。
`Fwd:` や `Fw:` には `Re: ` を付ける。reply に `--subject` はなく、update で接頭辞を追加することもない。不正/曖昧な返信
ヘッダーは拒否。返信先はReply-To優先。全員返信は元To/CCを加え、自分・明示した
自己エイリアスを除外、To→CC→BCCの順で重複除外する。Bcc、元添付、本文引用は
自動継承しない。自分が送ったメールへの返信は拒否し、受信メールの選択を求める。
アドレスのドット除去やplus-address同一視、未知の自己エイリアス推定は行わない。
RFC宛先groupに対応し、`undisclosed-recipients:;`のような空groupは宛先ゼロとして扱う。
不正な空mailbox (`<>`など) は拒否する。保存時はTo/CC/BCCのいずれかに実宛先が必須で、
BCC-onlyの下書きも取得・検証・更新できる。

添付形式は既存と同じ `(filename, bytes, mime_type)` のlist。更新で明示すると通常添付を
置換し、Content-ID付きinline partは保持する。本文は未指定ならHTMLを含め保持。
`body_text` / `--body-file`は従来どおり単一plain-text本文だけを更新する。
既存HTML下書きは`body_html` / `--body-html-file`で**完全な差し替えHTML**を明示する。
両本文引数は排他。HTMLからplain本文を生成し、既存plain本文がなければ
multipart/alternativeを追加する。HTMLをplainへflattenして削除することはない。
本文はHTML 1個・plain最大1個に限定し、両者がある場合は同じmultipart/alternativeに属する必要がある。
署名文や引用履歴を残す場合は差し替えHTMLにも含める（自動継ぎ足しはしない）。
本文だけの更新では宛先ヘッダー、件名、返信情報、通常添付、CID画像の内容・識別子を保持する。
既存の埋め込みCID参照の削除や未解決CIDの追加は拒否する。
HTML→plainはBeautifulSoup (`google` / `local` extra、beautifulsoup4>=4.12)を使い、
段落・改行・画像alt・リンク先をテキストへ投影する。script/style/headはplain側から除外する。
HTMLは実行・外部取得・サニタイズしない。CSSによる見た目までの一致は保証しない。
読み戻しでは両本文のハッシュ、返信情報、宛先、添付、CID情報を照合する。
署名・暗号化・埋め込みメール等の複雑なMIME更新は拒否する。
fingerprintは取得後の変更検知であり、Gmail UIとの同時編集を原子的に防ぐロックではない。

CLI: `python -m megaton_lib.gmail_draft {create,reply,get,update,verify,search,message,thread,attachment,drafts,forward,label,labels} --help`

- `create/reply/update/forward/label`: 既定preview。`--apply`時だけ書く。APIの読み取りやtoken refreshはpreviewでも発生する。
- 共通: `--account <alias|email>`で既存ストアtokenと本人確認メールを指定できる。account指定時はtokenの環境変数よりストアを優先する。`--expected-email` / `GMAIL_DRAFT_EXPECTED_EMAIL`はストアのメールより優先する。account未指定時は従来のtoken環境変数と本人確認メールが必須。`--format json|text` (既定json)。
- `reply`: `--message-id` と本文が必須。既定は全員返信（元To/CCを継承、自分と重複を除外）。`--reply-all` は明示指定として維持。`--sender-only` でReply-To（なければFrom）のみに返信し、元To/CCは継承しない。両フラグは排他。`--self-alias`, `--attach` に対応。Pythonでも `reply_all=False` で送信者のみを選択できる。
- `create`: `--to`, `--subject` と本文が必須。`--cc`, `--bcc`, `--attach` に対応。
- `update`: `--draft-id`, `--expected-fingerprint` 必須。`--attach`は置換、`--clear-attachments`は削除。
  排他的な`--body-file` / `--body-html-file`、`--to`, `--cc`, `--bcc`, `--clear-cc`, `--clear-bcc`に対応。thread所属の件名変更は拒否。
- `get`: `--draft-id` 必須。`--body-output`で本文を明示exportできる。新規ファイルのみ、0600。既定はplain優先、HTMLのみならHTML本文を保存。`--body-format plain|html`で取得表現を限定でき、存在しなければ停止する。
- `verify`: `--draft-id`, `--expected-json` 必須。preview/get/作成/更新の保存JSONを期待値とする。

#### 本文・引用・転送

`python -m megaton_lib.gmail_draft` に次の引数を続ける。例はすべてプレビュー。

```bash
create --to reader@example.com --subject Report --body-html-file report.html
reply --message-id m1 --body-file reply.txt --quote --quote-locale ja
forward --message-id m1 --to reader@example.com --body-html-file note.html --no-attachments --attach report.pdf
```

- 本文は UTF-8 の `--body-file` と `--body-html-file` のどちらか一方。HTML から update と同じ方法で text/plain を作る。create と reply は本文必須。forward の添え書きは省略できる。
- reply の `--quote` は元の日時と From に続けて本文を引用する。日時行は `--quote-locale ja|en`（既定 ja）。plain では各行に `> ` を付け、HTML では `div.gmail_quote` 内の `blockquote.gmail_quote` に元の HTML またはエスケープした plain を入れる。返信に元の添付は付けない。
- 引用・転送では、元メールの HTML を許可した要素・属性だけで再構築する。スクリプト、スタイル、埋め込み要素、フォーム、イベント属性、危険な URL は除く。CID 画像は代替テキストに置き換える。
- `</head>` や `<body>` が省略されても本文を残す。元の表示文字が整形ですべて失われる場合は、元メールの text/plain を HTML 用にエスケープして使う。代替になる本文がなければ下書きの書き込み前に停止する。
- `multipart/related` の本文は `start` が指す Content-ID のパートから取得する。指定がない場合や一致するパートがない場合は先頭を使う。ほかのパートは HTML やテキストでも関連ファイルとして扱い、転送時に `--no-attachments` を付けると除外する。
- 外部画像の HTTP / HTTPS 参照は残す。CLI は画像を取得しないが、下書きを開いたときに外部へ通信する場合がある。
- reply の `--quote` と forward は、`multipart/mixed` の本文を元の順に引用する。`multipart/alternative` の plain と HTML は同じ本文の形式違いとして扱い、ファイル名付きのパートや添付指定されたパートは本文に含めない。同じ形式が1組の alternative 内で重複するなど、本文の区切りを確定できない構成では `GmailValidationError` で止まり、下書きを作らない。
- forward は `--message-id` と新しい `--to` が必須。返信用ヘッダーやスレッド ID を付けず、既存の Fwd: を重ねない。転送見出しに元の From、Date、Subject、To、Cc と本文を含むため、転送先への開示範囲を確認する。元のファイルとインライン画像は通常添付として引き継ぐ。`--no-attachments` で元の添付を外せる。`--attach` で指定した追加分は残る。複合 MIME の添付など安全に複製できないものは停止する。
- create、reply、update、forward は `--expect-signature` のいずれかの文字列を、引用を除く末尾の空行以外の 5 行で探す。指定がなければ `MEGATON_GMAIL_SIGNATURE` を使う。結果の `signature_check` は両方未設定なら `not_configured`（確認なし）、見つかれば `ok`、見つからなければ `missing`。`missing` の場合だけ `warnings` に `expected_signature_missing` を返し、処理は続ける。既存本文の引用判定には Gmail の引用クラス、blockquote、行頭の引用記号や見出しを使う。

#### Gmail のラベル

```bash
labels
label --message-id m1 --add Review --star --read
label --thread-id t1 --remove Label_1 --archive
```

- `labels` は `items` に名前・ID・種別を返す。Gmail v1 の `users.labels.list` は gmail.labels でも使えるが、本人照合の `users.getProfile` も必要なため CLI は gmail.metadata、gmail.readonly、gmail.modify または既存のフルアクセスを受け付ける。
- `label` はプレビューも含め `gmail.modify` が必要。Gmail v1 の `users.messages.modify` と `users.threads.modify` はこの権限または既存の `https://mail.google.com/` に限られる。gmail.labels、gmail.readonly、gmail.compose の組み合わせでは変更できない。権限が不足しても再同意や追加は行わない。
- 対象は `--message-id` か `--thread-id` の一方。`--add` / `--remove` は繰り返し可能。既存ユーザーラベルの名前または ID と STARRED、UNREAD、IMPORTANT に限る。未登録・曖昧な指定・追加と解除の競合は拒否する。ラベルは作成しない。
- `--star` / `--unstar` は STARRED の追加・解除、`--read` / `--unread` は UNREAD の解除・追加。INBOX は `--archive` / `--unarchive` による解除・追加のみ。TRASH、SPAM、DRAFT、SENT など、ほかのシステムラベルは変更不可。
- `before` はメッセージ別の現在値、`add` / `remove` は要求した ID、`changes` は元の状態との差分。`--apply` は一度だけ変更し、`after` を取得して全メッセージを検証する。対象構成や指定外のラベルが変わった場合も検証失敗とする。`label_differences` にメッセージごとに予定外の追加（`added`）と解除（`removed`）のラベル名を返す。結果不明や検証失敗では再実行せず現状を確認する。
- `undo_commands` は変更前の状態に戻すためのメッセージ別プレビュー。すでに希望の状態だったラベルは含めない。現在の状態と差分を確認してから必要なコマンドにだけ `--apply` を付ける。同時編集を防ぐロックはない。

#### Gmail の検索と取得

`python -m megaton_lib.gmail_draft` の後に次の引数を指定する。認証は上記の共通設定を使う。

| 引数の例 | 結果 |
|---|---|
| `search --query "from:author@example.com" --by message --max 20` | `items` に id、message_id、thread_id、date、from、to、subject、labels、has_attachments。本文の抜粋は `--snippet` 指定時だけ。悪意のある内容も含み得るため取り扱いに注意する |
| `message --message-id m1 --body-output body.txt --body-format plain` | From、To、Cc、Date、Subject、RFC Message-ID（`rfc_message_id`）、ラベル、添付一覧、本文の有無と長さ |
| `thread --thread-id t1 --body-output-dir bodies` | `items` に message と同じ要約。指定時だけ新規ディレクトリ（0700）内に連番で本文を保存。本文のない行は保存を省略 |
| `attachment --message-id m1 --part-id 0.1 --output report.pdf` | 保存したバイト数 `size` と `sha256`。同名など一意に選べない場合は添付一覧を返して停止 |
| `drafts --query "subject:report" --max 10` | `items` に draft_id、message_id、thread_id、subject、to、cc、updated_at。検索式は省略可。更新時刻には Gmail が返す `internalDate`（ミリ秒）を使用し、編集時刻との一致は保証しない。draft_id で get した最新の fingerprint を update に渡す |

search と drafts は 1 ページずつ取得する。`--max` は 1〜100（既定 20）。
`next_page_token` があれば同じ条件に `--page-token` を追加する。search の `--by thread` は
スレッド ID を id に使い、末尾のメッセージから日時・ヘッダー・抜粋を、全メッセージからラベルと添付有無を取得する。
一覧の各結果について詳細取得の API 呼び出しが発生する。

新しい取得コマンドのヘッダーは Gmail が返した文字列。message と thread の添付一覧には
`filename`、`mime_type`、`size`、`part_id`、`index`、`attachment_id` を返す。
attachment の選択方法は次のうち 1 つだけ指定する。

- `--part-id 0.1`（推奨）は同じメッセージ内で呼び出しをまたいで使える Gmail の `partId`。
- `--index 0` は各メッセージの添付一覧の先頭を 0 とした順番。`--filename report.pdf` はファイル名の完全一致で選ぶ。
- `--attachment-id` は互換用。`attachment_id` は取得ごとに変わることがあるため、同じ呼び出しの中でしか使えない。

選択したパートの取得には今回の `attachmentId` を使う。データが直接入っている添付は
`attachment_id` が null でも、ほかの 3 通りで保存できる。保存先に添付名を使わない。
`has_body` と `body_length` は添付を除いた
plain/html パートの有無と Gmail が報告した合計バイト数。`body_parts` に形式別のサイズを返す。
引用・転送と message、thread、get の本文保存には、ファイル名がなく Content-Disposition が未指定または inline の text/plain・text/html だけを使う。ファイル名付きの inline テキストは添付として扱う。
本文は既定では保存せず、端末にも出さない。message は `--body-output`、thread は
`--body-output-dir` 指定時に plain 優先で HTML にフォールバックする。message は
`--body-format plain|html` で形式を限定できる。本文・添付の保存はすべて新規ファイル（0600）限定。
message と thread は Gmail が返した本文のバイト列をそのまま保存する。HTML 内の charset 宣言は書き換えない。
HTML は未加工のため、信頼できない内容として扱う。

パートのバイト数が Gmail の `body.size` と一致すれば、文字コードを検査せずに保存する。
サイズが異なる場合に保存できるのは、本文として選んだ `attachmentId` のないパートが
UTF-8 として読める場合だけ。宣言された文字コードに戻したバイト数で照合する。
Shift_JIS は CP932 でも照合する。ISO-2022-JP と EUC-JP は、宣言どおりに符号化できない文字のうち
CP932 でちょうど2バイトの文字だけを JIS X 0208 の文字に置き換え、文全体を再符号化してサイズを照合する。
これは丸数字などを含む本文向けのサイズ照合で、半角カナなど他の差は扱わない。保存する本文は変換しない。
一致しない場合や文字コードが不明・変換不能な場合は、元のバイト列を保存して
そのメールの `warnings` に `body_size_unverified` を追加する。
UTF-8 として読めなければ保存に失敗する。`attachment` ではテキストを含むすべての添付でサイズの一致が必要。

`thread --body-output-dir` は途中で保存に失敗しても後続の本文を保存し、元の連番を維持する。
失敗した行は `body_output: null` と `errors` にエラーの種類だけを返す。
全体の結果は `ok: false`、`exit_code: 1` となり、`failed_message_ids` に失敗したメールの ID を列挙する。
本文がないメールは失敗に数えない。
認証の更新に失敗した後は、追加取得が必要な本文を `RefreshError` として記録し、
取得済みのインライン本文は引き続き保存する。

全コマンドの結果と一覧の各行に `thread_url`、`message_url` と `url`（スレッド優先）を追加。
Gmail の `#all/<ID>` を使用し、下書き編集画面を直接開く保証はない。
下書きの結果と drafts の各行には `draft_url_unverified`（`https://mail.google.com/mail/u/0/#drafts?compose=<下書きの message.id>`）も返す。この形式は実際の Gmail では未確認で、対象の下書きを開ける保証はない。
作成前のプレビューなど ID がない場合は null。`--url-authuser` を明示した場合だけ URL にアカウントを含める。

#### Gmail CLI の監査ログ

既定は `~/.local/state/megaton/gmail-audit.jsonl`。`MEGATON_GMAIL_AUDIT_LOG` は共通の `MEGATON_AUDIT_DIR` より優先する。
各行に `service="gmail"` を記録する。専用ディレクトリ（0700）とファイル（0600）を使用し、
既存の公開範囲が広い場合は拒否する。追記は O_APPEND と排他ロックを使用する。
日時、ホスト、呼び出し元（`MEGATON_CALLER` または cwd）、操作、アカウント、apply、
各 ID、件名、宛先、検索式、結果、例外型、件数を記録する。一覧は行ごとのメタデータも含む。
`hostname` は `MEGATON_MACHINE` を優先する。未設定の macOS では `/usr/sbin/scutil --get` で
`LocalHostName`、`ComputerName` の順に確認する（各 1 秒まで、結果はプロセス内でキャッシュ）。
どちらも取得できない場合と macOS 以外では `socket.gethostname()` を使う。
返信・転送は元メッセージ ID、label は追加・解除する ID とメッセージ別の差分、適用・検証状態も記録する。本文・引用・抜粋・添付データ・トークンは記録しない。ログ自体は機密として保管する。

`--apply` は書き込み前に `phase=before_write` を同期保存できなければ停止する。
この行の ok は事前記録の成功だけを示す。全操作の終了時に `phase=result` を追記する。
読み取りや終了時の記録失敗は標準エラーに警告し、結果を保持する。書き込みを自動再試行しない。

#### 下書きの出力

JSON契約 `schema_version="gmail-draft/v1"`:
`ok`, `exit_code`, `action`, `applied`, `verified`, `account`, `draft_id`, `message_id`,
`thread_id`, `fingerprint`, `sender`, `to`, `cc`, `bcc`, `subject`, `in_reply_to`,
`references`, `attachments`, `body_parts`, `errors`。取得できない欄はnull/空値であり、
空の実データが確認されたことを意味しない。宛先は小文字のaddr-spec、本文はハッシュのみ。
添付はfilename/mime_type/size/sha256/content_id/disposition。本文・token・添付実体は出力しない。
`body_parts`にはmime_type/sha256に加え、存在する場合だけcontent_id/content_locationを含む。
HTML編集前は最新のget/previewを使う。旧版の保存summaryではCID欄が欠けて検証不一致となる場合がある。
結果JSON自体も宛先や件名を含む機密資料として扱う。

`applied=false`は未書き込み、`true`は書き込み成功、`null`は書き込み結果不明。
preview/getは`verified=false`。作成後検証失敗でもIDを保持し、再作成しない。
`drafts.get` の成功だけでは下書きの存在を保証しない。`get_draft` は `DRAFT` がない場合
（ラベル未取得を含む）や `SENT` / `TRASH` がある場合に `GmailDraftStateError` を送出する。
CLIと保存後readbackでは `errors=["draft_not_active"]`、`verified=false`、exit 1 とし、
`draft_id`・`message_id`・追加の `label_ids` に観測値を残す。空の `label_ids` は
未取得の場合もあり、送信済みとは断定しない。更新前にも同じ検査を行う。
検査は取得時点の状態であり、直後の送信を防ぐロックではない。
`verify_draft_summary` は取得済みスナップショットの比較のみ。現在の状態の検証は
`verify_draft` またはCLI `verify` で再取得する。
下書きの作成・更新とメッセージ・スレッドのラベル変更は、認証後に送信する HTTP リクエストを 1 回に制限する。
書き込み専用の通信処理で httplib2 の切断時再送、リダイレクト、認証エラー後の再送を抑止し、googleapiclient の `num_retries=0` を指定する。読み取りの再試行設定は変えない。
応答が届かなかった場合でも作成済みの可能性がある。`applied=null` なら `drafts` で作成状況を確認し、更新は `get`、ラベル変更は対象の現状を確認してから再操作を判断する。
exit 0=要求した処理成功、1=処理/検証失敗、
2=argparse引数エラー（JSON契約の対象外）。`verified=true`は送信や受信者への配送を意味しない。
既存`create_draft()`は返却互換のため生のGmail応答のままで、自動再取得検証はしない。
このAPIもFromとOAuthアカウントを照合するため、送信元エイリアスは未対応。

公式仕様: [thread条件](https://developers.google.com/workspace/gmail/api/guides/threads)、
[draft置換](https://developers.google.com/workspace/gmail/api/guides/drafts)、
[OAuth scopes](https://developers.google.com/workspace/gmail/api/auth/scopes)。

`megaton_lib.report_gmail_draft` はレポート実行 summary から Gmail draft を作る共通 helper。
GitHub Actions の notebook 成功後 step から呼ぶ用途を想定する。

Module CLI:

```bash
python -m megaton_lib.report_gmail_draft \
  --summary-path "$MEGATON_RUN_SUMMARY_PATH" \
  --env-prefix DEI
```

Required environment:

| Env | 説明 |
|---|---|
| `GMAIL_DRAFT_TOKEN_JSON` or `{PREFIX}_GMAIL_DRAFT_TOKEN_JSON` | Gmail OAuth authorized-user token JSON |
| `GMAIL_DRAFT_TOKEN_PATH` or `{PREFIX}_GMAIL_DRAFT_TOKEN_PATH` | token JSON file path。ローカル実行向け |
| `GMAIL_DRAFT_SENDER` or `{PREFIX}_GMAIL_DRAFT_SENDER` | From address |
| `GMAIL_DRAFT_TO` or `{PREFIX}_GMAIL_DRAFT_TO` | To addresses |

Optional environment:

| Env | 説明 |
|---|---|
| `GMAIL_DRAFT_CC` / `GMAIL_DRAFT_BCC` | CC / BCC addresses |
| `GMAIL_DRAFT_EXPECTED_EMAIL` or `{PREFIX}_GMAIL_DRAFT_EXPECTED_EMAIL` | report helperの認証先照合。省略時はSENDERを使用。新しいgmail_draft CLIでは必須 |
| `{PREFIX}_GMAIL_DRAFT_SUBJECT` | Subject template |
| `{PREFIX}_GMAIL_DRAFT_BODY` | Body template |
| `{PREFIX}_GMAIL_DRAFT_REPORT_LABEL` | Default subject/body の report label |
| `{PREFIX}_GMAIL_DRAFT_REQUIRE_BOX_URL=true` | summary に Box shared URL が無い場合は draft 作成を失敗させる |

Template placeholders:

| Placeholder | 説明 |
|---|---|
| `{report_label}` | CLI/report env から渡した report label |
| `{period_label}` | summary `window.report_start` / `window.report_end` から作る期間表示 |
| `{sheet_url}` | summary entries の最初の `target_url` |
| `{run_url}` | GitHub Actions run URL |
| `{box_links}` | Box file label と shared URL の複数行 |
| `{box_urls}` | Box shared URL のみ |
| `{box_files}` | Box file labels のみ |

### Pending Verification CLI

Module entrypoint:

```bash
python scripts/check_pending_verifications.py ...
```

Use this when validation flows register Adobe Analytics follow-up checks and you need to inspect or complete the shared pending-task store.

Automatic checks keep `partial` and `incomplete` tasks pending and set `due_at` to
the next AA reflection time after each check. Use `--all` to see them immediately.
They appear in the default overdue list once the new deadline has passed.
The CLI shows the previous result and check count when both are available.
Manual completion by ID (`--complete`) closes the task for any result and preserves the count.

Saves replace the JSON file atomically. On systems with `fcntl`, additions and updates
lock the adjacent `<filename>.lock` file from read through replacement. Leave this file in place.

| Option | Description |
|---|---|
| `--file` | Pending task JSON path (default: `validation/pending_aa_verifications.json`) |
| `--all` | Show all pending tasks instead of overdue-only |
| `--complete <TASK_ID>` | Mark one task as completed |
| `--result` | Completion result label (default: `verified`) |
| `--notes` | Optional completion notes |
| `--add` | Add one pending task interactively or from flags |
| `--id` / `--description` / `--verification-file` | Core fields used with `--add` |
| `--verification-type` / `--aa-verifier` | Extra metadata for follow-up routing |
| `--expected key=value` | Repeatable expected-value metadata for `--add` |
| `--delay-minutes` | Fixed delay instead of next AA batch time |
| `--quiet`, `-q` | Suppress the “no overdue tasks” message |

Examples:

```bash
python scripts/check_pending_verifications.py --all
```

```bash
python scripts/check_pending_verifications.py --complete task-123 --result verified
```

### Job Management

#### Job States

| Status | Description |
|--------|-------------|
| `queued` | Submitted to queue |
| `running` | In progress |
| `canceled` | Canceled |
| `succeeded` | Done (result CSV in `artifact_path`) |
| `failed` | Failed (details in `error`) |

#### Storage

| Path | Contents |
|------|----------|
| `output/jobs/records/<job_id>.json` | Job metadata |
| `output/jobs/logs/<job_id>.log` | Execution log |
| `output/jobs/artifacts/<job_id>.csv` | Result CSV |

### Batch Execution

`--batch <path>` runs all JSON files in the directory in filename order, or one JSON file directly.
Each config runs independently; failures don't stop the rest.

```bash
python scripts/query.py --batch configs/weekly/ --json
```

```json
{
  "status": "ok",
  "total": 3, "succeeded": 2, "failed": 1, "skipped": 0,
  "results": [
    {"config": "01_gsc.json", "status": "ok", "row_count": 500},
    {"config": "02_ga4.json", "status": "ok", "row_count": 120},
    {"config": "03_bq.json", "status": "error", "error": "..."}
  ],
  "elapsed_sec": 12.34
}
```

---

## JSON Parameter Schema

- Schema file: `schemas/query-params.schema.json`
- `schema_version` required (currently `"1.0"`)
- Only keys allowed for the specified `source` (`additionalProperties: false`)
- Shared by Streamlit UI and CLI

### Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `schema_version` | string | ✓ | `"1.0"` |
| `source` | string | ✓ | `"ga4"`, `"gsc"`, `"aa"`, `"bigquery"` |
| `site` | string | - | Site alias defined in `configs/sites.local.json` / `configs/sites.json` (template: `configs/sites.example.json`) |
| `property_id` | string | GA4 | GA4 property ID |
| `site_url` | string | GSC | Search Console site URL |
| `company_id` | string | AA | Adobe global company ID |
| `org_id` | string | - | Adobe Org ID (optional override) |
| `rsid` | string | AA | Adobe report suite ID |
| `dimension` | string | AA | Adobe dimension (e.g. `daterangeday`) |
| `project_id` | string | BQ | GCP project ID |
| `sql` | string | BQ | SQL to execute |
| `date_range.start` | string | GA4/GSC/AA | Start date (YYYY-MM-DD or template) |
| `date_range.end` | string | GA4/GSC/AA | End date (YYYY-MM-DD or template) |
| `dimensions` | array | - | Dimension list |
| `metrics` | array | GA4/AA | Metric list |
| `segment` | string/array | - | Adobe segment ID(s) |
| `segment_definition` | object/array | - | Adobe inline segment definition(s) |
| `breakdown` | object/array | - | Adobe Reports API breakdown filter object(s) |
| `filter_d` | string | - | GA4 filter (`field==value` format) |
| `filter` | string | - | GSC filter (`dim:op:expr` format) |
| `page_to_path` | boolean | GSC | Convert GSC page URLs to paths before returning rows |
| `limit` | number | - | Row limit (max 100,000) |
| `allow_incomplete` | boolean | false | GA4/GSC only: explicitly accept truncated/unknown API pagination; retains evidence and warns |
| `column_types` | object | - | Table display hints (`date`, `int`, `float`, `currency`, `percent`, `text`) |
| `pipeline` | object | - | Post-fetch pipeline (see below) |
| `save` | object | - | Save destination (see below) |

`site` is resolved by CLI before validation.
- `source: "ga4"`: `site` -> `property_id`
- `source: "gsc"`: `site` -> `site_url`
- `source: "aa"`: `site` -> `rsid` / `company_id` (if configured in `configs/sites*.json`)
- If `property_id` / `site_url` is already set, it takes precedence over `site`.
- Alias file precedence: `configs/sites.example.json` < `configs/sites.json` < `configs/sites.local.json`

### Examples

**GA4:**
```json
{
  "schema_version": "1.0",
  "source": "ga4",
  "property_id": "123456789",
  "date_range": {"start": "2026-01-28", "end": "2026-02-03"},
  "dimensions": ["date"],
  "metrics": ["sessions", "activeUsers"],
  "filter_d": "sessionDefaultChannelGroup==Organic Search",
  "limit": 1000
}
```

**GA4 (with alias):**
```json
{
  "schema_version": "1.0",
  "source": "ga4",
  "site": "corp",
  "date_range": {"start": "today-7d", "end": "today"},
  "dimensions": ["date"],
  "metrics": ["sessions", "activeUsers"],
  "limit": 1000
}
```

**GSC:**
```json
{
  "schema_version": "1.0",
  "source": "gsc",
  "site_url": "https://www.example.com/",
  "date_range": {"start": "2026-01-21", "end": "2026-02-03"},
  "dimensions": ["query"],
  "filter": "query:contains:keyword",
  "limit": 1000
}
```

**Adobe Analytics (AA):**
```json
{
  "schema_version": "1.0",
  "source": "aa",
  "company_id": "example-commerce1",
  "rsid": "example-commerce-all",
  "date_range": {"start": "2026-02-17", "end": "2026-02-17"},
  "dimension": "daterangeday",
  "metrics": ["revenue", "orders"],
  "segment": ["s1234567890"],
  "limit": 50000
}
```

**Adobe Analytics (AA, inline segment + breakdown):**
```json
{
  "schema_version": "1.0",
  "source": "aa",
  "company_id": "example-commerce1",
  "rsid": "example-commerce-all",
  "date_range": {"start": "2026-03-01", "end": "2026-03-03"},
  "dimension": "lasttouchchannel",
  "metrics": ["visits"],
  "segment_definition": {
    "func": "segment",
    "version": [1, 0, 0],
    "container": {
      "func": "container",
      "context": "hits",
      "pred": {
        "func": "container",
        "context": "hits",
        "pred": {
          "str": "Direct",
          "val": {"func": "attr", "name": "variables/lasttouchchannel"},
          "description": "ラストタッチチャネル",
          "func": "streq"
        }
      }
    }
  },
  "breakdown": {
    "dimension": "variables/geocountry",
    "itemId": "4007560033"
  },
  "limit": 10
}
```

**BigQuery:**
```json
{
  "schema_version": "1.0",
  "source": "bigquery",
  "project_id": "my-gcp-project",
  "sql": "SELECT event_date, COUNT(*) as cnt FROM `project.dataset.events_*` GROUP BY 1"
}
```

### Spike Investigation Template (GA4)

Use this when investigating a short traffic spike by page and channel.

```json
{
  "schema_version": "1.0",
  "source": "ga4",
  "site": "corp",
  "date_range": {"start": "2026-01-01", "end": "2026-01-12"},
  "dimensions": ["date", "landingPage", "sessionDefaultChannelGroup"],
  "metrics": ["sessions", "activeUsers"],
  "filter_d": "landingPage=@/jp/company/",
  "limit": 50000,
  "pipeline": {"sort": "date ASC"}
}
```

Then compare:
- baseline window (example: `2026-01-01` to `2026-01-05`)
- spike window (example: `2026-01-06` to `2026-01-08`)
- delta metrics by `landingPage`, `sessionDefaultChannelGroup`, and their combination

Note: delta computation is not a built-in one-shot CLI feature. Export rows (`--output`) and compute comparisons in pandas / notebook / BI tool.

### Filter Syntax

**GA4** (`filter_d`): `field==value` format, semicolon-separated for multiple

```
"filter_d": "sessionDefaultChannelGroup==Organic Search;country==Japan"
```

**GSC** (`filter`): `dimension:operator:expression` format, semicolon-separated

```
"filter": "query:contains:keyword;page:includingRegex:/blog/"
```

GSC operators: `contains`, `notContains`, `equals`, `notEquals`, `includingRegex`, `excludingRegex`

Set `"page_to_path": true` for GSC params when callers need page URLs converted
to paths during fetch. The default remains `false`.

### Pipeline Field

Post-fetch processing. Available for all sources.

| Field | Type | Description |
|-------|------|-------------|
| `pipeline.transform` | string | Column transform (`col:func`) |
| `pipeline.where` | string | Row filter (pandas query) |
| `pipeline.sort` | string | Sort (`col DESC,col2 ASC`) |
| `pipeline.columns` | string | Column selection |
| `pipeline.group_by` | string | Group columns |
| `pipeline.aggregate` | string | Aggregation (`sum:clicks,mean:ctr`) |
| `pipeline.head` | integer | First N rows |

```json
{
  "schema_version": "1.0",
  "source": "gsc",
  "site_url": "https://www.example.com/",
  "date_range": {"start": "2026-01-21", "end": "2026-02-03"},
  "dimensions": ["query", "page"],
  "limit": 25000,
  "pipeline": {
    "transform": "page:url_decode,page:strip_qs,page:path_only",
    "where": "clicks > 10",
    "group_by": "page",
    "aggregate": "sum:clicks,sum:impressions",
    "sort": "sum_clicks DESC",
    "head": 50
  }
}
```

### Save Field

Save destination for query results (post-pipeline). Available for all sources.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `save.to` | string | ✓ | `csv`, `sheets`, `bigquery` |
| `save.mode` | string | | `overwrite` (default), `append`, `upsert` |
| `save.path` | string | CSV | File path |
| `save.sheet_url` | string | Sheets | Spreadsheet URL |
| `save.sheet_name` | string | | Sheet name (default: `data`) |
| `save.project_id` | string | BQ | GCP project ID |
| `save.dataset` | string | BQ | Dataset ID |
| `save.table` | string | BQ | Table ID |
| `save.keys` | string[] | upsert | Upsert key columns |

| Mode | CSV | Sheets | BigQuery |
|------|-----|--------|----------|
| overwrite | ✓ | ✓ | ✓ |
| append | ✓ | ✓ | ✓ |
| upsert | - | ✓ | - |

### Date Templates

`date_range.start` / `date_range.end` accept template expressions resolved at validation time.

| Template | Meaning |
|----------|---------|
| `today` | Current date |
| `today-Nd` | N days ago (e.g., `today-7d`) |
| `today+Nd` | N days ahead (e.g., `today+3d`) |
| `month-start` | First day of current month |
| `month-end` | Last day of current month |
| `prev-month-start` | First day of previous month |
| `prev-month-end` | Last day of previous month |
| `week-start` | Monday of current week |
| `YYYY-MM-DD` | Absolute date (pass-through) |

---

## Date Utilities (`megaton_lib.date_utils`)

### Month Range Helpers

| Function | Returns |
|----------|---------|
| `month_ranges_for_year(year)` | List of `("YYYY-MM-01", "YYYY-MM-last")` for each month |
| `month_ranges_between(start, end)` | Per-month clamped `(start, end)` pairs inside the window |
| `months_between(start, end)` | `["YYYYMM", ...]` month keys in range |

### Timezone/Relative Month Helpers

| Function | Description |
|----------|-------------|
| `now_in_tz(tz="Asia/Tokyo")` | Current timezone-aware datetime |
| `resolve_timezone(name=None)` (in `megaton_lib.tz_utils`) | `ZoneInfo` for `name`, falling back to `Asia/Tokyo` on blank/unknown. Shared by `date_utils` and `date_template` |
| `previous_month_range(reference=None, tz="Asia/Tokyo")` | Previous month start/end (`YYYY-MM-DD`) |
| `month_start_months_ago(months_ago, reference=None, tz="Asia/Tokyo")` | Month start for N months ago |
| `previous_year_start(reference=None, tz="Asia/Tokyo")` | Jan 1 of previous year |
| `month_suffix_months_ago(months_ago, reference=None, tz="Asia/Tokyo", fmt="%Y.%m")` | Month label for N months ago |

### DataFrame Month Parsing/Filtering

| Function | Description |
|----------|-------------|
| `parse_year_month_series(series)` | Parse flexible month values (`202301`, `2023-01`, `2023/1`, `2023年1月`) into month-start datetime |
| `drop_current_month_rows(df, month_col, tz="Asia/Tokyo")` | Remove rows matching current month key (`YYYYMM`) |
| `select_recent_months(df, month_col, months=13)` | Keep recent N months from the max month in the column |

Notes:
- `drop_current_month_rows()` compares against `YYYYMM` string values. Normalize your month column first when source data is datetime, slash/dash strings, or numeric `YYYYMM`.
- For numeric/heterogeneous month columns, run `parse_year_month_series()` first, then filter on the parsed datetime column.

Example:

```python
import pandas as pd
from megaton_lib.date_utils import (
    parse_year_month_series,
    select_recent_months,
    drop_current_month_rows,
)

df = pd.DataFrame({"month_raw": [202401, "2024-02", "2024年3月"], "value": [10, 12, 9]})
df["month_dt"] = parse_year_month_series(df["month_raw"])
df = select_recent_months(df, month_col="month_dt", months=13)
df["month_ym"] = df["month_dt"].dt.strftime("%Y%m")
df = drop_current_month_rows(df, month_col="month_ym")
```

---

## Library Helper Modules

### Explicit Google Query Credentials

The package requires megaton>=2.6.0 for the machine-wide credential store.
`query_ga4_with_credentials(..., credentials_path=None, user_account=None,
quota_project=None, filter_d=None, limit=10000, allow_incomplete=False)` requires
exactly one of a service-account file or stored user alias/email.
`query_gsc(..., user_account=None, quota_project=None)` keeps automatic
service-account routing when no account is specified; a quota project requires
an explicit user account. Both user paths verify the selected identity and use
existing OAuth grants without interactive login or fallback. Required scopes
are `analytics.readonly` for GA4 and `webmasters.readonly` for GSC, plus
`userinfo.email` for identity verification.

Explicit-credential GA4 `filter_d` accepts `field==value`, `field!=value`, and
`field=~regex` (full regular-expression match), joined with `;` (AND).
The first field/operator pair determines the clause; operator-like text inside
the value is preserved. Literal semicolons inside values are not supported.
GSC uses the existing `filter`/`dimension_filter` contract instead.

Explicit GA4 results additionally carry `df.attrs["ga4_report_metadata"]` with
`subject_to_thresholding`, `data_loss_from_other_row`, `sampling` (sample counts),
and `time_zone`. Synchronous CLI `--output ... --json` exposes this as
`data.report_metadata` when present; it is distinct from pagination completeness.

### Query Completeness Contract

The GA4/GSC `limit` caps total raw fetched rows, not page size. Query functions
raise `QueryIncompleteError` by default unless core evidence says `complete`.
`allow_incomplete=True` explicitly permits `truncated` / `unknown`, with a warning.
This is separate from output/pipeline `head`, which does not change API coverage.

Core `QueryResult.completeness.to_dict()` and app DataFrame attribute
`megaton_query_completeness` contain:

- `status`: `complete`, `truncated`, or `unknown`.
- `fetched_rows`: raw API rows before filtering/path normalization/aggregation;
  null when the core cannot provide evidence.
- `row_limit`: the raw total cap; `limit_reached`: boolean or null if unavailable.
- `total_rows`: API-reported total when known (GA4), otherwise null (GSC).
- `discarded_rows`: malformed raw rows discarded during parsing.

GA4 exactly at its limit is complete when the reported total equals fetched rows;
a larger total proves truncation. GSC has no total: hitting the cap is unknown,
not proof of truncation or completeness. Page exhaustion below the cap proves
pagination completion only, not absence of provider-side privacy/coverage limits.
GSC grouping may shrink the final DataFrame below the cap without changing this
evidence. Missing/invalid core metadata is unknown, never inferred from output size.

Direct CLI failure uses `INCOMPLETE_QUERY_RESULT` with `details.completeness`.
Successful explicit opt-in returns evidence in `data.completeness`; Python workflow
results expose `.completeness`. AA and BigQuery keep their existing semantics.

### Todoist Task Handoffs (`megaton_lib.todoist_client`)

`TodoistClient(token, timeout=15, expected_user_id=None)` accepts a personal
token. `TodoistClient.from_env(...)` and `todoist_tasks` accept exactly one of
`TODOIST_TOKEN` and `TODOIST_TOKEN_FILE`. The `todoist_completion` functions
also use this selection when `token=` is omitted. An explicit string token
conflicts with a file setting in those functions.

`TodoistClient.from_token_file(path, refresh_margin=timedelta(minutes=5), clock=None, ...)`
reads an owner-only OAuth file (mode `0600`) in an owner-only directory
(mode `0700`). The optional clock returns an aware UTC datetime.
The client checks expiry under an exclusive lock before each read and
before the write audit entry and Receipt claim. A task POST uses that
prepared access token without refreshing again.
Only GET on HTTP 401 with error code 477 can retry once after refresh.
Task writes, code exchanges and refresh POSTs never retry. OAuth POSTs
use a dedicated session independent of the caller's API session.
`TodoistAuthError` derives from `TodoistError`.
`TodoistRefreshNotSent` derives from `TodoistAuthError`. It indicates a
refresh POST failed before transmission and the start marker was cleared.
Only `requests.exceptions.ConnectTimeout` and a plain `ConnectionError`
caused by urllib3 `NewConnectionError` (including `NameResolutionError`)
qualify. A later invocation may refresh with the original token. Unknown
causes, SSL and proxy errors, read timeouts and failed marker cleanup
require [refresh recovery](todoist.md#refresh-recovery). This exception
does not apply to the initial authorization code exchange.

Use [Todoist OAuth initialization and recovery](todoist.md#oauth-file).
`todoist_auth init` prints the authorization URL to stderr and a JSON
summary to stdout after verification. `status --token-file PATH` is offline
and reports `expires_at`, `has_refresh_token`, `refresh_started` and `scope`.
The private JSON uses `schema_version="todoist-oauth/v1"`, `access_token`,
optional `refresh_token`, `expires_at` (ISO UTC), `client_id`, `client_secret`
and `scope`. A retained `refresh_started_at` blocks further rotation even when
the old refresh token is present. Do not edit or copy this file.

`account()` returns only the user ID (the raw user API response can contain a
token and is never exposed). The optional `expected_user_id` rejects a different
account before task access. IDs are opaque strings, never converted to integers.

| API | Contract |
| --- | --- |
| `list_tasks(label=None, project_id=None)` | Active tasks, all cursor pages; invalid/repeated cursors fail rather than return partial results. |
| `list_projects()` | All pages of projects with `id`, `name`, `is_shared` and `is_inbox_project`. |
| `update_task(task_id, expected_fingerprint=..., content=None, description=None, priority=None, due_string=None, apply=False, receipt_path=None)` | Supply at least one field. Readback checks values and unchanged fields. For `due_string` it requires a nonempty, nonrecurring `due` matching the POST response. Recurring tasks cannot accept `due_string`. |
| `set_labels(task_id, expected_fingerprint=..., add=(), remove=(), apply=False, receipt_path=None)` | Replace labels with the reviewed list plus additions minus removals. Receipt retains `before.labels`. |
| `get_task(task_id)` | Explicit ID, validated `checked` boolean and `is_deleted=false`. Completed tasks may return 404 (documented) or 200 with `checked=true` (observed live); neither alone proves receipt completion. |
| `list_completed_tasks(since=..., until=..., project_id=None)` | Read-only completed-task history by completion time. `since`/`until` are timezone-aware datetimes; the range must be positive and at most 89 days (the endpoint allows about three months). Every item must have `completed_at` inside `[since, until)`. Use it as positive completion evidence; a missing active task proves nothing. |
| `find_unique_task(tasks, content_prefix=...)` | Boundary-aware prefix lookup; no match returns None, multiple matches raise `TodoistError`. Prefix policy belongs in the consumer. |
| `task_fingerprint(task)` | Content/state guard for reviewed completion; not an atomic lock against other clients. |
| `create_task(content=..., description="", priority=None, due_string=None, labels=None, project_id=None, parent_id=None, apply=False, receipt_path=None)` | Preview by default. No default deadline, priority, project or label. Explicit priority is the native API integer (1-4), passed unchanged, not translated from UI labels. |
| `complete_task(task_id, expected_fingerprint=None, expected_occurrence=None, apply=False, receipt_path=None)` | Explicit active task. Recurring tasks require the reviewed fingerprint and exact original `due.date` as `expected_occurrence`, with a valid server `completed_count`. Changed fingerprints, occurrence dates or active subtasks stop. Existing receipts verify only; never POST again. |
| `verify_receipt(receipt_path)` | GET only, validates the account and saved expected result. 404 is not proof of completion. |
| `rename_task(task_id, content=..., expected_fingerprint=..., apply=False, receipt_path=None)` | Explicit reviewed title change only. Fingerprint, private Receipt and readback are required; due, recurrence and completed_count are preserved. CLI: `rename --task-id ID --content NAME --expected-fingerprint HASH`. |
| `restore_recurring_occurrence(task_id, expected_due=..., occurrence_date=..., expected_fingerprint=..., apply=False, receipt_path=None)` | Explicit recovery of a date-only recurring task to an earlier approved occurrence. Exact old date/fingerprint required. Uses official Sync item_update with the unchanged recurrence rule; verifies the new due, task fields and unchanged completed_count. No completion is performed. |

Consumer completion flow (`megaton_lib.todoist_completion`), shared by the
consumers that close one task per business operation:

| Function | Description |
|----------|-------------|
| `list_active_tasks(token=..., project_id=None)` / `list_completed_tasks(token=..., since=..., until=..., project_id=None)` | `TodoistTask` records (`id`, `content`, `url`, `project_id`, `due_date`, `due_string`, `fingerprint`, `is_recurring`). |
| `completion_receipt_path(token=..., scope=..., receipt_dir=...)` | Receipt path bound to the account and the operation identity in `scope`; search refinements (`content`, `match`, `project_id`, `allow_missing_due`) do not change it. `receipt_dir` is required: the private location is the consumer's choice. |
| `close_task(token=..., task_id=..., receipt_path=..., expected_fingerprint=None, expected_occurrence=None, context=None, apply=False)` | Preview by default. Before a write it serializes same-task attempts, stops on any earlier unresolved or unverified Receipt for the task (including rename/restore Receipts), and binds `context` (for example a source message) to the Receipt. An earlier completion allows a later occurrence only when its Receipt verifies by readback. |
| `verify_completion(token=..., receipt_path=..., context=None)` | Resume by GET verification only. Returns the completed `TodoistTask`, `None` when no Receipt exists, and raises on mismatch or unverified state. |

Which task, period, wording and receipt folder to use remain consumer policy.
`TODOIST_EXPECTED_USER_ID`, when set, is enforced as the account guard.

Run `python -m megaton_lib.todoist_tasks` with `list`, `get`, `projects`,
`completed`, `create`, `complete`, `rename`, `restore-occurrence`, `update`, `label` or `verify`.
Preview and apply for `update` and `label` require a reviewed fingerprint,
a confirmed private project and full option names. Apply also requires a
`.json` Receipt and expected account (`--expected-user-id` or `TODOIST_EXPECTED_USER_ID`).
All writes use the [Todoist write audit](todoist.md#write-audit) configured by
`MEGATON_TODOIST_AUDIT_LOG` and require a private Receipt.
Recovery CLI: `restore-occurrence --task-id ID --expected-due YYYY-MM-DD
--occurrence-date YYYY-MM-DD --expected-fingerprint HASH`; preview first,
then the same arguments plus `--apply --receipt PRIVATE_PATH` after approval.
Keep restoration and completion Receipts separate. Restoration verification
only proves the date while it is restored; after completing the occurrence,
verify the completion Receipt, not the historical restoration state.
`create/complete --apply` require `--receipt`; without apply they return a
preview. `get` and complete preview return a fingerprint; pass it back with
`complete --expected-fingerprint`. `--expected-user-id` is supported on every
subcommand. All normal/error outputs are JSON; exit 0 means `ok=true`, which can
also mean a successful preview (`verified=false`). Task listings/get/preview
contain task content and must be handled as private data.

Write/verify schema: `schema_version="todoist-task/v1"`, `action`, `account_id`,
`request_id`, `task_id`, `task_url`, `ok`, `verified`, `write_status`, `mismatches`
(field names only), `rejection_http_status`, `next_step`. Status is `not_attempted` (preview), `unknown`
(claimed before POST, response ambiguous/crash), `acknowledged` (write response
received), or `rejected` (HTTP 400/401/403/404/429: this write was refused).
Creation verification uses the active-task endpoint and requires nondeleted state.
Nonrecurring completion verification uses `GET /tasks/completed/by_completion_date` with
`items`/`next_cursor`, a saved UTC `since`/`until` window (five-minute clock-skew
margin around the write), and the original project ID. It requires a unique
exact original task ID, nondeleted record, matching task fields and a valid
`completed_at` inside the saved interval. A separate single-task GET must return
404 or a nondeleted task with `checked=true`; a 200 with `checked=false` rejects
reopened tasks, so old history alone is not sufficient. History membership
and `completed_at`, not its `checked` flag alone, establish the completion event.
Missing/changed IDs, ambiguous history, API/permission errors or delayed history
visibility leave `verified=false`; `verify` may be repeated without writing.
Do not synthesize an ID mapping or match completed records by title. The ID
correspondence is checked in the controlled live-account evidence below.
Recurring completion instead re-reads the same active task ID and requires
`checked=false`, unchanged project/parent identity and recurrence rule, a later `due.date`,
and a strictly larger integer `completed_count` than the saved original task.
Later title, description or label changes do not erase occurrence completion evidence.
An advanced due without completion-count progression is not success. The original
occurrence is stored in the intent digest; reuse the same Receipt to verify,
not to complete the next occurrence. `complete --expected-occurrence` exposes
this explicit opt-in in the CLI. Missing/invalid counts or readback errors stop.
Creation verifies requested fields and the returned canonical due value on
readback. Natural-language date interpretation/timezone is Todoist's policy:
`verified` does not independently prove what "today" meant to the user.

Receipt is created exclusively with mode 0600, fsynced before POST and replaced
atomically after acknowledgement. It contains private task text, the operation
digest, user ID, request UUID, `write_started_at`/`write_finished_at`, the completion
window/project (for completion), and expected readback. Keep it gitignored on durable
storage. Reusing the same receipt only verifies; never repeats a write.
Successful verification records local `verified_at` evidence atomically in the
Receipt, without making another API write. Subsequent verification still checks
current state and may report a mismatch after legitimate later changes.
Changing operation/account requires review and fails without overwriting the receipt.
Request UUID is a correlation header, **not a promise of server-side
idempotency**. Local receipts do not prevent duplicate work across machines or
different receipt paths. Consumers must coordinate one durable operation path
per logical task. An unknown result requires manual reconciliation in Todoist;
do not delete the receipt or use a new path to retry. Readback failure preserves
the acknowledged receipt so verify can be rerun safely. No task bodies, tokens
or raw API errors are logged. No automatic task completion is wired into
`ReportRun.finish()`.

`rejected` is different: keep the refused receipt, correct input/authorization or
wait out rate limits, review again and use a **new** receipt path for an explicitly
authorized retry. Reusing the rejected path only returns its rejected result; it
never posts again. 5xx, transport errors or malformed success responses remain
`unknown` and must not use this recovery path. An unreleased receipt lacking the
completion window is invalid; inspect it manually rather than replaying it.

#### Controlled Live Check (2026-10-16)

One explicitly authorized test task was created, read back and completed using
the adobe-md-configured token. Its created ID, pre-completion ID and completion
history ID were identical. The live single-task endpoint returned HTTP 200 with
`checked=true`/`is_deleted=false`, despite its documented active-only contract.
Both 200-completed and 404 are therefore supported, but history ID/project/time
and content checks are still mandatory. Receipt verification and the standalone
CLI returned `verified=true`. Reusing the completion receipt with apply=True
also verified successfully through a transport that forbids all non-GET calls;
no second close was attempted. Both receipts were mode 0600. Only this test task
was changed, and it remains completed (not deleted). Raw receipts/evidence stay
under gitignored `output/todoist-live-*`, never in documentation or Git.

### CSV Validation (`megaton_lib.csv_validation`)

`validate_generated_import_csv(*, df_expected, csv_path, key_column,
required_headers=None, compare_all_columns_by_key=False)` compares a generated
UTF-8 CSV (BOM supported) with a source DataFrame. `csv_path` is a `Path` and
`key_column` is required. Header order, row count and unique nonblank keys must
match; row order is ignored. Value comparison is opt-in and retains the existing
`(not set)` convention for missing expected values. It is not a general CSV
normalizer: alternate encodings and project-specific value conversions belong
in the caller.

Returns `file`, `row_count`, `key_column`, `key_fingerprint` and `mismatch_rows`.
Mismatches raise `RuntimeError`; pandas read/parse errors propagate. The function
does not change files or call external APIs. WITH-specific data construction and
acceptance policy remain in the notebook adapter.

### Tags Library Resources

`megaton_lib.audit.providers.tag_config.adobe_tags.list_library_resources(config,
library_id)` returns `rules`, `data_elements` and `stale` lists. Each summary's
`id` identifies the library revision; `origin_id` identifies the source resource
(falls back to `id` when the origin relationship is absent).
`remove_library_resources()` takes revision IDs, whereas `revise_library_rules()`
and `revise_library_data_elements()` take origin IDs. Do not substitute one for
the other.

### Tags Resource Creation

`adobe_tags.create_rule(config, *, name)` and
`create_data_element(config, *, name, extension_id, delegate_descriptor_id,
settings, enabled=True, storage_duration=None, force_lower_case=False,
clean_text=False)` return the created Reactor resource, consistent with
`create_rule_component`. Both are also exported from
`megaton_lib.audit.providers.tag_config`. These explicitly mutate remote state
without attaching to a library or building; callers own dry-run/apply gating,
library attachment, and build decisions.

### Report Run Summary (`megaton_lib.report_run_summary`)

`normalize_report_summary(summary, *, env=None, default_report="",
default_status="")` returns a deep-copied `report-run-summary/v1` envelope with
report/status, timestamps, window, run URL, entries, validation, artifacts,
delivery, and next_actions. Unknown fields survive. `github_run_url(env=None)`
and `now_jst_iso()` support caller-owned summaries; an explicit empty `env`
does not fall back to the process environment.

This is JSON normalization, not the lifecycle/tracker managed by `ReportRun`.
For compatibility, missing validation inherits `passed` from `status=success`;
callers must supply explicit validation when execution success is not proof of
data validity. The legacy `artifacts.box_uploads` → `delivery.box_uploads`
alias is retained (dated TODO in the module; removing it requires all notebooks
callers to write `delivery` directly, so drop it together with a notebooks pin
update). No Gmail or Box operations occur here.

### GA4 Helpers (`megaton_lib.ga4_helpers`)

| Function | Description |
|----------|-------------|
| `run_report_df(mg, dimensions, metrics, ...)` | Execute `mg.report.run()` and return `result.df` |
| `merge_dataframes(frames, on, how="left", int_cols=None)` | Merge DataFrames in order, skipping `None`/empty frames |
| `collect_site_frames(mg, sites_df, *, fetch_fn, ...)` | Return a list of non-empty per-site frames and raise by default if every attempted site fails |
| `collect_site_frames_with_outcome(mg, sites_df, *, fetch_fn, ...)` | Return the frames and a `SiteCollectionOutcome` using the same failure policies |
| `report_data_or_empty(mg, expected_cols)` | Return `mg.report.data` with guaranteed columns/order |
| `run_report_data_or_empty(mg, dimensions, metrics, expected_cols, ...)` | Run report and return `report.data` in stable schema |
| `run_report_merge(mg, reports, on, how="outer", fillna_value=None)` | Run multiple report specs and merge by shared keys |
| `build_filter(*parts)` | Build GA4 filter string from non-empty parts |
| `to_datetime_col(df, col="date")` | Convert a date-like column to datetime |
| `to_numeric_cols(df, cols, fillna=None, as_int=False)` | Convert selected columns to numeric |

Both collectors print a warning for each failed property selection or fetch.
They accept the keyword-only options `on_all_failed="raise"` and
`on_partial_failure="warn"`. Set `on_all_failed="warn"` to return an empty
list of frames on total failure, or `on_partial_failure="raise"` to raise on
partial failure. A raised `SiteCollectionError` exposes the completed
`SiteCollectionOutcome` through its `outcome` attribute.

The outcome records `attempted`, `with_rows`, `empty`, `failed`, and `skipped`.
The `failed` tuple holds `SiteFailure` records in site order, with `site`,
`property_id`, `error_type`, and a message truncated to 200 characters when
needed. Sites explicitly skipped or missing a property count toward `skipped`.

| Outcome status | Meaning |
|----------------|---------|
| `ok` | Every attempted site succeeded, including results with an empty DataFrame or `None` |
| `partial` | Some attempted sites failed and at least one succeeded |
| `all_failed` | Every attempted site failed |
| `no_sites` | No sites were attempted |

### GSC Helpers (`megaton_lib.gsc_utils`)

| Function | Description |
|----------|-------------|
| `aggregate_search_console_data(df_raw)` | Normalize `page` and aggregate clicks/impressions/position |
| `deduplicate_queries(df_in)` | Merge whitespace-variant queries by `month+clinic+page` |
| `filter_by_clinic_thresholds(df, threshold_df)` | Apply clinic-specific min impressions / max position filters |
| `force_text_on_numeric_column(df, column="query")` | Prefix apostrophe for numeric-like strings (Sheets safety) |

Notes:
- `aggregate_search_console_data()` and `deduplicate_queries()` assume numeric metrics (`clicks`, `impressions`, `position`) or numeric-castable values.
- `filter_by_clinic_thresholds()` evaluates only clinics present in `threshold_df` and excludes undefined clinics by design.

### Table Mapping Helpers (`megaton_lib.table_utils`)

| Function | Description |
|----------|-------------|
| `apply_pattern_map(df, column, mapping, output_col=None, default_unmatched=None)` | Regex map values in a column |
| `classify_by_pattern_map(df, mapping, source_col, output_col="category", default_label="other")` | Classify with explicit fallback label |

### Sheets Helpers (`megaton_lib.sheets`)

Megaton-instance helpers use a `megaton` object (`mg`) and are the default for
notebook/report flows. Direct-gspread helpers use a `gspread.Spreadsheet`
object and are intended for jobs that deliberately bypass `megaton`.

#### Megaton-instance helpers

| Function | Description |
|----------|-------------|
| `read_sheet_table(mg, sheet_url, sheet_name, header_row=0)` | Read a worksheet into DataFrame (trimmed headers, empty rows dropped) |
| `load_pattern_map(mg, sheet_url, sheet_name, key_col, value_col)` | Load mapping table as `{pattern: value}` dict |
| `upsert_or_skip(mg, name, df, keys, ...)` | Skip empty input, otherwise upsert to worksheet |
| `replace_sheet_by_group_keys(mg, sheet_url, sheet_name, ...)` | Replace matching group rows (e.g. month+clinic) and overwrite |
| `update_cells(mg, sheet_url, sheet_name, values)` | Update multiple A1 cells |
| `save_sheet_table(mg, sheet_url, sheet_name, df, min_rows=None, min_cols=None, hide_gridlines=None, tab_color=None, ...)` | Save a DataFrame and optionally format the selected sheet via `mg.sheet.*` |
| `save_sheet_from_template(mg, sheet_name, df, ...)` | Write with template-based sheet creation |
| `write_sheet_blocks(mg, *, sheet_name, blocks, sheet_url=None, create_if_missing=True, clear_sheet=False, value_input_option=None)` | Write `(A1_range, rows)` blocks using named gspread arguments; optionally parse formulas/date-like values with `USER_ENTERED` or preserve literal values with `RAW` |

`write_sheet_blocks()` returns whether any non-empty block was written. Omitting
`value_input_option` preserves the worksheet driver's default (RAW in current
gspread). `USER_ENTERED` uses the spreadsheet's locale to interpret date-like
strings and numbers. `clear_sheet=True` clears existing values before writing;
multiple blocks are separate updates, not an atomic transaction. This is workflow
composition over the existing worksheet driver, not a second low-level Sheets
implementation. The `value_input_option` behavior is available in v0.39.0 and later.

#### Direct-gspread helpers

The implementation home for these low-level helpers is
`megaton.gsheet_lowlevel` (promoted in megaton 2.1.0);
`megaton_lib.gspread_lowlevel` is a re-export shim kept for existing import
sites, and `megaton_lib.sheets` re-exports a subset for compatibility. New
code should import from `megaton.gsheet_lowlevel` (new Sheets work lands in
megaton first — see AGENTS.md and docs/sheets-consolidation.md).

| Function | Description |
|----------|-------------|
| `open_spreadsheet(spreadsheet_id, credentials_path, scopes=None)` | Open a spreadsheet with a service-account JSON |
| `get_or_create_worksheet(spreadsheet, sheet_name, rows=100, cols=20)` | Return a worksheet, creating it when missing |
| `overwrite_worksheet(spreadsheet, sheet_name, df, ...)` | Atomically clear, resize, and overwrite one worksheet; date-like strings remain text |
| `append_rows(spreadsheet, sheet_name, rows, ...)` | Append raw row values |
| `fetch_worksheet_values(spreadsheet, sheet_name, *, missing_ok=False)` | Read all worksheet values as string rows (read-side of overwrite/append) |
| `fetch_worksheets_values(spreadsheet, sheet_names, *, missing_ok=False, available_sheet_names=None)` | Batch-read multiple tabs; one metadata request plus one `values.batchGet`, or one request when known titles are supplied |
| `ensure_sheet_exists(spreadsheet, sheet_name, ...)` | Create a worksheet when missing |
| `get_sheet_id(spreadsheet, sheet_name)` | Resolve worksheet title to numeric `sheetId` |
| `set_frozen_rows(spreadsheet, sheet_name, count)` | Set frozen row count via batchUpdate |
| `ensure_min_dimensions(spreadsheet, sheet_name, ...)` | Append rows/columns to reach minimum dimensions |
| `cell_value(value)` | Build one Sheets API `userEnteredValue` dict (strings stay strings; formulas stay formulas) |
| `cell_data(value, *, date_format=, datetime_format=)` | Build one Sheets API `CellData` (ISO date/datetime → serial + format; strings stay strings) |
| `dataframe_update_cells_rows(df)` | Convert a DataFrame (with header row) to Sheets API row records |
| `contiguous_runs(values)` | Yield `(value, start, end)` for maximal equal-value runs (e.g. per-row number formats) |
| `atomic_replace_dataframe_requests(sheet_id, df, ...)` | Build batchUpdate requests for atomic clear→resize→write→format DataFrame replacement |
| `wrap_spreadsheet_with_retry(spreadsheet)` | Retry safe reads/idempotent updates; append/insert/delete/add stay single-shot to prevent duplicate mutations |

Notes:
- `read_sheet_table(..., header_row=...)` can start from a non-zero header row when source sheets include title/comment rows
- sheet formatting in `save_sheet_table()` uses megaton's public API:
  `mg.sheet.resize()`, `mg.sheet.gridlines.hide()/show()`, and
  `mg.sheet.tab.color()`
- `min_rows` and `min_cols` expand the sheet to at least those dimensions;
  they do not shrink existing sheets
- legacy `*_gspread_*` names such as `open_gspread_spreadsheet()` and
  `overwrite_gspread_worksheet()` remain as compatibility aliases; prefer
  the short names above for new low-level batchUpdate code

### Page Ledger (`megaton_lib.page_ledger`)

Use a values-only worksheet (default `pages`) with lowercase headers in row 1.
`LEDGER_COLUMNS` defines the standard order:
`page, lang, title, description, published, group, order, status, notes`.
Append report-specific columns on the right. Each `(page, lang)` must be unique.
Language may be blank. Page and language matches are case-sensitive.

| Function | Description |
|----------|-------------|
| `normalize_page_ledger(df, *, extra_columns=())` | Check required columns without reordering them. Trim headers, preserve cell text and convert missing values to empty strings. Skip blank rows and reject rows with values but no `page`. |
| `read_page_ledger(mg, *, sheet_url, sheet_name="pages", extra_columns=())` | Read displayed strings through `fetch_worksheet_values` (the default Sheets render option is `FORMATTED_VALUE`). A header-only sheet yields an empty frame with columns. Missing headers raise `PageLedgerError`. Read errors propagate. |
| `add_new_pages(ledger, discovered)` | Return the updated ledger and appended rows. Use the first discovery per new key, copy only columns present in the ledger and leave human fields blank. |
| `fill_blank_cells(ledger, values, *, columns=FILL_COLUMNS)` | Return the updated ledger and a change table (`page, lang, column, value`). Fill only blank metadata for existing keys using the first source row per key. `columns` may name report-specific columns that exist in the ledger. Key and human columns are rejected. |
| `apply_page_ledger(df, ledger, *, page_col="page", lang_col=None, drop_status=("hide", "old"), unlisted="last")` | Attach `group`, `order`, `status`, `title`, `published` and a boolean `unlisted` flag, filter and sort report rows. |
| `page_ledger_view(ledger, *, columns, drop_status=("hide", "old"), lang_order=None)` | Build a positional view from a mapping or ordered pairs of output name and source column. Use `None` for a blank column. |
| `save_page_ledger(mg, *, sheet_url, sheet_name="pages", ledger, original)` | Compare with the required read snapshot. Append new rows and fill empty cells only. Return `False` without writing if nothing changed. |
| `create_page_ledger(mg, *, sheet_url, sheet_name="pages", ledger)` | Initialize a missing or completely empty worksheet with headers and optional initial rows using `RAW`. Reject any existing content, including headers. |

Reports never rewrite cells entered by people. Keep the frame returned by
`read_page_ledger` as `original` and pass the new frame from `add_new_pages`
or `fill_blank_cells` as `ledger`. Displayed strings such as `001`, `1,2`
and `NaN` remain intact. Only empty strings are eligible for filling.
Whitespace in an existing cell counts as content.

- The snapshot stores physical row numbers and the last sheet row in
  `DataFrame.attrs` (`sheet_rows`, `last_row`). Blank gaps stay in place.
  Before writing, the helper reads the sheet once more and rejects changes
  to the displayed table or row positions. This check cannot prevent edits
  between that read and the write. Use a values-only sheet without formulas.
- Saves reject edits to keys, human fields or populated cells, row deletions,
  reordering and column changes. Appended rows must leave human fields empty.
  One `RAW` values batch targets the individual empty cells and the first
  row after the current data. Text starting with `=` stays literal.
  Column widths, frozen rows and sorting are untouched.
- `HUMAN_COLUMNS` are `group, order, status, notes`. Reports never write them.
  Automatic fills default to `FILL_COLUMNS` (`title, description, published`).
  Discovery and fill inputs
  require `page` and default a missing `lang` column to an empty string.
- `STATUS_VALUES` are blank (include), `hide` and `old`. Comparisons ignore case
  and surrounding whitespace. The ledger retains the original spelling and spacing. Invalid
  status or nonnumeric, nonblank order raises `PageLedgerError` with the sheet row.
  Order is read as displayed, so thousands separators (`1,000`) are accepted.
- Cells written by reports are `RAW` text: a filled `published` such as
  `2026-01-05` is a string cell, not a date cell, and numbers are text.
  Existing cells keep whatever type and format a person gave them. A view
  produced by `page_ledger_view` and saved through the ordinary sheet save
  is interpreted by that save (dates become date cells, text starting with
  `=` becomes a formula).
- Both report helpers sort by ascending numeric order, then ledger position,
  with blank orders last. A view with `lang_order=["JP", "EN"]` sorts within
  each language and places remaining languages together at the end.
- Without `lang_col`, matching uses page alone and raises `PageLedgerError` if
  a page has multiple languages. Repeated observations keep input order.
  Existing report columns keep their names. Prefix each conflicting output
  with `ledger_` until unique (e.g. `ledger_title`, `ledger_unlisted`).
  Unknown pages follow all listed rows with blank metadata by default.
  Use `unlisted="drop"` to omit them or `"error"` to raise `PageLedgerError`.
- `ExecutionTracker.save_page_ledger(mg, gs_url=..., ledger=..., original=...)`
  respects the tracker's write switch and records `appended_rows` and
  `filled_cells` in the `page_ledger` event note after a successful save.

### Docs Table Helpers (`megaton_lib.docs_sites`)

| Function | Description |
|----------|-------------|
| `format_md_value(value)` | Normalize Python values into Markdown table cell text |
| `render_markdown_table(headers, rows)` | Render a Markdown table string from headers and rows |
| `replace_generated_section(text, name, content)` | Replace one named generated block between `BEGIN/END GENERATED` markers |
| `update_generated_markdown(path, sections)` | Update multiple generated Markdown sections in one file |

### Traffic Helpers (`megaton_lib.traffic`)

| Function | Description |
|----------|-------------|
| `normalize_domain(value)` | Normalize host text (strip scheme/path/www, lowercase) |
| `ensure_trailing_slash(path, preserve_suffixes=(".html", "/"))` | Append `/` unless path already has a preserved suffix |
| `apply_source_normalization(df, source_map, source_col="source")` | Apply regex map to normalize source values |
| `classify_channel(row, ...)` | Reclassify channel using source/medium heuristics (AI/Map/Group etc.) |
| `reclassify_source_channel(row, ...)` | Reclassify source + channel pair and return `(source, channel)` |

### Validation Helpers (`megaton_lib.validation`)

| Function / Class | Description |
|------------------|-------------|
| `resolve_path(obj, path)` | Resolve dotted JSON-like path and return `(exists, value)` |
| `check_rule(data, rule)` | Evaluate one contract rule (`path`, `type`, `nonEmpty`, `minItems`) |
| `validate_contract(data, contract)` | Run a contract file and return aggregate check report |
| `capture_console_args(msg)` | Safely serialize Playwright console arguments |
| `select_headers(headers)` | Keep stable request/response headers for debug output |
| `extract_mbox_names(payload)` | Extract Target delivery mbox names from request payload |
| `PageEventCapture(...)` | Collect Playwright console logs, page errors, failed requests, and Target delivery calls |
| `CapturedBeacons.find_matching(...)` | Find the richest captured Adobe Edge beacon matching pageName/event/required analytics fields |
| `extract_matching_analytics_from_request(request, beacons, ...)` | Extract the first matching Adobe Edge analytics event from one Playwright request |
| `wait_for_matching_beacon(page, beacons, ...)` | Wait for a captured or future Adobe Edge beacon that matches pageName/event/required analytics fields |
| `get_analytics_path(data, path)` | Resolve dotted analytics paths with list indexes such as `productListItems[0].SKU` |
| `analytics_satisfies_requirements(analytics, requirements)` | Evaluate compact `key`/`op`/`value` requirements against extracted analytics data |
| `summarize_failed_analytics_requirements(...)` | Return compact diagnostics for failed analytics requirements |
| `GtmPreviewOverride(...)` | Describe how GTM container requests should be routed to a workspace preview |
| `TagsLaunchOverride(...)` | Describe how Adobe Tags launch assets should be replaced during Playwright runs |
| `build_gtm_preview_override(config, ...)` | Build GTM preview override config from Tag Assistant URL or raw params |
| `configure_gtm_preview_override(page, override)` | Attach Playwright routes that append GTM preview parameters to container requests |
| `describe_gtm_preview_override(override)` | Return stable metadata dict for saved GTM preview runs (omits auth token) |
| `build_tags_launch_override(config, ...)` | Build `TagsLaunchOverride` from config mapping with dev/region overrides |
| `describe_tags_launch_override(override)` | Return stable metadata dict for saved Tags override runs |
| `get_tags_launch_override_report(page)` | Return runtime counters showing whether a Tags launch override actually fired |
| `configure_tags_launch_override(page, url, override)` | Attach Playwright routes that swap Adobe Tags assets for one page/origin |
| `run_page_session(...)` | Open a browser/context/page session with cookie preload, launch options, and optional override routing |
| `run_page(...)` | Open a Playwright page with optional basic auth, HTTPS ignore, and Tags override support |
| `capture_storage_state(...)` | Open a temporary Playwright context, run a callback, and return `storage_state` |
| `run_page_with_bootstrapped_state(...)` | Capture auth/bootstrap `storage_state` once, then open a second page run with that state |
| `run_with_basic_auth_page(...)` | Open a page with BASIC auth and run a callback in Playwright |
| `run_with_launch_override(...)` | Backward-compatible helper for legacy `satelliteLib-*.js` replacement |
| `capture_selector_state(page, selectors)` | Snapshot selector existence/opacity/child counts for page validation |
| `wait_for_any_selector(page, selectors, ...)` | Poll until any selector appears and optionally wait for a settle period |
| `click_selector_if_visible(page, selector, ...)` | Click a selector only when it exists and is visible |
| `scroll_selector_region_to_end(page, selector, ...)` | Scroll a container element to its end and report whether it existed |
| `enable_selector(page, selector, ...)` | Clear disabled state from a selector and report whether it existed |
| `set_checkbox_checked(page, selector, ...)` | Enable and check a checkbox-like selector when it exists |
| `scroll_selector_into_view(page, selector, ...)` | Scroll a selector into view and report whether the element existed |
| `capture_satellite_info(page)` | Snapshot `_satellite` presence/build metadata from the current page |
| `parse_appmeasurement_url(url, post_data=None)` | Parse AppMeasurement params from a `b/ss` URL and optional POST body |
| `AppMeasurementCapture()` | Collector object with `attach()`, `checkpoint()`, `since()`, `collect_after()`, `snapshot()`, `clear()`, and `wait_until_ready()`; supports custom request parsers |
| `execute_appmeasurement_scenario(page, capture, steps)` | Run declarative AppMeasurement steps and collect per-step incremental beacons |
| `extract_appmeasurement_request(request)` | Parse one Playwright request into AppMeasurement params when it is a `b/ss` beacon |
| `attach_appmeasurement_capture(page, sink)` | Attach a request listener that appends parsed `b/ss` beacons into a list |
| `slice_appmeasurement_beacons(beacons, start_index)` | Return a shallow copy of parsed beacons captured after an offset |
| `wait_for_appmeasurement_ready(page, beacons, ...)` | Wait until a beacon fires or `_satellite` and `s` are ready |
| `run_aa_validation(config)` | Shared AA beacon runner; supports named hooks such as `bootstrapPage` and `captureRuntime` in config |
| `resolve_adobe_credentials_path(...)` | Resolve an Adobe credential JSON from an explicit path or candidate list |
| `build_adobe_analytics_client(...)` | Build an Adobe Analytics API client from local credential JSON plus env fallbacks |
| `run_aa_api_followup_verifier(...)` | Load a verification JSON, run a verifier callback, and finalize the pending task |
| `build_validation_run_metadata(...)` | Build standard metadata dict (execution mode, project, scenario, timestamps) |
| `write_validation_json(path, report)` | Write validation report JSON with parent dir creation |
| `load_auth_profile_store(path)` | Load a local JSON credential store for named auth profiles |
| `resolve_auth_profile(store_or_path, profile_name, ...)` | Resolve one named auth profile and optionally require specific fields |
| `load_storefront_session_cookies(path)` | Load persisted storefront session cookies from JSON when present |
| `save_storefront_session_cookies(page, path)` | Persist current browser-context cookies for later storefront sessions |
| `run_storefront_validation_session(...)` | Run a storefront browser session with cookie preload plus shared validation setup |
| `perform_storefront_login(..., captcha_solver=...)` | Fill and submit storefront login; optional solver is called when a configured CAPTCHA selector is visible and the challenge is re-checked before submit |
| `CapyDragTargetError(...)` | Error raised with diagnostics when the calculated CAPY drag source does not hit the puzzle piece |
| `is_capy_puzzle_present(page)` | Return whether a visible CAPY puzzle is present on the current Playwright page |
| `is_capy_answered(page)` | Return whether CAPY has written a non-empty answer token |
| `wait_for_capy_answer(page, ...)` | Poll until CAPY writes an answer token |
| `solve_capy_puzzle(page, ...)` | Center, validate, and solve a visible CAPY drag puzzle; returns `CapySolveResult` with drag and answer-token details |
| `finalize_followup_verification(...)` | Attach follow-up metadata, save the verification JSON, and record the matching task's result |

Notes:
- `mark_verification_task_completed_by_file()` and `finalize_followup_verification()`
  accept `recheck_results=("partial", "incomplete")`. Each check of a pending task
  records `result` and `last_checked_at` and increments `check_count` (starting at 1).
  Results in the tuple leave it pending without `completed_at` and reschedule it
  with `next_aa_reflection_time()`. Other results, including `fail` and `mismatch`,
  complete it. Pass `recheck_results=()` to complete every result.
  No migration is needed. A later `pass` can still update an already completed
  `partial` task.
- Playwright page wrappers default to `stealth=True`: they use a real Chrome
  user-agent, disable Chromium automation blink features, and hide
  `navigator.webdriver` so Adobe Analytics validation traffic is not dropped
  by common bot rules.
- Pass `stealth=False` when validating bot detection itself or when a test
  intentionally needs Playwright's default headless fingerprint.
- Pass `user_agent="..."` to override the default user-agent while keeping the
  common wrapper lifecycle.
- CAPY puzzle solving requires the `validation` extra dependencies (`numpy` and
  `Pillow`). The CAPY exports are loaded lazily so other
  `megaton_lib.validation` imports do not require those packages.

### Browser Scraping Helpers (`megaton_lib.playwright_browser`)

Use these helpers for scraping or semi-manual browser workflows that are not
AA/Tags validation runs. They lazy-load Playwright, so importing
`megaton_lib.playwright_browser` does not require the optional dependency until
a browser is opened. Install with `pip install -e ".[playwright]"` and run
`playwright install chromium` before use.

| Function | Description |
|----------|-------------|
| `browser_page(...)` | Context manager that yields a Playwright page using either a fresh context or a persistent `user_data_dir` profile; can load/save a `storage_state_path` JSON. Supports `stealth=` (default `False`), `slow_mo=`, and `locale=None` (omit locale) |
| `async_browser_page(...)` | Async context manager with the same storage state, persistent profile, browser channel, launch args, `stealth`, `slow_mo`, downloads, device emulation, locale, timezone, and viewport options as `browser_page()` |
| `open_async_browser_context(playwright, ...)` | Open a caller-owned async context with the shared launch, persistent-profile, storage-state, device, or CDP policy |
| `scrape_with_playwright(url, handler=..., ...)` | Open a URL, optionally wait for a selector, and return `handler(page)` |
| `save_page_storage_state(page, storage_state_path)` | Save the current page context storage state at a caller-controlled safe timing |
| `async_save_page_storage_state(page, storage_state_path)` | Async variant of `save_page_storage_state()` |
| `load_storage_state(storage_state_path)` | Read + validate a storage_state JSON file (exists + is an object) and return the parsed dict; read-side of `save_page_storage_state()` |
| `wait_for_url_not_contains(page, url_part, ...)` | Poll until a login-provider URL disappears in headed handoff flows |
| `async_wait_for_url_not_contains(page, url_part, ...)` | Async variant of `wait_for_url_not_contains()` |
| `CanvasClipScreenshotter(...)` | Context manager for fixed-coordinate screenshots relative to a browser-rendered canvas |
| `is_port_open(port, host="127.0.0.1", ...)` | Probe whether a local TCP port is accepting connections |
| `launch_chrome_with_debug_port(...)` | macOS-only helper that opens Google Chrome with `--remote-debugging-port` for CDP attach |
| `ensure_healthy_chrome_cdp(...)` | Reuse or launch an owned Chrome, verify it with a disposable renderer tab, and restart it once if stale |
| `check_chrome_cdp_health(cdp_url, ...)` | Verify CDP renderer health without contacting an external site |
| `terminate_owned_chrome_cdp(cdp_url, user_data_dir, ...)` | Terminate only a local Chrome whose exact debug port and profile ownership can be proven, then wait for its PID to exit |
| `assert_cdp_profile_owner(cdp_url, user_data_dir, ...)` | Fail unless a local CDP listener has the exact expected Chrome profile; remote/unverifiable endpoints require explicit opt-in |
| `cdp_command_uses_profile(command, user_data_dir)` | Check an exact `--user-data-dir` process argument without prefix matching |
| `find_or_open_page(context, url, ...)` | Reuse an existing page whose URL starts with `url`, or open and navigate a new page |
| `connected_browser_page(cdp_url, ...)` | Context manager that attaches to an existing Chrome over CDP and yields a page |
| `async_connected_browser_page(cdp_url, ...)` | Async CDP context manager with the same priority match and stale-tab cleanup guarantees |
| `plan_cdp_active_and_duplicates(urls, match, cleanup_host)` | Select the priority tab and plan same-host duplicates to close |

Note on stealth defaults: the AA/Tags validation wrappers in
`megaton_lib.validation` default to `stealth=True`, but the generic
`browser_page()` / `async_browser_page()` default to `stealth=False`. Pass
`stealth=True` (and usually `user_agent=...`) when a scraping target screens
for automation fingerprints.

For Google Sheets captures, run headless only after `storage_state_path`
contains a valid logged-in session. If login is required, run headful once and
let the helper save the refreshed storage state on exit.

```python
from megaton_lib.playwright_browser import CanvasClipScreenshotter

with CanvasClipScreenshotter(
    screenshot_dir="output/clip",
    storage_state_path="data/google-s.json",
) as shotter:
    shotter.screenshot_canvas_clip(
        url="https://docs.google.com/spreadsheets/d/...#gid=1&range=A1",
        path="monthly.png",
        offset={"x": 40, "y": 20, "width": 1200, "height": 500},
    )
```

#### Adobe Tags Launch Override

Use `TagsLaunchOverride` when you need to test a site against a different Adobe Tags
build without changing the site code.

```python
from megaton_lib.validation import (
    TagsLaunchOverride,
    get_tags_launch_override_report,
    run_page,
)

override = TagsLaunchOverride(
    launch_url="https://assets.adobedtm.com/<company>/<property>/launch-xxxx-development.js",
    mode="auto",
)

def validate(page):
    page.goto("https://example.com/", wait_until="domcontentloaded", timeout=60000)
    page.wait_for_timeout(3000)
    return {
        "url": page.url,
        "has_satellite": page.evaluate("() => typeof _satellite !== 'undefined'"),
        "tags_override_report": get_tags_launch_override_report(page),
    }

result = run_page(
    "https://example.com/",
    tags_override=override,
    callback=validate,
)
```

Mode guide:

- `auto`: enable both strategies below. Use this as the default when sites are mixed.
- `legacy_satellite`: replace `satelliteLib-*.js` references in HTML responses and intercept matching `assets.adobedtm.com/.../satelliteLib-*.js` script requests. This covers both static `<script src=...>` and dynamic script injection.
- `launch_env`: intercept `launch-*staging*.js` / `launch-*development*.js` requests and serve `launch_url`.

Important fields:

- `launch_url`: full `assets.adobedtm.com/.../launch-*.js` URL to test.
- `env_patterns`: which environment names should be matched in `launch_env` mode. Default is `("staging", "development")`.
- `abort_old_property_assets`: if `True`, abort other requests under the same property asset prefix so old chunks do not run beside the override build.

Notes:

- `run_page_session(...)` is the higher-level session primitive for long browser flows. Use it when the callback owns navigation across many steps and you need cookie preload, `channel`, or `slow_mo`.
- `run_page(...)` does not navigate for you. Call `page.goto(...)` inside `callback` or `setup`.
- `run_page(...)`, `capture_storage_state(...)`, and `run_page_with_bootstrapped_state(...)` all accept the same session options as `run_page_session(...)`, including `channel`, `slow_mo`, `cookies`, and `context_setup`.
- `run_with_launch_override(...)` remains available for older callers, but new code should prefer `run_page(..., tags_override=TagsLaunchOverride(...))`.
- `run_with_launch_override(...)` performs one initial `page.goto(...)` before your callback runs. Do not call `page.goto(...)` again for the same URL unless you intentionally want a second load.
- `run_with_basic_auth_page(...)` is still useful when you only need BASIC auth and no Tags replacement.
- `get_tags_launch_override_report(page)` returns runtime counters such as `htmlReplacements`, `legacyRequestsReplaced`, `envRequestsReplaced`, `exactRequestsReplaced`, and `fetchErrors`. Treat all replacement counters being zero as "override did not fire".
- If fetching `launch_url` fails, route handling returns a JavaScript 502 response and records `lastFetchError` instead of leaking the network exception through Playwright.
- `legacy_satellite` HTML rewriting is scoped to the initial `run_page(url=...)` origin. If your callback later moves to another origin, that later HTML will not be rewritten by the original route; direct `satelliteLib-*.js` request interception still applies globally.

#### GTM Preview Override

Use `GtmPreviewOverride` when you need to validate a site against an unpublished GTM workspace draft.

```python
from megaton_lib.validation import GtmPreviewOverride, run_page

override = GtmPreviewOverride(
    container_id="GTM-XXXXXXX",
    auth_token="...",
    preview_id="env-361",
)

def validate(page):
    page.goto("https://www.example.com/jp/rd/safety/ingredients/", wait_until="networkidle", timeout=90000)
    page.wait_for_timeout(3000)
    return {"url": page.url}

result = run_page(
    "https://www.example.com/jp/rd/safety/ingredients/",
    gtm_preview=override,
    callback=validate,
)
```

Notes:

- Prefer `build_gtm_preview_override({"previewUrl": "<tag assistant url>"}, require=True)` when you already have a Tag Assistant preview link.
- GTM preview support rewrites matching `gtm.js` / `ns.html` requests to include `gtm_auth`, `gtm_preview`, and `gtm_cookies_win`.
- Matching accepts the target container's `id` as either the first or a later
  query parameter; other container IDs are left unchanged. The first-parameter
  matching fix is available in v0.39.0 and later.
- The preview auth token is intentionally not persisted in validation metadata.

### Adobe Tags Bootstrap (`megaton_lib.audit.providers.tag_config`)

| Function | Description |
|---|---|
| `adobe_tags_output_root(property_id)` | Return the canonical local output path for one Adobe Tags property |
| `bootstrap_account_env(account="", project_root=".", known_accounts=("account-a", "account-c", "account-b"), account_hints=None, property_id="", library_id="", git_remote_url="")` | Resolve an analysis account, load `.env.<account>`, and set `ACCOUNT` for thin wrappers |
| `account_token_cache_file(account="", project_root=".", token_cache_dir="credentials")` | Return an account-namespaced Adobe OAuth token cache path such as `.adobe_token_cache.account-a.json` |
| `resolve_first_existing_path(explicit="", project_root=".", candidates=())` | Resolve an explicit path or the first existing candidate, preserving relative-to-project-root semantics |
| `load_env_file(path, override=False)` | Load `KEY=VALUE` pairs from a file into `os.environ`; defaults to setdefault semantics |
| `seed_adobe_oauth_env(...)` | Resolve Adobe OAuth credentials from args, env, JSON file, and payload dict. Sets resolved values into `os.environ`. |
| `build_tags_config(...)` | Build `AdobeTagsConfig` after resolving OAuth settings via `seed_adobe_oauth_env` |
| `build_repo_tags_config_factory(...)` | Build a repo-local `tags_config_factory` that loads `ENV_FILE`, resolves credential candidates, and uses per-account token caches |

Notes:

- `bootstrap_account_env` resolution order: explicit account → `ACCOUNT` env var → `[tool.megaton].default_account` / `[tool.tags].default_account` → account hints → the only matching `.env.<account>` file
- when an explicit account is passed, the selected `.env.<account>` overrides existing env values and `ACCOUNT` is set to the resolved account; inferred accounts preserve existing env values with setdefault semantics
- `account_hints` can map accounts to `property_ids`, `library_ids`, `remote_contains`, and `path_contains` / `cwd_contains`; wrappers can build this from repo-local `config.py` constants such as `EXAMPLE_PROPERTY_ID`
- default known accounts are `account-a`, `account-c`, and `account-b`; pass `known_accounts=...` from wrappers if a repo needs a different allow-list
- wrappers should call `bootstrap_account_env(args.account)` before building AA / AT / Adobe Tags clients so Makefile targets and direct `python -m ...` invocations share the same env bootstrap
- `seed_adobe_oauth_env` resolution order: explicit args → env vars → `creds_file` JSON → `payload` dict
- `creds_file` accepts a path to a JSON file with `client_id`, `client_secret`, `org_id` keys (loaded via `load_adobe_oauth_credentials`)
- `build_tags_config` passes `creds_file` through to `seed_adobe_oauth_env`
- `build_repo_tags_config_factory` is the preferred factory for analysis repos that keep credentials under repo-local `key/` or shared `credentials/` directories
- account token caches are namespaced by `ACCOUNT` to avoid OAuth churn when switching between ACCOUNT_A / ACCOUNT_C / ACCOUNT_B
- `adobe_tags_output_root(property_id)` defaults to `adobe-tags/<property_id>` under the chosen project root
- `load_env_file` silently skips if the file does not exist

### Adobe Tags / GTM CLI Entrypoints (`megaton_lib.audit.providers.tag_config`)

These helpers are intended for thin wrapper scripts in analysis repos.

| Function | Description |
|---|---|
| `tags_export_main(...)` | Reusable Adobe Tags export CLI with env-driven resource/filter resolution |
| `tags_apply_main(...)` | Reusable Adobe Tags apply/build CLI with dry-run default |
| `tags_workspace_main(...)` | Reusable library-scope Adobe Tags CLI for thin analysis repo `python -m tags` wrappers |
| `analysis_tags_workspace_main(...)` | Convenience wrapper for analysis repos: standard workspace CLI plus repo credential candidates and account token cache setup |
| `gtm_export_main(...)` | Reusable GTM container export CLI |

#### `tags_export_main(...)`

- resolves property IDs from `--property-id`, `property_ids=...`, or `TAGS_PROPERTY_ID`
- preloads the first config so `.env` values are available before reading export filter env vars
- reads `TAGS_EXPORT_RESOURCES`, `TAGS_RULE_NAME_CONTAINS`, `TAGS_RULE_ENABLED_ONLY`, `TAGS_DE_ENABLED_ONLY`
- writes under `project_root / adobe_tags_output_root(property_id)`
- refreshes `.apply-baseline.json` under the same output root for later stale-base checks

#### `tags_apply_main(...)`

- defaults to dry-run unless `--apply` is passed
- resolves dev build settings from `TAGS_DEV_LIBRARY_ID` and `TAGS_DEV_LAUNCH_URL`
- runs the build workflow automatically when a dev library ID is available and `--skip-build` is not set
- falls back to apply-only mode when no library ID is configured
- uses `.apply-baseline.json` when present to detect stale-base conflicts
- skips `remote_only` drift automatically and aborts on `conflict` unless `--allow-stale-base` is passed

#### `tags_workspace_main(...)`

- supports `checkout`, `pull`, `status`, `add`, `push`, `build`, `full-export`, `ensure-rule-component`, and `conflict`
- global flags include `--account`, `--property-id`, `--library-id`, `--root`, `--workers`, `--summary-only`, `--verbose`, and `--format json`
- `status --since-pull` uses only local baseline files and makes no Adobe API calls
- `conflict --list`, `conflict --show <path>`, and `conflict --resolve <path> --use local|remote|baseline [--apply]` read `.tag-conflicts.json` and do not require Adobe credentials
- `conflict --list --format json` emits the same workspace result envelope as other JSON commands, with conflict records under `details.conflicts`
- conflict commands bootstrap `.env.<account>` before resolving the default workspace root unless `--root` is explicitly provided
- `push --apply` runs local `status --since-pull --summary-only` before and after the push unless `--no-local-status-hooks` is used
- `ensure-rule-component` idempotently creates or patches one rule component (dry-run unless `--apply`). It does not require `--library-id`. Flags: `--rule-id` (required), `--name` (required), `--delegate <descriptor>` (required), `--extension <display/name>` (default `Core`) or `--extension-id`, `--settings '<json>'` or `--settings @path.json`, `--order`, `--rule-order`, `--timeout`, `--delay-next {true,false}`, `--negate {true,false}`, and `--match-by {name,delegate_descriptor_id}`. Existing components are matched by `--match-by` and only changed attributes are patched; the JSON result reports `component.action` (`create`/`update`/`unchanged`) and `component.changed_attributes`. An unknown `--rule-id` or `--extension` exits `1` with a clean error message rather than a traceback.
- wrapper entrypoint example:

```python
from pathlib import Path

import config
from megaton_lib.audit.providers.tag_config import analysis_tags_workspace_main

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if __name__ == "__main__":
    analysis_tags_workspace_main(
        project_root=PROJECT_ROOT,
        account_hints=config.ACCOUNT_HINTS,
        known_accounts=("account-c",),
        credentials_candidates=[PROJECT_ROOT / "key/adobe_credentials.json"],
        token_cache_dir=PROJECT_ROOT / "key",
        account_default="account-c",
        org_id=config.ADOBE_ORG_ID,
    )
```

#### `gtm_export_main(...)`

- resolves container ID from `--container-id`, `container_public_id=...`, or `GTM_CONTAINER_PUBLIC_ID`
- accepts `--resources` or `GTM_EXPORT_RESOURCES`
- defaults output to `gtm/<container_id>` under the chosen project root

### Adobe Tags Build Workflow Helpers (`megaton_lib.audit.providers.tag_config`)

| Function | Description |
|---|---|
| `collect_changed_resources(config, root, dry_run, allow_stale_base=False)` | Apply exported sidecars, collect changed rule / data-element origins, and enforce stale-base conflict checks |
| `run_build_workflow(config, ..., apply, verify_asset_url=None, markers=None, re_export_resources=None, allow_stale_base=False, verify_retries=5, build_wait_timeout=300, build_poll_interval=5)` | Apply changes, refresh library revisions, build, wait for completion, optionally verify, then re-export |
| `verify_build_markers(asset_url, markers, max_retries=5)` | Search the built asset corpus for marker strings with retry/backoff for CDN propagation |

Notes:

- `run_build_workflow(...)` waits for the Adobe Tags build to reach a terminal status before returning
- the default Step 5 re-export scope is `rules,data-elements`; override with `TAGS_REEXPORT_RESOURCES`
- returns `0` for success, dry-run, or no-op
- returns `2` when the build completes in a non-success terminal state
- returns `3` when marker verification fails after a successful build
- CLI exits `4` on stale-base conflicts unless `--allow-stale-base` is used
- raises `ValueError` when `markers` are provided without `verify_asset_url`

### Adobe Tags Sync Helpers (`megaton_lib.audit.providers.tag_config`)

| Function | Description |
|----------|-------------|
| `slugify_component_name(name)` | Convert component names to stable ASCII slugs for file matching |
| `find_component_id(code_file)` | Resolve Reactor component/data-element ID from exported custom-code file path |
| `find_data_element_id(settings_file)` | Resolve a data-element ID from an exported `*.settings.json` sidecar |
| `get_component_settings(config, component_id)` | Fetch one rule component or data element with parsed Reactor settings |
| `apply_component_settings(config, component_id, new_settings, dry_run=True)` | PATCH full settings for one rule component or data element |
| `delete_resource(config, resource_id, dry_run=True)` | Delete a rule component or data element via the Reactor API |
| `remove_library_resources(config, library_id, resource_type, resource_ids, dry_run=True)` | Remove resource revisions from a library relationship |
| `apply_custom_code_tree(config, root, dry_run=True)` | Apply all exported `*.custom-code.*` files under a property tree |
| `apply_data_element_settings_tree(config, root, dry_run=True)` | Apply exported data-element `*.settings.json` sidecars via direct Reactor PATCH |
| `apply_exported_changes_tree(config, root, dry_run=True)` | Apply both custom-code sidecars and data-element settings sidecars under a property tree |

### Adobe Tags Library-Scope Workspace Helpers (`megaton_lib.audit.providers.tag_config.workspace`)

These helpers are intended for analysis-repo wrappers that want a safer day-to-day
Adobe Tags workflow than raw full-property export/apply.

| Function | Description |
|---|---|
| `checkout_library_scope(config, root, library_id, force=False, snapshot_workers=None)` | Destructively overwrite local managed files from the current remote library scope; if managed local files already exist, callers should require `force=True` |
| `pull_library_scope(config, root, library_id, snapshot_workers=None, summary_only=False, verbose=False)` | Non-destructively sync remote-only library-scope changes into local files |
| `status_library_scope(config, root, library_id, since_pull=False, summary_only=False, verbose=False, snapshot_workers=None)` | Report library-scope drift without mutating local files; `since_pull=True` uses only local baseline files and makes no Adobe API calls |
| `add_to_library_scope(config, root, library_id, from_paths, apply)` | Resolve local exported new resources from paths and explicitly add them to the library |
| `push_library_scope(config, root, library_id, apply, verify_asset_url=None, allow_stale_base=False, skip_build=False, markers=None, snapshot_workers=None)` | Guarded PATCH + library refresh + optional build flow for existing in-library resources |
| `build_library_scope(config, library_id, verify_asset_url=None, markers=None)` | Build-only helper for one Adobe Tags library |
| `full_export_property(config, output_root, resources=None)` | Export a full property mirror to a non-canonical output path |
| `list_workspace_conflicts(root)` | Read `.tag-conflicts.json` for wrapper `tags conflict --list --format json` commands |
| `render_workspace_conflict(root, path)` | Render saved conflict diffs for wrapper `tags conflict --show <path>` commands |
| `resolve_workspace_conflict(root, path, use, apply=False)` | Resolve one saved conflict by keeping local text or writing saved remote/baseline text; dry-run by default |
| `workspace_result_exit_code(result)` | Return the stable process exit code for a workspace result dict |

Notes:

- these helpers assume the analysis repo treats **library membership** as the working scope
- remote snapshot fetches use a bounded thread pool; default parallelism is 10 and can be adjusted with `TAGS_SNAPSHOT_WORKERS` or wrapper flags such as `--workers N` mapped to `snapshot_workers`
- ACCOUNT_A benchmark saturated around 20 workers for a roughly 170-resource library scope; keep the generic default at 10 and set `TAGS_SNAPSHOT_WORKERS=20` only in ACCOUNT_A-specific env/examples
- `checkout` is destructive and should require repo-local `--force` whenever managed local files already exist
- `pull` uses 3-way compare semantics:
  - remote-only drift is applied
  - local-only edits are kept
  - local+remote edits are left as conflicts
  - local files whose parent resources are outside the current library scope are reported with the user-facing label `outside_library_scope_files`, not as remote-removed files
- `status` should surface library-scope drift in both file counts and resource/type counts so migration-state repos are understandable
- `status` supports a fast local `since_pull` mode for repeated verification after local cleanup; use normal remote status when remote drift matters
- baseline manifests store `baseline_text` for managed resources so conflict artifacts can render true baseline/local/remote diffs
- remote `pull` / `status` writes `.tag-conflicts.json` when conflicts are found; wrappers can expose `tags conflict --list`, `tags conflict --show <path>`, and `tags conflict --resolve <path> --use local|remote|baseline --apply` from that artifact
- wrappers can implement `--format json` by emitting the returned result dict to stdout; workspace progress and summaries are written to stderr so JSON stdout stays clean
- `summary_only=True` prints counts without warnings/next hints, and non-verbose outside-scope warnings are grouped by resource type
- workspace result JSON includes stable top-level keys such as `schema_version`, `command`, `ok`, `exit_code`, `severity`, `summary`, `details`, `next`, and `elapsed`; `mode` is included when a command has a meaningful variant
- workspace exit code contract: `0` ok, `1` wrapper/runtime error, `2` conflicts, `3` stale remote or remote-removed-with-local-edits, `4` outside-library-scope resources/files
- `mode` is command-specific: `status` uses `remote` or `since_pull`; `push` uses `dry_run`, `skip_build`, or `apply`; conflict resolve uses `resolve`; commands without a distinct variant omit `mode`
- `schema_version=1` is additive-compatible: consumers should ignore unknown fields. If a future change removes or renames existing fields, bump to `schema_version=2`; wrappers should support v1 until their minimum `megaton_lib` version requires v2
- `add` and `push` are intended to be compare-and-abort workflows
- `push` should not auto-add non-member origins; analysis repos should keep that explicit via `add`
- dry-run `push` reports outside-scope local resources as result JSON with exit code `4`; apply mode still aborts before mutation
- each helper prints step progress plus `Summary / Warnings / Next`

#### Validation Auth Profiles

Use auth profiles when one local JSON file stores multiple named login credentials or tenant settings for validation flows.

Accepted store shapes:

```json
{
  "profiles": {
    "stg": {"username": "user@example.com", "password": "secret"},
    "prod": {"username": "user2@example.com", "password": "secret2"}
  }
}
```

or a flat mapping:

```json
{
  "stg": {"username": "user@example.com", "password": "secret"},
  "prod": {"username": "user2@example.com", "password": "secret2"}
}
```

Example:

```python
from megaton_lib.validation import resolve_auth_profile

profile = resolve_auth_profile(
    "credentials/storefront_profiles.json",
    "stg",
    required_fields=("username", "password"),
)
```

### Adobe Target Recommendations Helpers (`megaton_lib.audit.providers.target`)

| Function | Description |
|----------|-------------|
| `AdobeTargetClient(...)` | Authenticated Target REST client with retry / re-auth helpers |
| `export_recs(client, output_root, ..., prune=False)` | Export recommendations resources with optional per-resource filters |
| `apply_recs(client, source_root, ..., dry_run=True)` | Diff local exported resources against remote state and apply changes |
| `export_feeds(client, output_root, ...)` | Export feed definitions with sensitive-field redaction |
| `detect_getoffer_scope(delivery_payload)` | Detect Recommendation scope hints from delivery payloads |
| `export_getoffer_scope(client, output_root, ...)` | Export a narrowed Recommendations snapshot based on detected scope |

Notes:
- `export_recs(..., prune=True)` is only allowed for full unfiltered exports; filtered exports raise a `ValueError` because prune would delete files outside the queried subset
- design updates are applied with `PUT`, and criteria updates use subtype `PUT` when a specific criteria endpoint is available
- design sidecars are resolved from both flat layouts (`<id>.html`) and `code/<stem>.html` style layouts during apply

### Adobe Target Activity Helpers (`megaton_lib.audit.providers.target`)

| Function | Description |
|----------|-------------|
| `parse_ids(raw)` | Parse comma-separated activity IDs into `list[int]` |
| `resolve_activity_ids(index_path, raw_ids="")` | Resolve activity IDs from explicit input or exported `index.json` |
| `fetch_activity(client, tenant_id, activity_id)` | Fetch one activity detail JSON (AB or XT/options) |
| `export_activities(client, tenant_id, output_root, activity_ids)` | Export selected Target activities and write `index.json` |

### Adobe Analytics Classifications (`megaton_lib.audit.providers.analytics`)

| Symbol | Description |
|---|---|
| `ClassificationsClient(auth, company_id, ...)` | Adobe Analytics Classifications API client for dataset discovery, export, import, and verify flows |
| `print_verify_results(results)` | Print `verify_column()` output as a compact table |

#### `ClassificationsClient`

| Method | Description |
|---|---|
| `find_dataset_id(rsid, dimension)` | Resolve the classification dataset ID for one exact dimension name |
| `create_export_job(dataset_id, ...)` | Start an export job |
| `download_export_file(job_id)` | Download the TSV for a completed export job |
| `export_classification(dataset_id, ...)` | Export TSV with create → poll → download |
| `create_import_job(dataset_id, notification_emails=None, notification_states=None, ...)` | Start an import job, optionally requesting Adobe email notifications |
| `upload_file(job_id, content, ...)` | Upload TSV content or a local file path |
| `commit_job(job_id)` | Commit an import job |
| `import_classification(dataset_id, content, notification_emails=None, notification_states=None, ...)` | Import TSV with create → upload → commit and return the import job ID |
| `import_classification_chunked(dataset_id, content, notification_emails=None, notification_states=None, ...)` | Split TSV content into row chunks and create one import job per chunk |
| `get_classification_columns(dataset_id)` | Discover current classification column names from an export header |
| `export_column_as_dict(dataset_id, column)` | Return `{Key: value}` mapping for one column |
| `verify_column(rsid, dimension, column, expected)` | Compare expected values against current AA values |

Import notification notes:

- `notification_emails` accepts a sequence of email addresses. Empty values are ignored.
- `notification_states` defaults to `completed`, `failed_validation`, and `failed_processing` when emails are provided.
- `import_classification()` and `import_classification_chunked()` forward notification settings to every created import job.

Example:

```python
from megaton_lib.audit.providers.adobe_auth import AdobeOAuthClient
from megaton_lib.audit.providers.analytics import (
    ClassificationsClient,
    print_verify_results,
)

auth = AdobeOAuthClient()
client = ClassificationsClient(auth=auth, company_id="example-commerce1")

results = client.verify_column(
    rsid="example-commerce-all",
    dimension="evar29",
    column="関係者",
    expected={
        "A100012345": "社員",
        "A100067890": "業者",
    },
)
print_verify_results(results)
```

### Adobe Analytics Data Warehouse (`megaton_lib.audit.providers.analytics.dw`)

| Symbol | Description |
|---|---|
| `AdobeDataWarehouseClient(auth, company_id, ...)` | Adobe Analytics Data Warehouse scheduled request API client |
| `build_adobe_auth(...)` | Build shared Adobe OAuth auth from explicit args, creds file, and env fallback |
| `build_dw_client(company_id, ...)` | Build `AdobeDataWarehouseClient` from Adobe credential inputs |
| `find_template_requests(client, ...)` | Search scheduled request summaries by `rsid`, created/updated date, status, and name/owner filters |
| `resolve_template_request(client, ...)` | Resolve one template request detail by UUID or filtered search |
| `summarize_template_detail(template_detail)` | Build a compact template summary for CLI/display use |
| `build_cloned_request_body(template_detail, ...)` | Build a create/update payload from one template detail payload |
| `create_request_from_template(client, ...)` | Create one scheduled request from a template |
| `bulk_create_requests_from_template(client, ...)` | Create or preview multiple scheduled requests from one template |

#### `AdobeDataWarehouseClient`

| Method | Description |
|---|---|
| `list_scheduled_requests(rsid, ...)` | List scheduled request summaries for one RSID |
| `get_scheduled_request(scheduled_request_uuid)` | Fetch one scheduled request detail payload |
| `create_scheduled_request(body)` | Create one scheduled request |
| `update_scheduled_request(scheduled_request_uuid, body)` | Update one scheduled request |
| `list_reports(...)` | List generated report metadata |
| `get_report(report_uuid)` | Fetch one generated report metadata payload |
| `resend_report(report_uuid)` | Request resend for one generated report |

#### Template discovery notes

- `rsid` is required for scheduled request listing
- date filters on list APIs target request `createdDate` / `updatedDate`, not report target range
- if more than 100 requests share the same `updatedDate`, template discovery stops with an explicit error because the Adobe list API exposes `limit` but no safe page cursor for that tie bucket
- if you need to distinguish by report range, output basename, or segment, fetch the detail payload and inspect:
  - `request.reportParameters.reportRange`
  - `request.outputFile.outputFileBasename`
  - `request.reportParameters.segmentList`
  - `delivery.exportLocationUUID`

#### CLI

Module entrypoint:

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli ...
```

Examples:

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --company-id example-commerce1 \
  --find-template \
  --rsid example-commerce-all \
  --name-contains tmpl_step_ \
  --updated-after 2026-01-01T00:00:00Z
```

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --company-id example-commerce1 \
  --describe-template \
  --scheduled-request-uuid 12345678-90ab-cdef-1234-567890abcdef
```

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --manifest input/dw_manifest.json \
  --dry-run
```

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --manifest input/dw_manifest.json \
  --create
```

Notes:

- the first scheduled request must already exist in Adobe UI
- create flows require `exportLocationUUID`, which is obtained from the template request detail payload
- daily operations should prefer a fixed template UUID; search mode is mainly for bootstrap and investigation
- `--describe-template` accepts either `--scheduled-request-uuid` or an `--rsid` plus search filters

### Adobe Analytics Cloud Locations (`megaton_lib.audit.providers.analytics.cloud_locations`)

Provision and inspect Adobe Analytics Cloud Accounts / Locations (the GCS
export targets used by Data Warehouse). The `ensure_*` helpers are idempotent
and refuse to mutate a resource whose key fields differ from the request.

| Symbol | Description |
|---|---|
| `AdobeCloudLocationsClient(auth, company_id, ...)` | REST client for Cloud Accounts and Locations (retry/backoff, 401 refresh) |
| `build_cloud_locations_client(company_id, ...)` | Build the client from Adobe credential inputs (reuses `dw.runtime` auth) |
| `create_gcp_account(client, ...)` / `create_gcp_location(client, ...)` | Create one GCP Cloud Account / Location |
| `ensure_gcp_account(client, ..., dry_run=False)` | Reuse a matching GCP account or create one; errors on project_id mismatch |
| `ensure_gcp_dw_location(client, ..., dry_run=False)` | Ensure a GCP account + DATA_WAREHOUSE location; errors on bucket/prefix mismatch |
| `build_gcs_iam_command(bucket, service_account_email, ...)` | Build (never run) the `gcloud` IAM-binding command granting Adobe write access |

CLI (`python -m megaton_lib.audit.providers.analytics.cloud_locations.cli`):

```bash
# list (read-only)
... --company-id omronc0 --list-accounts --type gcp
... --company-id omronc0 --list-locations --application DATA_WAREHOUSE

# ensure a GCP account + DW location (dry-run by default; --apply to create)
... --company-id omronc0 --ensure-gcp-dw-location \
  --account-name 'Shimizu GCS' --gcp-project-id ajuma-8 \
  --location-name 'ACCOUNT_B AA DW' --bucket account-b-aa --prefix cx-v2/dw/ --apply
```

Notes:

- `--ensure-gcp-dw-location` is **dry-run by default**; pass `--apply` to perform the create. The JSON result reports `mode`, `applied`, and `account_created` / `location_created`.
- In dry-run, if the account does not exist yet the location cannot be checked without it, so both are reported as planned creates (`note` explains the two-step flow).
- The IAM command is only **printed**, never executed; run it separately to grant the Adobe service account write access to the bucket.

---

## megaton API

This is the terse **reference** for the megaton query API — operator tables,
common dimension/metric names, and behavioral caveats. For the Python **usage
idiom** (notebook facade imports, chain recipes, report scaffold) see
[PYTHON_API.md](PYTHON_API.md); the full `mg.*` method and chain-method
reference lives in
[megaton/docs/api-reference.md](../../megaton/docs/api-reference.md).

### Initialization

High-level entry (`get_ga4()` / `get_gsc()`, auto credential + property/site
routing) is documented in [PYTHON_API.md](PYTHON_API.md). Low-level init when a
caller needs an explicit service-account path:

```python
from megaton import start
from megaton_lib.credentials import resolve_service_account_path
mg = start.Megaton(resolve_service_account_path(), headless=True)
```

### GA4 query spec

`mg.report.run(d=[...], m=[...], filter_d=..., sort=..., show=False)` returns a
chainable `ReportResult` (`.df` for the DataFrame). See PYTHON_API.md for the
chain idiom; the dimension/metric names, filter, and sort spec below apply to
both the Python call and params-style configs.

#### Dimensions / Metrics

```python
# Basic: list of strings
d = ["date", "sessionDefaultChannelGroup"]
m = ["sessions", "activeUsers"]

# Rename columns: tuple (API_name, display_name)
d = ["date", ("sessionDefaultChannelGroup", "channel")]
m = [("sessions", "sessions_count"), ("activeUsers", "uu")]
```

**Common dimensions:**

| API Name | Description |
|----------|-------------|
| `date` | Date |
| `sessionDefaultChannelGroup` | Channel (Organic Search, etc.) |
| `sessionSource` | Source |
| `sessionMedium` | Medium |
| `pagePath` | Page path |
| `landingPage` | Landing page |
| `deviceCategory` | Device (desktop/mobile/tablet) |
| `country` | Country |

**Common metrics:**

| API Name | Description |
|----------|-------------|
| `sessions` | Sessions |
| `activeUsers` | Active users |
| `newUsers` | New users |
| `screenPageViews` | Page views |
| `bounceRate` | Bounce rate |
| `averageSessionDuration` | Average session duration |
| `conversions` | Conversions |

#### Filter Syntax

String format: `<field><operator><value>`, semicolon-separated for AND.

```python
filter_d="sessionDefaultChannelGroup==Organic Search;country==Japan"
filter_m="sessions>100"  # Metric filter
```

| Operator | Description | Example |
|----------|-------------|---------|
| `==` | Equals | `country==Japan` |
| `!=` | Not equals | `country!=Japan` |
| `=@` | Contains | `pagePath=@/blog/` |
| `!@` | Not contains | `pagePath!@/admin/` |
| `=~` | Regex match | `pagePath=~^/products/` |
| `!~` | Regex not match | `pagePath!~/test/` |
| `>`, `>=`, `<`, `<=` | Numeric | `sessions>100` |

#### Sort Syntax

String format. Prefix `-` for descending.

```python
mg.report.run(d=["date"], m=["sessions"], sort="date", show=False)       # Ascending
mg.report.run(d=["date"], m=["sessions"], sort="-sessions", show=False)  # Descending
```

#### ReportResult Methods

The chainable `ReportResult` method reference (`.group`, `.to_int`, `.categorize`,
`.month_key`, `.select`, …) is maintained in megaton itself — see the
[ReportResult メソッドチェーン](../../megaton/docs/api-reference.md#reportresult-メソッドチェーン)
section of `megaton/docs/api-reference.md` (single source of truth). For the
notebook-facing idiom and equivalence recipes, see [PYTHON_API.md](PYTHON_API.md).

### Search Console query spec

`mg.search.run(dimensions=[...], limit=25000, dimension_filter=[...])` returns a
chainable `SearchResult` (`.df` for the DataFrame). See PYTHON_API.md /
megaton api-reference for the chain idiom; the filter operators and
dimension/metric names below are the reference.

**Filter:**
```python
mg.search.run(
    dimensions=["query", "page"],
    dimension_filter=[
        {"dimension": "query", "operator": "contains", "expression": "keyword"},
    ]
)
```

| Operator | Description |
|----------|-------------|
| `contains` | Contains |
| `notContains` | Not contains |
| `equals` | Equals |
| `notEquals` | Not equals |
| `includingRegex` | Regex match |
| `excludingRegex` | Regex not match |

**Dimensions:** `query`, `page`, `country`, `device`, `date`
**Metrics:** `clicks`, `impressions`, `ctr` (0-1), `position`

#### SearchResult Methods

The chainable `SearchResult` method reference (`.decode`, `.clean_url`,
`.filter_clicks`, `.categorize`, …) is maintained in megaton itself — see the
[SearchResult メソッドチェーン](../../megaton/docs/api-reference.md#searchresult-メソッドチェーン)
section of `megaton/docs/api-reference.md` (single source of truth).

### Google Sheets

- Notebook facade helpers (`read_sheet_table` / `save_sheet_table` /
  `upsert_or_skip`) — see [PYTHON_API.md](PYTHON_API.md) §4.
- The native `mg.*` Sheets methods (`mg.save.to.sheet`, `mg.append.to.sheet`,
  `mg.upsert.to.sheet`, `mg.sheet.cell/range`, `mg.sheets.list/create/delete`)
  are documented in [megaton/docs/api-reference.md](../../megaton/docs/api-reference.md).
- Low-level batchUpdate request builders live in `megaton.gsheet_lowlevel`
  (re-exported via `megaton_lib.gspread_lowlevel` for compatibility; see the
  Direct-gspread helpers table above).

### BigQuery

For params-style GA4/GSC/AA/BQ execution, use `megaton_lib.query_runner` or
`scripts/query.py`. For legacy/high-level BigQuery reads and UI/CLI save
compatibility, use `megaton_lib.megaton_client.query_bq()` and `save_to_bq()`.
For native-client jobs that already own a `google.cloud.bigquery.Client`, use
`megaton_lib.bigquery_utils`.

`bigquery_utils.count_rows(where_sql=...)` inserts `where_sql` as trusted SQL
text; keep user values in bind parameters via `params`. `ensure_table()`
returns `created: true` only when a table was newly created, not when an
existing table was verified.

```python
bq = mg.launch_bigquery("my-gcp-project")

# Query
df = bq.run("SELECT * FROM `project.dataset.table` LIMIT 100", to_dataframe=True)

# Browse
bq.datasets                    # ['dataset1', 'dataset2']
bq.dataset.select("my_dataset")
bq.dataset.tables              # ['table1', 'table2']
```

---

## Streamlit UI Behavior

### Query Execution UX

- Clicking **Run** switches the button label to `Running...` and disables repeat clicks until completion
- Sidebar shows a fetching status while query execution is in progress

### Chart Tab

- Supports `X Axis`, `Y Axis`, and optional `Series`
- If a datetime-like column exists (for example `date`), it is preselected as default `X Axis`
- `Y Axis` candidates are numeric columns only
- When `Series` is set, chart data is pivoted (`index=X`, `columns=Series`, `values=Y`) with `sum` aggregation
- If series cardinality is high, only top 20 series are shown (with an in-app notice)

---

## Authentication

### Service Account JSON

- Location: `credentials/` directory
- Git: excluded (`.gitignore`)
- Recommended: set `MEGATON_CREDS_PATH` env var (file or directory containing JSON)

### Resolution Rules

**GA4 / GSC (via Megaton):**

Since 0.48.0 (Megaton >=2.9.0), a direct `external_account`/WIF file in
`MEGATON_CREDS_PATH` is selected alone. If that variable is unset, a direct WIF
file in `GOOGLE_APPLICATION_CREDENTIALS` is selected alone instead. This supports
`google-github-actions/auth@v3` with `workload_identity_provider` and
`service_account`; do not copy its temporary credential file into a key directory.
Directories and store fallback still scan only service-account keys. Other ADC
file types and unreadable ADC paths do not change discovery. An explicit
`MEGATON_CREDS_PATH` file/directory/store selector keeps precedence.
`query_ga4_with_credentials(credentials_path=...)` also accepts WIF files.
The shared credential builder delegates WIF loading/refresh to Megaton with the
caller's scopes; failed WIF authentication stops without switching credentials.
After environment changes, call `reset_registry()` before using cached clients.


`get_ga4(property_id)` / `get_gsc(site_url)` auto-select credentials:
Explicit `MEGATON_CREDS_PATH=store:<sa-name>` resolves exactly one named store
key before these file/directory rules; missing names fail without fallback.

1. `MEGATON_CREDS_PATH` points to a file → use that file
2. `MEGATON_CREDS_PATH` points to a directory → `*.json` files (sorted by filename)
3. Not set → use `credentials/` if it exists in current working directory
4. If not found, walk up parent directories for `credentials/`
5. If still not found, fallback to `credentials/` next to this package (`megaton-app/credentials/`)
6. If no `credentials/` directory exists anywhere above (an existing but empty one stops here), read the megaton credential store's service-account keys (`~/.config/megaton/sa/*.json` or `$MEGATON_HOME/sa`; requires megaton>=2.6.0). A machine set up with `megaton auth import --sa ...` then needs no per-repository key copies.

When keys come from a repository `credentials/` directory and some are not yet in the store, the app prints one `[megaton-app] hint:` line on stderr with the `megaton auth import` command. It never prints on stdout or in CI (`CI`, `GITHUB_ACTIONS`), and `MEGATON_HINTS=0` silences it. Keys the router selects itself do not trigger megaton's own "pass sa=" tip.

**BigQuery (native client):**

`query_bq()` uses `google.cloud.bigquery.Client` when `params` is provided or `force_native=True`:
1. `GOOGLE_APPLICATION_CREDENTIALS` if set
2. Otherwise, select from `MEGATON_CREDS_PATH` / `credentials/*.json`
   - `creds_hint` parameter matches filename substring
   - `credentials/` resolution follows the same order as GA4/GSC (CWD → parent walk → package-parent fallback)
   - Falls back to first candidate

Example:

```python
df = query_bq(
    "my-project",
    "SELECT 1",
    location="asia-northeast1",
    force_native=True,
    creds_hint="example-site",
)
```

### In Notebooks

```python
from megaton_lib.notebook import init; init()
```

`init()` searches upward for `credentials/` to resolve project root and set `MEGATON_CREDS_PATH`.

### Verify Resolution

```python
from megaton_lib.megaton_client import describe_auth_context
info = describe_auth_context(creds_hint="corp")
# info["resolved_bq_creds_path"], info["resolved_bq_source"]
```

---

## External Links

- [megaton on GitHub](https://github.com/mak00s/megaton)
- [Streamlit Documentation](https://docs.streamlit.io/)

## Box artifact API contract

- `BoxArtifactClient`: expected_loginを必須照合。固定API/upload hostのみ。
- `upload_files_to_box_folder_via_api_sync`: normal folder URL、正確な子フォルダ名
  （最大2階層）、local file_paths。非文字列の子フォルダ名は認証・書込前に拒否。1ファイル50MiBまで。
  子フォルダ一覧は最大2,000件、全ページで同名を照合。
- 同名判定はNFC正規化とcasefoldで比較し、NFD/NFCを同一視します。
  バージョン更新時はBox上の既存名をそのまま保持します。読戻し検証にも同じ比較を使い、
  バッチの正規化後の同名ファイルは認証・書込前に拒否します。
- 同一SHA1はskip。異なる同名ファイルは既定error、`existing_policy="version"`
  で既存IDへIf-Match版更新。新規POST409を版更新へ自動変換しません。
- write後のID/name/parent/SHA1を読み戻し確認。Timeout/5xx/不正write応答は
  `write_outcome_unknown`、自動再送・UI fallbackなし。
  バッチはtransactionではなく途中まで完了し得ます。共有リンク失敗もupload後に
  起こり得ます。共有リンク失敗は例外にせず `shared_link_status=failed` /
  `shared_link_error` とupload済みIDを返します（folderは `folder_` prefix）。
  upload本体の失敗は従来どおり停止し、Box上の内容確認後に再開します。
- 結果は既存UIのupload/file/folder shared linkキーを維持し、file_id/sha1/
  upload_status（created/versioned/skipped_identical）を追加。
- 互換の `shared_link()` / uploadバッチでは既存リンクを要求access一致時のみ再利用し、
  新リンクはinvitedのみ。
  company/openは既存リンク再利用の指定として受け付けます。新規作成・権限拡大は
  拒否し、upload結果に共有リンク失敗を記録します。upload成功と共有成功を混同しません。
- `ensure_shared_link(kind, item_id, access, *, min_valid_for_seconds, allow_company=False)`:
  納品物の共有リンクを確保し、`url/access/effective_access/unshared_at/permissions`、
  `valid/reason/remaining_seconds/action` を返します。`min_valid_for_seconds` は
  非負整数の必須引数（例：7日なら `7 * 24 * 60 * 60`）、固定の期限間近基準はありません。
  `action` は `reused/created/extended/recreated`。
  十分な既存リンクは書込なしで再利用。新規・更新のcompanyリンクは、その呼出しで
  `allow_company=True` とクライアントの `allow_write=True` が必要です。
  新規openリンクや既存リンクの共有範囲の変更は拒否します。
- 期限切れ・残存期間不足なら、最初に `unshared_at` のみを更新します（秒単位へ切上げ）。
  読戻しでURL維持・effective_access・残存期間を確認します。確定した400/409/422の拒否、
  または延長後も残存期間不足の場合だけ、同じitemのリンクを解除・読戻し・再作成します。
  再作成では期限を送らず企業ポリシーの実際の `unshared_at` を検証します。
  companyリンクの既知の `can_download/can_edit` は維持・読戻し確認します。
  再作成後も期限が要求未満なら失敗し、再送しません。再作成は旧URLを無効にし得ます。
- 共有リンクの各書込みは直前のETagによるIf-Matchで保護します。
  ETagなし、URLの競合変更、401/403/429/412、Timeout/5xx/不正write応答、読戻し失敗では停止し、
  自動再作成しません。解除後に作成が失敗した場合はリンクが無い可能性があります。
  結果不明時には読取検証だけを行い、ensureを自動再実行しないでください。
- `verify_shared_link(kind, item_id, access, *, min_valid_for_seconds)`:
  GETのみ。メール下書きの直前などに呼び、`valid` を必ず確認してください。
  `reason` は `ok/missing/expired/expiring/access_mismatch/invalid_metadata`。
  `effective_access` が要求と一致し、URLが存在し、期限前かつ必要残存期間以上であることを検証。
  明示的な `unshared_at=null` は期限なし、フィールド欠落や不正な日時は不明として拒否します。
  時刻はtimezone付き日時として比較。HTTP/通信の失敗は例外で、正常な「リンクなし」と区別します。
  GETによる所有者側メタデータの検証であり、宛先本人のログイン・アクセス権までは検証しません。
- 既存 `shared_link()` とuploadバッチの共有リンク処理は互換のURL文字列／invited既定を維持します。
  期限の確認・更新には上記の新APIを明示的に使用してください。新APIのcompany許可を
  既存バッチへ暗黙に引き継ぎません。
- URLは通常のBox hostに加え企業サブドメイン（例 `example.box.com`）に対応。
  共有URLのquery/fragmentはヘッダーに含めず、Bearerは固定API hostにのみ送ります。
- `download_from_box_via_api`: file URL/shared URLまたはfolder URL。
  folderはexpected_folder_file_names必須、正確に一致するfileのみZIPへ束ねる。
  合計250MiB、既存のZIP出力は内容取得前に拒否し、最終確定時にも上書きしません。
  SHA1/size確認後にlocal確定。
  HTTPS Box CDNへのredirectだけ許可し、Bearer/cookieをCDNへ渡さない。
- HTTPエラーは安全なcodeのみ。レスポンス本文・秘密を例外に含めない。
  401/403/429は停止して明示復旧（自動retryなし）。


## Target audience diagnostics

- Module/CLI: `megaton_lib.target_audience` (`validate`, `snapshot`, `probe`, `token-store`).
- Consumer entrypoint: `main(adobe_config_default=..., company_default=..., private_root=...,
  token_store=None, token_reader=None)`. A supplied `private_root` restricts output/token-state
  locations. `token_store(service, account)` / `token_reader(service, account)` are the
  consumer's secret-storage adapter; `valid_debug_token(value)` checks the token shape.
- `AdobeOAuthClient(token_cache_file=None)` and `AdobeOAuthConfig(token_cache_file=None)`
  disable persistent token caching without changing existing cache defaults.
- Results: `completed`, `executionMode`, `tagsOverride`, `snapshot`, anonymized `results`,
  `counts`, `activityCounts`, `elapsedSeconds`, `settingsChanged`, `aaBeaconsSent`,
  `notificationsSent`. Membership and condition values are true/false/null; null is
  unavailable evidence. Each result has `profileChanged: false` and `profileTouched`
  (timestamps changed, values did not). `completed` means the check finished, not delivery succeeded.
- Failures exit nonzero and use a safe code (no raw response body). Partial results
  remain private; `debug_authorization_failed`, `aam_membership_unavailable`,
  `aam_membership_lists_disagree`, `profile_changed_stop` and expiry/cutoff errors
  stop the batch. No automatic mutation, token renewal or retry of delivery POSTs.
- Output files are written atomically (owner-only temp file, then replace); symlink
  destinations are refused. Malformed case fields stop with their validation code.

## Collection receipt validation

`megaton_lib.validation.collection_receipts` (0.47.0+) provides
`CollectionReceipts` for browser validation consumers. Register each collection
request with its decoded event names and optional stream, then record the
response or network failure using the same request object. `require(events,
stream=...)` requires every matching request to have a 2xx response; a different
event's success, pending response, or HTTP error cannot satisfy it. Batched
events share their request outcome. A redirect hop (`request.redirected_from`
pointing to a registered request) joins the original record, so the final response
decides; a 3xx without a followed redirect stays an HTTP error. A hop registered
under a different `stream` fails the record with `collection_redirect_stream_changed`
(a hop with `stream=None` inherits the original stream). `records` exports only opaque request IDs,
allowlisted event names, stream, status and failure flags, never payloads,
identity values or request URLs.

Use `receipts.attach(page, classify_request)` to observe browser request, response
and failure events together. The classifier returns `(event_names, stream)` for
collection requests or `None` otherwise. Redirects of tracked requests are observed
even when their new endpoint is unclassified; those inherit the original stream.
An explicitly different stream makes the receipt fail. Do not register receipts
only inside routing handlers: those do not see subsequent redirect hops.

`named_events(body, allowlist)` reads JSON, nested JSON strings and form data.
Unrecognized or encoded payloads yield no event evidence and fail closed when
the caller requires receipt. HTTP receipt does not establish downstream report
storage or UI display.

## GSC performance scope (generative AI)

The params CLI (`python scripts/query.py --params request.json --output result.csv`)
and `query_runner` accept these GSC-only fields: `scope` (`overall`, default, or
`generativeAi`), `type` (default `web`), `data_state` (default `final`), and
`aggregation_type` (default `auto`). `scope` is not an authentication scope.
Generative AI supports `web/webMultimodal/discover`, `date/page/country/device`
grouping and `page/country/device` filters, with history starting 2026-05-18.
Query/position and unsupported dimensions/types are rejected before authentication.
Missing position is not reported as zero. All three output metrics are
`clicks/impressions/ctr`; existing overall callers retain their old request shape.

```json
{"schema_version":"1.0","source":"gsc","site_url":"https://example.com/",
 "date_range":{"start":"2026-11-01","end":"2026-11-30"},
 "dimensions":["date"],"scope":"generativeAi","type":"web",
 "data_state":"final","aggregation_type":"auto",
 "filter":"page:contains:https://example.com/jp/","limit":100000}
```

`query_gsc(..., scope="generativeAi", type="web")` passes this contract to
`megaton.query` and the GSC service. A core with the `generativeAi/v1` contract
(`megaton.gsc_contract`) is required for new options; older unchanged overall
calls keep working. Empty dimensions request totals. Preserve API pagination
metadata, and compare matching independent totals to detect top-row omissions.

Until the core contract is released, checkout installs use `pip install -r requirements.txt`:
that file pins the required core commit. Package metadata keeps `megaton>=2.9.0`
for existing overall consumers; installing the package without the pinned core does
not enable the new options and reports an explicit upgrade error.

Official contracts: [AI performance](https://developers.google.com/search/blog/2026/12/search-console-api-ai-platforms),
[Search Analytics query](https://developers.google.com/webmaster-tools/v1/searchanalytics/query).
