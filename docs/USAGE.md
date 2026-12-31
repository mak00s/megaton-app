# 使い方ガイド

GA4 / Search Console / Adobe Analytics / BigQuery のデータを取得・加工・可視化するためのツールキット。
3つのインターフェースから同じデータにアクセスできる。

```
              GA4 / GSC / AA / BigQuery
                     |
              megaton ライブラリ
                     |
    +----------------+----------------+
    v                v                v
 Notebook          CLI            Streamlit
 対話的分析      バッチ/自動化     ブラウザUI
```

| インターフェース | 向いている用途 |
|-----------------|--------------|
| **Notebook** | 探索的な分析、可視化、レポート開発 |
| **CLI** | 定期実行、バッチ処理、AI Agent からの利用 |
| **Streamlit UI** | パラメータを調整しながらの対話的分析 |

---

## セットアップ

### 必要なもの

- Python 3.11+
- GCP サービスアカウント JSON（GA4 / GSC / BQ の API アクセス権限付き）
- Adobe Analytics 利用時は `credentials/` の Adobe OAuth JSON か `ADOBE_CLIENT_ID` / `ADOBE_CLIENT_SECRET` / `ADOBE_ORG_ID`

### インストール

`pip install -e .` で install されるのは共有ライブラリ `megaton_lib`。
`scripts/` と `app/` は console script として install されず、この repo の checkout から実行する。

```bash
# Streamlit / scripts / notebooks / validation / tests を含むローカル開発用
pip install -r requirements.txt

# analysis repo などから megaton_lib だけを使う場合
pip install -e .

# 必要な依存だけを選ぶ場合
pip install -e ".[ui]"
pip install -e ".[notebook,google]"
pip install -e ".[validation]"

# credentials/ にサービスアカウント JSON を配置
# 複数ファイル可（property_id / site_url で自動ルーティング）
# Adobe OAuth JSON も配置可（company_id で自動ルーティング）
```

### Stored User OAuth

既存の認証ストアは `megaton auth list` で確認する（megaton>=2.6.0）。
Docs/Gmail/GTMは必要scopeを持つ既存tokenを `--account <alias|email>` で選択できる。
scopeが不足する場合は明示的な再認可が必要で、自動拡張やSAへの切替はしない。

```bash
python -m megaton_lib.docs_edit --account reader@example.com get DOCUMENT_ID
python -m megaton_lib.gmail_draft get --account reader@example.com --draft-id DRAFT_ID
python -m megaton_lib.gtm_review containers --account reader@example.com --output output/containers.json
```

GTMは専用の許可scopeのみを受け付けるため、他API用scopeが混在するtokenは使用しない。
従来のtokenファイル指定も維持する。認証ストア選択・優先順位の詳細はREFERENCEを参照。
サービスアカウントは `MEGATON_CREDS_PATH=store:<sa-name>` で1件を明示選択できる。

### 動作確認

GA4/GSC同期クエリは既存のユーザーOAuthも明示指定できる（対話認証やSAへの自動切替なし）。

```bash
python scripts/query.py --params output/query.json --output output/result.csv \
  --google-account reader@example.com --quota-project example-project --json
```

対象プロパティの閲覧権限と、GA4は `analytics.readonly`、GSCは `webmasters.readonly` scopeが必要。
`--quota-project` はAPIを有効化済みの利用先を指定する。
GA4の `filter_d` は `==`、`!=`、`=~`（完全一致正規表現）をサポートする。
GSCは通常の `filter` 契約を使用する。APIが返す行の取得完了と、非公開検索語も含む全検索履歴の網羅性は別である。
一覧・非同期・batchおよびGA4/GSC以外のクエリとの組み合わせは拒否する。

```bash
# テストが通れば OK
python -m pytest -q

# GA4 プロパティ一覧が取れれば認証も OK
python scripts/query.py --list-ga4-properties
```

---

### GTMのユーザーOAuthによる読み取り専用レビュー

SAを登録せず、対象ユーザーが既に持つGTM権限で設定を取得する。
`python -m megaton_lib.gtm_review --help` が専用入口。従来のSAベースaudit/exportとは別経路で、
認証失敗時にSA・ADC・Chrome操作へ切り替えない。依存は `pip install -e ".[google]"`。

初回だけ、OAuthクライアントのGCP projectでTag Manager APIを有効にし、
「デスクトップアプリ」のクライアントJSONを共通 `credentials/` に置く。
テスト中のOAuthアプリは対象アカウントをテストユーザーに追加する。
既定の認可はGTM readonlyとアカウント確認用userinfo.emailのみ。
`auth --access edit` を明示した場合だけ、タグ/トリガー等とコンテナversionの編集権限も要求する。
公開・コンテナ削除・アカウント管理・ユーザー権限管理は要求せず、それらを含むtokenは拒否する。
編集用tokenでも、このレビューCLIがGTMを変更することはない。
クライアントJSONと専用tokenはGit対象外にし、Gmail/Docs tokenを流用しない。

```bash
# 初回認可のみブラウザを開く。本人がログイン・許可する。
# expected-emailは呼び出し元が選ぶ。保存前に実アカウントを確認する。
python -m megaton_lib.gtm_review auth \
  --client-secrets /absolute/shared/credentials/gtm_oauth_client.json \
  --token /absolute/shared/credentials/gtm_token.json \
  --expected-email YOUR_ACCOUNT

# 編集用認可は初回に --access edit を明示する。既存read tokenは自動昇格しない。
# 公開scopeは付与されない。実際の編集は別途、対象と変更内容の承認が必要。

# 以下はAPI読み取りのみ。tokenと出力は必ず明示する。
python -m megaton_lib.gtm_review containers \
  --token /absolute/shared/credentials/gtm_token.json \
  --expected-email YOUR_ACCOUNT --output output/gtm/containers.json

# inventoryに返ったnumeric pathを使う。複数対象は--container-pathを繰り返す。
python -m megaton_lib.gtm_review review \
  --token /absolute/shared/credentials/gtm_token.json \
  --expected-email YOUR_ACCOUNT \
  --container-path accounts/ACCOUNT_ID/containers/CONTAINER_ID \
  --output output/gtm/review.json
```

`auth`は既存tokenがあれば検証して再利用し、上書き・自動再認可しない。
失効・scope不足は停止し、明示的な再認可を新しい専用tokenパスで行う。
新tokenは本人確認後に0600で保存。通常の取得はtokenを読み取り、必要ならメモリ内で更新する。
レビューJSONには全workspaceの変更/競合と公開済みversionを保持する。
設定取得はコンテナの`features`に従い、タグ・トリガー・変数・フォルダ・テンプレート・
組み込み変数・clients・transformations・zones・Google tag configを対象とする。
非対応の種類は`unsupported_resources`に記録し、取得済みの空リストと区別する。
feature情報が欠落/不正、または対応する設定APIの取得に失敗した場合は停止し、既存出力を保つ。
競合解決・workspace sync・preview作成・公開は行わない。
workspace statusはbase versionとの差であり、公開済みとの差は`live_version`と比較する。
API取得は非atomicなので、他の編集者が変更中なら取得時点のずれに注意する。
出力はタグコードやURLを含む機密スナップショットとしてGit対象外で保管する。

### Google Docsの限定編集

`python -m megaton_lib.docs_edit --help` は文書ID指定の取得・編集計画・適用・検証の入口。
本文の通常段落にある一意な単一行の文字列置換、またはその直後への単一行追記に限定する。
**applyは共有中の原本へ即反映される**。レイアウトや複雑な編集は対象外。
依存は `pip install -e ".[google]"`。v0.36.0以降が必要で、v0.35.0には含まれない。

利用するOAuthクライアントのGCP projectでGoogle Docs APIを有効にする。
既存Gmail tokenへscope名を追記しても認可は増えない。専用パスにユーザーOAuthを認可する。
次の初回認可はブラウザを開くので、ユーザー承認を得て明示的に行う。

```python
from megaton_lib.google_workspace import authorize_user_credentials
from megaton_lib.docs_client import DocsClient, SCOPES_EDIT

authorize_user_credentials(
    client_secrets_path="credentials/docs_oauth_client.json",
    token_path="credentials/docs_token.json",
    scopes=SCOPES_EDIT,
    expected_email="user@example.com",
)
# authorize_user_credentialsのexpected_emailは案内用。実照合は下記loaderで行う。
client = DocsClient.from_oauth_file(
    "credentials/docs_token.json", expected_email="user@example.com",
)
```

CLIは既存tokenを読むだけで、認可画面・ADC・サービスアカウントへフォールバックしない。
アカウントは呼び出し元が指定し、ライブラリに固定しない。

```bash
umask 077
mkdir -p output/docs
python -m megaton_lib.docs_edit --token credentials/docs_token.json \
  --expected-email user@example.com get DOCUMENT_ID > output/docs/document.json
python -m megaton_lib.docs_edit --token credentials/docs_token.json \
  --expected-email user@example.com plan DOCUMENT_ID --tab-id TAB_ID \
  --match '旧表記' --text '新表記' > output/docs/reviewed.json
# reviewed.jsonの文書ID・タブ・before/after・diffを確認し、承認後のみ実行。
python -m megaton_lib.docs_edit --token credentials/docs_token.json \
  --expected-email user@example.com apply --plan output/docs/reviewed.json --apply
python -m megaton_lib.docs_edit --token credentials/docs_token.json \
  --expected-email user@example.com verify --plan output/docs/reviewed.json
```

追記はplanに `--operation insert_after` を指定する。`--apply`なしのapplyは保存済みpreviewを
表示するだけで、最新の原本を検証しない。実apply時は原本を再取得し、revisionとplanを照合する。
競合時は新しいplanを確認する。`write_status=unknown` は自動再実行せず原本を読む。
`acknowledged`かつ検証失敗なら同じplanのverifyを使い、再applyしない。
出力とplanには本文が入る。利用repoでも `output/docs/` をignoreし、既存ファイルの権限も
確認する。実Docへの適用・視覚的確認は個別の承認付き検証であり、モックテストとは別。
契約と制限は[REFERENCE](REFERENCE.md#google-docs-edits)、エージェントの安全規則は[AGENTS](../AGENTS.md#12-google-docs-edits)。

### Structured Report Example

複合編集は `python -m megaton_lib.docs_mutate --help`。既存 `docs_edit` の一行編集と別経路。
3つの既存画像の後ろに見出し＋箇条書きを挿入し、NEWSの後ろにPNGと6x6表を挿入する例は
[`examples/docs_report_mutations.py`](../examples/docs_report_mutations.py) と
[`docs_report_config.json`](../examples/docs_report_config.json)。見出し・文章・表値は呼び出し側の設定。
既存分析文は挿入によって後ろへ移るだけで削除・再生成しない。
PNGを先にローカルで用意し、config内のパスを設定する。サンプル値は説明用で実データではない。

```bash
umask 077
mkdir -p output/docs/report
# Reads only; no Drive upload. Run from the checkout with its package installed.
python examples/docs_report_mutations.py --token "$DOCS_TOKEN_PATH" \
  --expected-email user@example.com --document-id DOCUMENT_ID --tab-id t.0 \
  --config output/docs/report/config.json --output output/docs/report/plan.json
python -m megaton_lib.docs_mutate --token "$DOCS_TOKEN_PATH" --expected-email user@example.com \
  apply --plan output/docs/report/plan.json
# Review the private plan file, including before/after structures and image hashes.
# Retain its digest independently as APPROVED_DIGEST; do not edit the saved plan.
python -m megaton_lib.docs_mutate --token "$DOCS_TOKEN_PATH" --expected-email user@example.com \
  apply --plan output/docs/report/plan.json --apply --approved-digest "$APPROVED_DIGEST" \
  --receipt output/docs/report/receipt.json --image-token "$DRIVE_IMAGE_TOKEN_PATH" \
  --image-folder-id APPROVED_FOLDER_ID --allow-public-images
python -m megaton_lib.docs_mutate --token "$DOCS_TOKEN_PATH" --expected-email user@example.com \
  verify --plan output/docs/report/plan.json --receipt output/docs/report/receipt.json
```

上記のapplyは、文書編集に加えて画像の一時公開・コピー削除を承認した場合のみ実行する。
Docs tokenはdocuments + userinfo.email、画像tokenはdrive.file + userinfo.emailのユーザーOAuth。
指定フォルダへのアクセス・共有ポリシーを事前確認し、認可やAPI有効化を自動実行しない。
Plan/getの本文は新規0600ファイルへ保存し、stdoutは本文のない要約のみ。
Receiptも秘密情報としてGit対象外にする。`partial/unknown` は自動再開しない。
同じReceiptパスへのapplyは拒否されるが、別パスを作っての再実行を安全にする機能ではない。
表は作成・値入力・装飾の3段階。途中競合で空表や未装飾表が残る可能性はReceiptに記録する。

オフラインfixtureはAPIリクエスト・構造検証の証拠であり、実文書の見た目や画像の取得成功を
保証しない。本番移行前に、承認済み検証用文書で上記手順と旧出力の比較を実施する。

### Gmail の検索・下書き・ラベル操作

返信はCLI・Python APIとも全員返信が既定。元To/CCを継承し、自分と重複宛先を除外する。
Reply-To（なければFrom）のみに返信する場合はCLIで `--sender-only`、Pythonで
`reply_all=False` を指定する。BCCは継承しない。保存前にpreviewのTo/CCを確認する。

CLI は `python -m megaton_lib.gmail_draft`。送信機能はない。次の例は読み取りまたはプレビュー。

```bash
python -m megaton_lib.gmail_draft search --account reader@example.com --query "from:author@example.com"
python -m megaton_lib.gmail_draft forward --account reader@example.com --message-id MESSAGE_ID --to other@example.com
python -m megaton_lib.gmail_draft labels --account reader@example.com
python -m megaton_lib.gmail_draft label --account reader@example.com --message-id MESSAGE_ID --star
```

`message --body-output` と `thread --body-output-dir` は、サイズが一致すれば文字コードを検査せず、
Gmail が返したバイト列をそのまま保存する。サイズが異なる場合は UTF-8 として読めるインライン本文だけを保存する。
HTML 内の文字コード宣言は書き換えない。
スレッドの一部で保存に失敗しても、成功したファイルは残る。終了コードが 1 の場合は
`failed_message_ids` と各行の `errors` を確認し、必要なメールだけを `message` で新しいファイルに保存する。

転送は新しい下書きを作り、元の添付を引き継ぐ。外す場合は `--no-attachments` を使う。
ラベル変更は 1 メッセージまたは 1 スレッドを対象とする。変更予定を確認し、承認された操作だけに `--apply` を付ける。
結果の `url` でスレッドまたはメッセージを確認できる。`draft_url_unverified` は下書きを直接開くための未確認の URL。
`--url-authuser` を付けるとアカウントのメールアドレスが URL に含まれる。

`MEGATON_GMAIL_SIGNATURE` または `--expect-signature` を指定すると、引用を除いた末尾付近に署名がなければ警告する。未設定なら `signature_check=not_configured`。
操作ログは既定で `~/.local/state/megaton/gmail-audit.jsonl` に追記する。
`MEGATON_GMAIL_AUDIT_LOG` で保存先を変更できる。本文は含まないが宛先・件名・検索式を含むため非公開で保管する。
書き込み前の記録に失敗すると操作を中止する。詳しくは [Gmail の仕様](REFERENCE.md#gmail-draft-helpers) を参照。

AIエージェントの手段選択・認証ルールは [AGENTS.md](../AGENTS.md#11-gmail-drafts) を参照。

`--account` で指定した既存のユーザー OAuth アカウントと、実際の認証先を照合する。GA/GSC用サービスアカウントは使わない。
Gmailへのサービスアカウントアクセスには別途ドメイン全体の委任等が必要だが、この実装では
サポートせず拒否する。`GOOGLE_APPLICATION_CREDENTIALS` / ADCへもフォールバックしない。

`create/update` には `gmail.compose` が必要。`drafts/get/verify` は `gmail.compose` または `gmail.readonly` で利用できる。
検索には `gmail.readonly`、ラベル変更には `gmail.modify` が必要。
`reply` と `forward` 用の token には `gmail.readonly` と `gmail.compose`、または既存の `gmail.modify` が必要。
既存tokenは保存されたscopeのままrefreshし、操作に必要な権限を満たすか検証する。
新規認可は引き続き最小scopeを推奨し、既存tokenの権限拡大や書き換えは行わない。
権限が不足した場合は自動で再認可せず、必要な scope を確認する。
以下では既存の認証ストアを利用する。従来の `GMAIL_DRAFT_TOKEN_PATH` と `GMAIL_DRAFT_EXPECTED_EMAIL` の組み合わせも利用できる。

```bash
# 元メールはGmailのmessage IDで指定。previewは下書きを書かない。
python -m megaton_lib.gmail_draft reply --account reader@example.com --message-id MESSAGE_ID \
  --reply-all --body-file output/reply.txt --attach output/report.pdf

# 予定を確認した後、同じコマンドに --apply を付けて作成・再取得検証。
# 既存下書きは先に取得してfingerprintを確認する。
python -m megaton_lib.gmail_draft get --account reader@example.com --draft-id DRAFT_ID
python -m megaton_lib.gmail_draft update --account reader@example.com --draft-id DRAFT_ID \
  --expected-fingerprint FINGERPRINT --attach output/revised.pdf
```

更新もpreviewが既定。`--attach`は通常添付の差し替えであり追加ではない。
未指定の本文・添付は保持する。作成後のIDで既存下書きを更新し、毎回新規作成しない。
JSONで`applied=true, verified=false`なら既存IDを再検証する。`applied=null`なら結果不明なので
自動再試行しない。Gmail UIや別エージェントとの同時編集は避ける。
送信後の古いDraft IDでメッセージを取得できても、下書きが残っているとは判断しない。
取得・検証・更新では `DRAFT` ラベルを確認し、送信済み・ゴミ箱・ラベル不明は
`draft_not_active` で停止する。エラーJSONの `message_id` と `label_ids` を確認し、
自動で更新・再作成しない。
本文を読む必要があるときだけ`get --body-output output/draft.txt`で明示exportする。
token・本文・結果JSONは共有やcommit対象にしない。添付を含む実メールでの検証は、対象を
選んだうえで下書き作成・再取得まで実施し、配送確認とは区別する。

#### 既存HTML下書きの本文更新

既存のHTMLとfingerprintを取得し、引用・署名・`cid:`画像参照を残した完全な差し替えHTMLを作る。
HTMLは機密ファイルとして扱い、Gitへ入れない。`--body-html-file`は同じHTMLからplain本文も生成する。
本文更新だけなら宛先・件名・返信スレッド・添付・埋め込み画像の指定は不要で、既存値を保持する。

```bash
python -m megaton_lib.gmail_draft get --account reader@example.com --draft-id DRAFT_ID \
  --body-format html --body-output output/draft-original.html
# 元HTMLを基に作成した output/draft-edited.html を使ってpreviewする。
python -m megaton_lib.gmail_draft update --account reader@example.com --draft-id DRAFT_ID \
  --expected-fingerprint FINGERPRINT --body-html-file output/draft-edited.html \
  > output/draft-preview.json
```

承認後だけ同じupdateコマンドに`--apply`を付ける。直前にもfingerprintを再照合し、一度だけ更新して
両本文・宛先・返信情報・添付・CID画像を読み戻し検証する。保存したpreviewは次のverifyにも使える。

```bash
python -m megaton_lib.gmail_draft verify --account reader@example.com --draft-id DRAFT_ID \
  --expected-json output/draft-preview.json
```

このverifyはapply後に行う。previewだけでは保存されていないので不一致が正常。
`--body-file`と`--body-html-file`は同時指定不可。曖昧な本文構造・署名/暗号化MIME・CID参照の欠落は
停止する。競合時はgetからやり直して再確認し、結果不明時は再適用しない。送信機能はない。

全引数・JSON契約・対応するMIME構造は[REFERENCE](REFERENCE.md#draft-only-reply-and-update)を参照。

---

### Todoistで作業の完了・後続タスクを記録する

消費側の専用venv、アカウント確認、承認・Receipt運用は
[Todoist Consumer Runbook](todoist.md) を参照する。

対象の選択、タスク文言、期限、仕事の完了条件は呼び出し元で決める。
個人 API トークンの `TODOIST_TOKEN` または [OAuth ファイル](todoist.md#oauth-file)の
`TODOIST_TOKEN_FILE` の一方だけを指定する。秘密は Git・チャット・ログに貼らない。
操作一覧は `python -m megaton_lib.todoist_tasks --help`。

```bash
python -m megaton_lib.todoist_tasks list --label report
python -m megaton_lib.todoist_tasks get --task-id TASK_ID

# まずpreview。期限を省略すれば期日は設定しない。
python -m megaton_lib.todoist_tasks create --content 'レポートの確認' --label report
# 内容を承認したあと、耐久的でGit対象外のReceiptを指定して適用。
python -m megaton_lib.todoist_tasks create --content 'レポートの確認' --label report \
  --apply --receipt output/todoist/report-review.json

# getが返したfingerprintで、確認後に他のクライアントが変更していないか検査する。
python -m megaton_lib.todoist_tasks complete --task-id TASK_ID \
  --expected-fingerprint FINGERPRINT --apply --receipt output/todoist/report-complete.json
python -m megaton_lib.todoist_tasks verify --receipt output/todoist/report-complete.json
```

公開版はGitHub Releaseのタグを固定して使う（`v0.41.0`以降）。例えば
`pip install 'megaton-app @ git+https://github.com/mak00s/megaton-app.git@v0.41.0'`。
ローカル開発では開発中のcheckoutをeditable installして使う。
Receiptと出力はタスク本文を含む機密データ。Receiptは実行を跨いで保持し、
`unknown`なら削除・再実行せずTodoistとReceiptを照合する。
`rejected`（400/401/403/404/429）なら拒否Receiptを保管したまま、入力・認証の修正や
レート制限の待機後に再確認し、新しいReceiptパスで明示的に再試行できる。
完了の検証は単体GETではなく、Receiptに保存した期間/projectで完了一覧を照合する。
単体GETが完了後に404、または200・`checked=true`を返す両方の場合に対応する。
いずれの応答だけでも完了の証拠にはせず、履歴と併せて確認する。
履歴の反映待ちや取得エラーは`verify`だけを再実行する。元IDと一致する完了記録がなければ
成功にしない。Receiptのない過去の完了タスクは404だけで完了済みと判定しない。
繰り返しタスクは `complete --expected-occurrence <getで確認したdue.date>` と
`--expected-fingerprint` を併用して今回分だけ完了できる。再取得で次回期限と
`completed_count` の増加を確認し、同じReceiptの再実行では再完了しない。
複数タスクの一致、削除、タスク更新は扱わない。
メール下書き作成成功を「送付完了」としてタスク完了にしない。
詳細は [Todoist Task Handoffs](REFERENCE.md#todoist-task-handoffs-megaton_libtodoist_client)。

## クイックスタート

Validation / Playwright の shared-first 方針は [VALIDATION.md](VALIDATION.md) を参照。

### AIからのブラウザ操作を選ぶ

入口は `python -m megaton_lib.browser_workflow guide`。mdを読む前でも
`--help` と出力から用途・既存API・次の手順・制約を確認できる。

| 用途 | 入口 | 保存するもの |
|---|---|---|
| 未知の画面を探索する | AIの許可されたMCP/ブラウザプラグイン | 発見した手順と検証条件 |
| AA/Tags/GTMの動作を繰り返し検証 | 利用repoのCLI → `megaton_lib.validation` | live/overrideの区別、通信/DOMの証跡、期待値との比較 |
| 分析用データを取得 | 対応APIを優先。不足する場合のみCLI → `playwright_browser` | 取得条件、データ、件数等の検証結果 |
| 分析レポートを配信 | 既存の配信CLI → APIまたはBox等の限定adapter | plan、明示的な書込み判断、配信後の確認 |

```bash
python -m megaton_lib.browser_workflow guide --task validate --format json
# Python依存の確認のみ。ブラウザ起動・サイトアクセスなし
python -m megaton_lib.browser_workflow doctor --format json
# 新規の一時Chromiumでabout:blankとJS実行を確認して終了
python -m megaton_lib.browser_workflow doctor --check-browser --format json
```

`doctor`成功は指定したローカルチェックの成功のみ。ログイン・対象サイトへのアクセス・
分析結果・CDPプロファイル所有権は `not_checked` のままで、本番動作の成功とは別。
既存Chromeや認証ファイルをdoctorへ渡すオプションはない。

定型処理はAIに毎回再生成させず、利用repoの薄いCLIへ保存する。CLIの入力、明示的な
apply、終了コード、結果JSON、証跡を固定する。セレクタ・対象URL・業務判断は利用側が持つ。
新しい汎用クリックCLIやMCPサーバーをmegaton-app内に作らない。

通常は新規contextを使い、ログインが必要なら承認済みstorage stateを明示する。
既存Chromeが必要な場合だけCDP接続を使い、`assert_cdp_profile_owner`と対象タブの確認を
先に行う。複数AIから同じタブを同時操作しない。既存helperは排他制御を保証しない。
storage state・スクリーンショット・通信ログは機密情報を含み得るため、出力先と共有を制限する。
ページ閲覧自体が計測イベントを送る場合もあり、ブラウザのread-onlyはサーバー無変更を意味しない。

AIが変わっても処理を共有できるが、Python実行権限・認証・依存環境は必要。
各AIのツール制約をこのCLIで迂回しない。stealthは意図を明示して選び、既存デフォルトの
違いは [REFERENCE.md](REFERENCE.md#browser-scraping-helpers-megaton_libplaywright_browser) を参照。

### Validation script を薄く保つ

analysis repo の validation script は、browser 起動や AA beacon 収集を手書きしない方針を前提にする。

- 単発の AA beacon check は `run_aa_validation()` を優先する
- 複数 step の AA scenario は `AppMeasurementCapture` と `execute_appmeasurement_scenario()` を使う
- 長い Playwright session は `run_page_session()` を使う
- storefront 系の継続 session は `run_storefront_validation_session()` を使う
- follow-up verifier は `run_aa_api_followup_verifier()` を使う

詳細な API 一覧は [REFERENCE.md](REFERENCE.md) を参照。

### AA follow-up task を管理する

AA 反映待ちの follow-up を shared JSON で管理したい場合は `scripts/check_pending_verifications.py` を使う。

```bash
# 期限超過だけ表示
python scripts/check_pending_verifications.py

# 保留中をすべて表示
python scripts/check_pending_verifications.py --all

# 手動で完了にする
python scripts/check_pending_verifications.py --complete task-123 --result verified
```

validation script からは `register_pending_verification_task()` / `finalize_followup_verification()` /
`run_aa_api_followup_verifier()` を組み合わせる。

### Streamlit UI で試す

```bash
streamlit run app/streamlit_app.py
# → http://localhost:8501
```

ブラウザでデータソース（GA4 / GSC / AA / BQ）を選び、対象と日付を指定して「実行」。
AA では Company ID / RSID / Dimension / Metrics をAPIメタデータから選択できる（必要なら手入力も可）。

テーブルタブでは表示フォーマットを調整できる:
- 日付表示形式（`YYYY-MM-DD` / `Mon DD, YYYY`）
- 整数の3桁区切り
- 小数桁数
- 列型ヒント（`column_types` JSON）

保存タブでは保存先ごとに `Raw` / `Formatted` を選択できる（BigQuery は常に Raw）。

### CLI で GA4 データを取得する

1. パラメータ JSON を用意:

```json
{
  "schema_version": "1.0",
  "source": "ga4",
  "site": "corp",
  "date_range": { "start": "today-7d", "end": "today" },
  "dimensions": ["date"],
  "metrics": ["sessions", "activeUsers"]
}
```

`site` は `configs/sites.local.json`（またはローカルの `configs/sites.json`）の alias。テンプレートは `configs/sites.example.json`。`property_id` を直接指定してもよい。
列型ヒントのテンプレートは `configs/column_types.example.json`。

2. 実行:

```bash
python scripts/query.py --params output/ga4_quickstart.json --json
```

`--json` 実行時は machine-readable な JSON のみを出力し、警告メッセージは `data.warnings` に格納される。

`site` alias（`configs/sites*.json`）は CLI 単発実行だけでなく、`--batch` と Streamlit の `input/params.json` 読み込みでも同様に解決される。

### AA のセグメントIDや定義を確認する

Adobe Analytics の `segment_definition` を組み立てる前に、既存セグメントの ID / 名前 / 定義を確認したいときは `--list-aa-segments` を使う。

```bash
python scripts/query.py \
  --list-aa-segments \
  --aa-company-id example-commerce1 \
  --aa-rsid example-commerce-all \
  --aa-segment-name "bot除外" \
  --aa-segment-definition \
  --json
```

詳細な JSON パラメータ例（`segment_definition` / `breakdown`）は [REFERENCE.md](REFERENCE.md) を参照。

### AA の Classification 反映を確認する

分類ファイルを Adobe Analytics に投入した後、数時間おいて反映結果を確認したいときは
`megaton_lib.audit.providers.analytics.verify_classification` の CLI を使う。

少数キーを直接確認する:

```bash
python -m megaton_lib.audit.providers.analytics.verify_classification \
  --company-id example-commerce1 \
  --rsid example-commerce-all \
  --dimension evar29 \
  --column "関係者" \
  --keys A100012345=社員,A100067890=業者
```

差分TSVからまとめて確認する:

```bash
python -m megaton_lib.audit.providers.analytics.verify_classification \
  --company-id example-commerce1 \
  --rsid example-commerce-all \
  --dimension evar29 \
  --column "関係者" \
  --diff-tsv output/classification_diff.tsv \
  --sample 20
```

メモ:
- `--keys` と `--diff-tsv` はどちらか一方を指定する
- `--sample` は `--diff-tsv` からランダムに N 件だけ確認したいときに使う
- `--token-cache` を省略した場合は `AdobeOAuthClient` の既定キャッシュを使う
- `--org-id` を省略した場合は `ADOBE_ORG_ID` または Adobe OAuth JSON の値を使う

### AA の連続クエリで rsid/日付/セグメントを使い回す

`AdobeAnalyticsClient.query_context()` で共通パラメータを保持し、`report()` / `breakdown()` を簡潔に呼べる。

```python
from megaton_lib.audit.providers.analytics.aa import AdobeAnalyticsClient

client = AdobeAnalyticsClient(cfg)
ctx = client.query_context("example-commerce-all", "2026-03-01", "2026-03-31", segment=visit_seg)

page_df = ctx.report("page", ["occurrences", "event11"])
item_id = int(page_df.iloc[0]["itemId"])
prop12_df = ctx.breakdown("page", item_id, "prop12", ["occurrences"])
```

ドメイン固有の複合クエリが必要な場合は `AAQueryContext` をサブクラス化する。

### AA Data Warehouse の template request を探す

大量の scheduled request がある場合は、まず `rsid` と `updatedAfter` で候補を絞り、`name_contains` で template を探す。

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --company-id example-commerce1 \
  --find-template \
  --rsid example-commerce-all \
  --name-contains tmpl_step_ \
  --updated-after 2026-01-01T00:00:00Z
```

ポイント:

- 一覧 API で date filter として使えるのは request の作成日 / 更新日
- report 対象期間で直接絞ることはできない
- 運用に入ったら template UUID を固定し、探索は bootstrap / 調査用に使う

候補を 1 件に絞ったら compact summary を確認できる:

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --company-id example-commerce1 \
  --describe-template \
  --scheduled-request-uuid 12345678-90ab-cdef-1234-567890abcdef
```

### AA Data Warehouse manifest を dry-run する

```bash
python -m megaton_lib.audit.providers.analytics.dw.cli \
  --manifest input/dw_manifest.json \
  --dry-run
```

最初の scheduled request は事前に Adobe UI 側で作成しておく。CLI はその template request の UUID または探索条件を使って clone 用 payload を組み立てる。

### 監査CLIを実行する（共通機能 1-9）

`scripts/audit.py` は GTM / Adobe Tags の設定抽出と GA4 / AA の実績を横断して監査する共通CLI。

```bash
# site mapping 監査
python scripts/audit.py site-mapping \
  --project example \
  --config-root configs/audit/projects \
  --days 30 \
  --output output/audit

# タグ設定スナップショットを出力（GTM はコンテナ全体 export + 差分集計）
python scripts/audit.py export-tag-config \
  --project example-brand \
  --config-root configs/audit/projects \
  --output gtm/
```

- 共通部分（1-9）は `megaton-app` 側に実装
- `export-tag-config` は `--output` 必須で、GTM の場合は `has_changes` も返す
- 案件固有（10-12）は各分析 repo 側で実装
- 設定ファイルは `configs/audit/projects/` を参照

### Adobe Tags export/apply を sidecar ベースで回す

Adobe Tags の export/apply では、rule component の custom code だけでなく data element settings sidecar も扱える。

- export は property tree 配下に `*.custom-code.*` と `*.settings.json` を出力する
- export は同時に `.apply-baseline.json` も更新し、後続 apply の stale-base check に使う
- apply は `apply_exported_changes_tree()` 経由で両方を反映する
- data element の custom code だけでなく `settings` 全体を PATCH したい場合も sidecar を編集する
- apply は dry-run が既定。`TAGS_DEV_LIBRARY_ID` が設定されていれば build workflow へ進み、Step 5 の自動 re-export は既定で `rules,data-elements` だけに絞る
- apply 時に local と remote が両方 baseline から変わっていたら conflict として abort する。UI 変更が入りうる時は、apply 前に re-export して baseline を更新する

運用上は、export した tree をそのまま Git で管理し、編集後に apply/build/verify を回す形を基本にする。

### Analysis repo で library-scope Adobe Tags CLI を使う

analysis repo 側では、薄い `python -m tags` wrapper から
`megaton_lib.audit.providers.tag_config.analysis_tags_workspace_main()` を呼び出す。
基本の command model は次の通り。

- `checkout`: remote library scope で local を強く上書き。managed local file があれば `--force` 必須
- `pull`: conflict 以外だけ remote から取り込む。local-only edits と library scope 外の local file は保持し、scope 外は remote removed とは別 warning にする
- `status`: local / remote / library のズレ確認。反復確認は `status --since-pull` 相当で local baseline だけを見る
- `conflict --list` / `conflict --show <path>` / `conflict --resolve <path> --use local|remote|baseline --apply`: `pull` / full `status` が保存した `.tag-conflicts.json` から conflict 一覧、baseline/local/remote diff、解決を行う
- `add --from-path ...`: local export 済みの新規 Rule / DE を library に追加
- `push --apply`: local の既存変更を PATCH -> library refresh -> build
- `build`: build only
- `full-export`: full property mirror を別出力先に取る
- `ensure-rule-component --rule-id ... --name ... --delegate ...`: 単一 rule component を冪等に作成/更新する。dry-run が既定で `--apply` で実行。extension は `--extension <表示名>`（既定 `Core`）から解決するか `--extension-id` で明示。`--settings` は inline JSON か `@path`。`--library-id` は不要

analysis repo の `tags/__main__.py` は共通 runner に委譲できる。repo 固有の credentials path や account 別 token cache は `analysis_tags_workspace_main()` に渡す。

```python
from pathlib import Path

import config
from megaton_lib.audit.providers.tag_config import analysis_tags_workspace_main

PROJECT_ROOT = Path(__file__).resolve().parents[1]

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

推奨 UX:

- `property-id` / `library-id` / `verify-url` は env default
- `--account` / `ACCOUNT` / `[tool.megaton].default_account` / account hints から `account-a` / `account-c` / `account-b` を解決し、`bootstrap_account_env()` で `.env.<account>` を読む
- account hints は repo-local `config.py` の `EXAMPLE_PROPERTY_ID` / `DD1_PROPERTY_ID` / library ID などから wrapper 側で組み立てる
- remote snapshot の fetch 並列数は wrapper の `--workers N` から `snapshot_workers` に渡すか、`TAGS_SNAPSHOT_WORKERS` で調整する。既定は 10
- ACCOUNT_A の実測 sweet spot は `TAGS_SNAPSHOT_WORKERS=20`。共通既定は安全側で 10 のままにし、ACCOUNT_A analysis repo の `.env.example` に opt-in 例として `# TAGS_SNAPSHOT_WORKERS=20` を置く
- Makefile は `.env` を直接 source せず、`python -m tags ...` などの wrapper と同じ bootstrap を通す
- `tags` 引数なしは help
- 各 command は `Summary / Warnings / Next` を出す
- 長時間処理では step / heartbeat / elapsed を stderr に出す。`--format json` を実装する wrapper は戻り値 dict だけを stdout に出す
- `--format json` の戻り値は `schema_version` / `command` / `ok` / `exit_code` / `severity` / `summary` / `details` を固定キーとして扱う
- exit code は `0=ok`, `1=runtime error`, `2=conflicts`, `3=stale remote`, `4=outside library scope`
- ACCOUNT_A では exit code `4` が steady state のことがあるため、shell / agent は `summary` と `details` を見て blocking 判断する
- `status --summary-only` 相当では counts だけを出し、outside scope warning は既定で type 別に group する。full list は `--verbose`
- `pull --summary-only` 相当も同じ counts-only 出力にする
- `push` dry-run は scope 外 resource を abort ではなく exit code `4` の result として返し、`push --apply` は mutation 前に abort する
- `add` と `push` は compare-and-abort を前提にし、`push` は未所属 origin を自動 add しない

### Notebook で分析する

```python
# %% tags=["parameters"]
PROPERTY_ID = "123456789"
START_DATE = "2026-01-01"
END_DATE = "2026-01-31"

from megaton_lib.notebook import init; init()  # noqa: E702
from megaton_lib.notebook import get_ga4
from megaton_lib.analysis import show

# %% データ取得
mg = get_ga4(PROPERTY_ID)
mg.report.set.dates(START_DATE, END_DATE)
result = mg.report.run(
    d=["date", "sessionDefaultChannelGroup"],
    m=["sessions", "activeUsers"],
    show=False
)
show(result.df)
```

---

## やりたいこと別レシピ

> Python から直接使う際の入口・チェーンAPI・日付・レポートscaffold の正準形は
> [PYTHON_API.md](PYTHON_API.md) を参照。以下のレシピは `megaton_lib.notebook` /
> `megaton_lib.dates` ファサードからの import を優先し、ファサード未搭載の関数
> （`ga4_helpers.merge_dataframes`、`traffic` の行レベル分類など）だけ深いパスで import する。

### GA4 のトラフィック推移を見る

```python
mg = get_ga4("PROPERTY_ID")
mg.report.set.dates("2026-01-01", "2026-01-31")
result = mg.report.run(
    d=["date"], m=["sessions", "activeUsers"], show=False
)
result.sort("date")
show(result.df)
```

### チャネル別に絞り込む

```python
result = mg.report.run(
    d=["date"], m=["sessions"],
    filter_d="sessionDefaultChannelGroup==Organic Search",
    show=False
)
```

### 複数レポートの DataFrame を順番に結合する

```python
import pandas as pd
from megaton_lib.ga4_helpers import merge_dataframes

base = pd.DataFrame({"page": ["/a", "/b"], "pv": [10, 20]})
footer = pd.DataFrame({"page": ["/a"], "footer_views": [3]})
video = pd.DataFrame({"page": ["/a", "/b"], "video_views": [1, 2]})

df = merge_dataframes(
    [base, footer, video],
    on="page",
    how="left",
    int_cols=["footer_views", "video_views"],  # 欠損は 0 にして int 化
)
```

### GA4 スパイクを期間比較で調べる（期間A vs 期間B）

1. 分解データを取得:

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

2. 実行して CSV 化:

```bash
python scripts/query.py --params output/corp_company_spike.json --output output/corp_company_spike.csv
```

3. 比較期間を決めて増分を算出:
- 例: 基準期間 `2026-01-01`〜`2026-01-05`
- 例: スパイク期間 `2026-01-06`〜`2026-01-08`
- `landingPage` / `sessionDefaultChannelGroup` / その掛け合わせで `sessions` 増分を比較

注: 期間差分（delta）の自動算出は CLI 単体機能としては未実装。`--output` で保存した CSV を pandas / Notebook / BI ツールで比較する。

### 年月列を正規化して直近 N か月だけ使う

`YYYYMM` 数値、`YYYY-MM`、`YYYY年M月` などが混在する列は、`megaton_lib.date_utils` で正規化してから絞り込む。

```python
import pandas as pd
from megaton_lib.dates import parse_year_month_series, select_recent_months, drop_current_month_rows

df = pd.DataFrame({"month_raw": [202401, "2024-02", "2024年3月"], "value": [10, 12, 9]})
df["month_dt"] = parse_year_month_series(df["month_raw"])          # 月初 datetime へ統一
df = select_recent_months(df, month_col="month_dt", months=13)     # 直近13か月
df["month_ym"] = df["month_dt"].dt.strftime("%Y%m")
df = drop_current_month_rows(df, month_col="month_ym")             # 当月除外
```

### source と channel を同時に再分類する

```python
import pandas as pd
from megaton_lib.traffic import ensure_trailing_slash, reclassify_source_channel

df["landingPage"] = df["landingPage"].apply(ensure_trailing_slash)
df[["source_reclassified", "channel_reclassified"]] = df.apply(
    lambda row: pd.Series(reclassify_source_channel(row)),
    axis=1,
)
```

### GSC の検索クエリを分析する

```python
mg = get_gsc("https://example.com/")
mg.search.set.dates("2026-01-01", "2026-01-31")
result = mg.search.run(dimensions=["query", "page"], limit=25000)
result.decode().clean_url().filter_impressions(min=10)
show(result.df)
```

### 結果を CSV に保存する

CLI の場合:
```bash
python scripts/query.py --params input/params.json --output output/result.csv
```

Notebook の場合:
```python
show(result.df, save="output/result.csv")
```

### 結果を Google Sheets に保存する

```python
mg.open.sheet("https://docs.google.com/spreadsheets/d/xxxxx")
mg.save.to.sheet("シート名", result.df, sort_by="date")
```

### BigQuery で SQL を実行する

CLI の場合（params.json）:
```json
{
  "schema_version": "1.0",
  "source": "bigquery",
  "project_id": "my-gcp-project",
  "sql": "SELECT event_date, COUNT(*) as cnt FROM `project.dataset.events_*` GROUP BY 1"
}
```

Notebook の場合:
```python
from megaton_lib.notebook import query_bq
df = query_bq("my-gcp-project", "SELECT ...", location="asia-northeast1")

# Force native BigQuery client when you need explicit location handling
# or native client features even without query params.
df = query_bq(
    "my-gcp-project",
    "SELECT ...",
    location="asia-northeast1",
    force_native=True,
    creds_hint="example-site",
)
```

`google.cloud.bigquery.Client` を自前で持つ ETL / bootstrap job では
`megaton_lib.bigquery_utils` を使う。`query_bq()` は params/CLI/UI 互換の
高レベル経路、`bigquery_utils` は native client を受け取る低レベル helper。

### CLI で結果をフィルタ・集計する

```bash
# 同期実行 → params.json の pipeline で指定
python scripts/query.py --params input/params.json --json

# ジョブ結果に対して → CLI 引数で指定
python scripts/query.py --result <job_id> --where "clicks > 10" --sort "clicks DESC" --head 20
```

パイプラインの詳細は [REFERENCE.md](REFERENCE.md#result-pipeline) を参照。

---

## Notebook の詳しい使い方

### セル構成

パラメータセルと本処理セルの2段階構成を推奨:

#### セル1: パラメータとセットアップ

```python
# %% tags=["parameters"]
PROPERTY_ID = "123456789"
START_DATE = "2026-01-01"
END_DATE = "2026-01-31"
OUTPUT_DIR = "output"

import sys; sys.path.insert(0, "..")  # noqa: E702  ← reports/ 等サブディレクトリ時のみ
from megaton_lib.notebook import init; init()  # noqa: E702

import pandas as pd
from megaton_lib.notebook import get_ga4, get_gsc
from megaton_lib.analysis import show
```

- `tags=["parameters"]` により、CLI 実行時に `-p START_DATE=today-7d` でパラメータを上書き可能
- `init()` がパス解決・環境変数設定・モジュールリロードを一括実行
- `notebooks/` 直下なら `sys.path.insert` は不要

#### セル2以降: 本処理

```python
# %% データ取得
mg = get_ga4(PROPERTY_ID)
mg.report.set.dates(START_DATE, END_DATE)
result = mg.report.run(
    d=["date", "sessionDefaultChannelGroup"],
    m=["sessions", "totalUsers"],
    show=False
)
df = result.df

# %% 可視化
import matplotlib.pyplot as plt
df.pivot_table(index="date", columns="sessionDefaultChannelGroup",
               values="sessions", aggfunc="sum").plot(figsize=(12, 6))
plt.savefig(f"{OUTPUT_DIR}/trend.png")
show(df, save=f"{OUTPUT_DIR}/trend.csv")
```

### CLI からノートブックを実行

Jupyter で開発したノートブックをそのままバッチ実行:

```bash
python scripts/run_notebook.py notebooks/reports/my_report.py

# パラメータ上書き（日付テンプレート対応）
python scripts/run_notebook.py notebooks/reports/my_report.py \
  -p START_DATE=today-30d -p END_DATE=today
```

### Jupytext（.ipynb と .py の同期）

AI Agent がノートブックを直接編集すると壊れやすいため、Jupytext で `.py` ファイルを正とする:

1. `.py` ファイルを編集
2. `jupytext --sync notebooks/**/*.ipynb` で同期
3. Jupyter で `.ipynb` を開いて実行

---

## CLI の詳しい使い方

`scripts/query.py` がデータソースを自動判別して GA4 / GSC / AA / BigQuery を実行する。

### 基本コマンド

```bash
# params.json で同期実行
python scripts/query.py --params input/params.json

# JSON 出力（AI Agent 向け）
python scripts/query.py --params input/params.json --json

# CSV 保存
python scripts/query.py --params input/params.json --output output/result.csv
```

### 非同期ジョブ

大量データの取得はジョブとして非同期実行できる:

```bash
python scripts/query.py --submit --params input/params.json
python scripts/query.py --status <job_id>
python scripts/query.py --result <job_id> --head 20
```

### バッチ実行

```bash
python scripts/query.py --batch configs/weekly/ --json
```

ディレクトリ内の JSON をファイル名順に一括実行。1つが失敗しても残りは続行。

### 一覧取得

```bash
python scripts/query.py --list-ga4-properties
python scripts/query.py --list-gsc-sites
python scripts/query.py --list-bq-datasets --project my-project
```

全オプションの一覧は [REFERENCE.md](REFERENCE.md#options) を参照。

---

## Streamlit UI の詳しい使い方

### 起動

```bash
streamlit run app/streamlit_app.py
# → http://localhost:8501
```

### 主な機能

- データソース選択（GA4 / GSC / AA / BigQuery）
- プロパティ / サイトの動的取得・選択
- 日付範囲、フィルタ、集計の設定
- テーブル / チャート / 保存タブで結果を確認・出力
- チャートは `X軸` / `Y軸` / `系列（任意）` を選択可能
  - `date` など datetime 系列がある場合は `X軸` に自動でデフォルト選択
  - `系列（任意）` にカテゴリ列を指定すると、2つめディメンションで系列分割
- CSV 保存 / ダウンロード
- 日英切り替え

### 実行ボタンの挙動

- 「実行」を押すとボタン表示が「実行中...」に変わり、処理完了まで再クリック不可
- 実行中はサイドバーに取得中メッセージを表示

### AI Agent との連携

Cursor、Claude Code、GitHub Copilot 等の AI Agent と連携して分析できる。

#### 仕組み

```
ユーザー: 「直近7日間のOrganic Search推移を見せて」
  ↓
Agent が input/params.json を書き込み（スキーマ検証済み）
  ↓
Streamlit UI が 2 秒ごとに監視し、変更を自動反映
  ↓
「自動実行」ON なら、そのままクエリ実行 → 結果表示
  ↓
Agent が output/result_*.csv を読んで分析続行
```

#### Agent の 2 つの経路

| 経路 | 特徴 | 使い分け |
|------|------|---------|
| **UI 経由** | `params.json` → Streamlit が自動反映 | 人間がパラメータを確認・修正したい場合 |
| **CLI 直接** | `scripts/query.py --params ... --json` | 確認不要で高速に結果が欲しい場合 |

#### サイドバーの設定

- **JSON 自動反映**: ファイル監視の ON/OFF
- **自動実行**: パラメータ反映後に自動でクエリ実行
- **JSON を開く**: 手動で params.json を読み込み

#### Agent 向けプロジェクト設定

- **AGENTS.md**: プロジェクトルートに配置。Cursor / Claude Code / Codex が自動認識し、ディレクトリ構成・コマンド・ルールを把握する
- **params.json スキーマ**: `schemas/query-params.schema.json` で定義。Agent が不正な JSON を書いても実行前にエラーで弾かれる

#### MCP との違い

MCP（Model Context Protocol）は Agent が API tool を直接呼び出すプロトコル。megaton-app はファイルベースのアプローチを採用している。

| | megaton-app | MCP |
|---|---|---|
| **連携方式** | Agent が JSON ファイルを書く | Agent が MCP サーバーの tool を呼ぶ |
| **コンテキスト消費** | AGENTS.md のみ（数百トークン） | tool 定義 + リクエスト + レスポンスが毎回載る |
| **セットアップ** | 不要（ファイルを書くだけ） | MCP サーバーの起動・設定が必要 |
| **人間の介入** | UI でパラメータを確認・修正できる | Agent が直接実行（介入しにくい） |
| **Agent 依存** | なし（ファイルを書ければ何でも可） | MCP クライアント対応が必要 |
| **結果の扱い** | CSV ファイル（必要な部分だけ読める） | レスポンス全体がコンテキストに載る |

---

## テスト

```bash
# 全テスト
python -m pytest -q

# レイヤ別
python -m pytest -q -m unit
python -m pytest -q -m integration

# query.py のカバレッジ
python -m pytest -q --cov=scripts.query --cov-report=term-missing --cov-fail-under=90
```

---

## Publication Safety Checks

This repository is public. Keep customer-identifying inventories in ignored local
output or an approved private repository. Do not place them in source paths,
commit/tag messages or public documentation. A public rollout record describes
roles and contracts, not customer names.

```bash
# Run from a trusted checkout once per clone. Preserves custom hooks/config.
python3 tools/install_git_hooks.py

# Run the reviewed checker against the current working tree.
hygiene_check() (
    cd "$(git rev-parse --show-toplevel)" || exit 1
    export GIT_NO_REPLACE_OBJECTS=1
    checker=$(git show refs/remotes/origin/main:tools/check_repository_hygiene.py) || exit 1
    printf '%s\n' "$checker" | "${REPOSITORY_HYGIENE_PYTHON:-python3}" -I - "$@"
)

# Before git add/commit: tracked plus nonignored untracked files.
hygiene_check
# Exact index blobs, including staged additions with sanitized working copies.
hygiene_check --staged
# Review history and metadata locally with the tracked version.
hygiene_check --history
# List the published set names, counts, versions and retirement status without loading a key.
hygiene_check --list-denylist-sets
```

The installed pre-commit hook checks the actual index, not working copies.
It uses the local `origin/main` without fetching and provides early feedback.
Pre-push is the publication gate. It fetches `main` from `origin`, prints the
fetched SHA and runs the checker from that commit. A failed fetch or a missing
checker stops the push. It scans history from all refs and the outgoing object
IDs, including removed file versions, binary blobs, authors, messages and
annotated tags. A history blob over 5 MiB stops the scan. A PR changing the checker still runs the
published `main` version before push. Both hooks require the correct local key
and pre-push requires a full clone. Never use `--allow-missing-key` or
`--no-verify` for publication. Set `REPOSITORY_HYGIENE_PYTHON` to select a local
Python interpreter. The checker uses only the standard library.

Use the key assigned to this location. Write its expected set name on one
line in `~/.config/megaton-app/repository-hygiene.set`. The hooks read that
fixed path even when the key path is overridden. Keep the selector a regular
file and keep the key outside the worktree. When supported by the
published checker, the hooks pass that name to `--expect-set`. The default
success output shows the selected set and list version. For a manual keyed
check, pass `--expect-set` or set `REPOSITORY_HYGIENE_EXPECT_SET`. The argument
takes precedence. The rollout describes when hooks fall back to allowing a
retiring set before a selector is installed. To prepare or verify a version,
use `python3 -I tools/generate_hygiene_denylists.py` from an isolated export
of the reviewed main SHA. Use public JSON to apply the generated definitions
and verify the candidate as data from the same trusted export.

Check a draft before publishing it with `hygiene_check --expect-set dev-a --text-file /path/to/draft.txt`.
Use the site's assigned set name and repeat `--text-file` for multiple drafts. It scans contents only.
Use this form after switching to the assigned set. Follow the draft checks
for earlier stages in the [rollout procedure](hygiene-keyed-rollout.md#publish-pr-bodies-and-comments).

The installer preserves custom hook setups; integrate the checks manually if it
refuses. `core.hooksPath=.githooks` is local config and must be installed in each
fresh clone. The hook files themselves are loaded from the working tree. Review
changes to them before running Git operations with access to the local key.
If history fails, stop before pushing; sanitizing the working copy does not fix
already committed private content. Findings redact matched values/private paths.

The Tests workflow scans for secret patterns without a key on pushes and PRs.
The keyed workflow runs only after a push to `main`. It uses the pushed SHA
and the key from the `repository-hygiene` environment to scan published
history. **Keyed repository hygiene result** reports the scan outcome on the
push. It is unavailable on PRs, so do not configure it as a required PR check.
**Keyed repository hygiene alert** opens a public issue for the repository owner
when the keyed scan job does not succeed. Keep scan findings out of the issue.
Use the default output of the local checker to see finding details. The
key-free tag job checks whether a tag points into `main` history.
See the [owner rollout procedure](hygiene-keyed-rollout.md).

## Query Completeness

`query_ga4`, `query_gsc` and the explicit-credential GA4 helper now reject
truncated or unverifiable extracts by default with `QueryIncompleteError`.
Do not treat a successful request or a small post-aggregation DataFrame as a
complete extract. Inspect the exception's `completeness` or the CLI's
`INCOMPLETE_QUERY_RESULT` / `details.completeness`.

Prefer increasing `limit` or splitting the date/dimension request. For a reviewed
top-N/partial-data use case only, explicitly set `allow_incomplete=True` in Python
or `"allow_incomplete": true` in GA4/GSC params JSON. This emits a warning and
retains evidence in `df.attrs["megaton_query_completeness"]`, the Python workflow
result's `completeness`, and JSON success `data.completeness`, including after an
app pipeline. CSV data alone does not encode this metadata.

The delegated query path needs a core with `QUERY_COMPLETENESS_CONTRACT =
"raw_rows/v1"`. Older cores, including v2.4.0, have no evidence and therefore
fail closed by default, even below the displayed row cap. App v0.42.0 requires
`megaton>=2.5.0`, which implements this contract. Local co-development
must explicitly install both edited checkouts in an isolated verification venv;
do not silently replace consumer environments or remove their existing guards.

## 詳細リファレンス

| ドキュメント | 内容 |
|------------|------|
| [REFERENCE.md](REFERENCE.md) | JSON スキーマ、CLI 全オプション、パイプライン、megaton API、認証 |
| [CHANGELOG.md](CHANGELOG.md) | 変更履歴 |

## Box APIでのレポート転送（導入準備）

`megaton_lib.box_api` は選択した分析ファイルの取得・納品専用です。
Chromeログインを使わず、本人User OAuthでBox APIを呼びます。
現在のAnalytics Ops Read Onlyアプリ・クラウドのrefresh tokenは流用しません。

1. Box Developer Consoleに別のUser OAuthアプリ `Analytics Artifact Delivery`
   を作成。必要なcontent read/writeだけを選び、管理・Sign・as-user権限は付けません。
   read/writeはユーザーがアクセスできるBoxコンテンツ全体に及び、フォルダ限定の
   OAuth権限ではありません。コードは呼出元が選んだ納品先だけを操作します。
2. Redirect URIは `http://localhost:8766/callback`。
   client_id/client_secretのJSONをリポジトリ外に保存し、`chmod 600`。
3. このcheckoutを仮想環境へインストール後、次を実行します。

   ```bash
   python -m pip install -e /path/to/megaton-app
   python /path/to/megaton-app/scripts/authorize_box_artifacts.py \
     --client-config ~/.config/megaton/box-artifacts-client.json \
     --token-file ~/.config/megaton/box-artifacts-token.json \
     --expected-login user@example.com
   ```

   印刷されたURLを開き、専用アプリの同意画面で本人が許可します。
   client secret・token・callback codeはチャットに貼りません。
   actor照合成功後だけトークンが有効になります。同意だけでは納品しません。
4. ローカル環境に次を設定します（token値そのものは環境変数に置きません）。

   ```bash
   export BOX_API_TOKEN_FILE="$HOME/.config/megaton/box-artifacts-token.json"
   export BOX_API_EXPECTED_LOGIN="user@example.com"
   export BOX_API_WRITE_ENABLED=1
   ```

refreshはPOSIXローカルファイルロックで直列化し、新refresh tokenを原子的に保存。
接続前の `ConnectTimeout` はpendingを解除し、次の呼出しで再試行できます。
一般の切断・read timeout・503は回転の成否を判別できないためpendingを維持し、
再認可が必要です。自動再送は行いません。
複数マシン・GHAにこの回転tokenをコピーしないでください。
GHA移行は中央のtoken管理方法を決めてから別途行います。

API導入前の依存pin（invoice v0.20.0 / notebooks v0.33.0）にはこのモジュールが
ありません。ローカルでeditable installし、検証後に公開リリースのpinへ移行します。
この変更だけではGHAの既存認証・納品経路は切り替わりません。

Gmailの明示的な `authorize()` は既存grantのscope不足でも同意フローに進みます。
通常のcredentials loaderはscope不足で停止し、勝手に同意画面を開きません。
scope包含判定はGmailのread/compose/modify/metadata/send/insert/labelsについて
文書で確認できる関係のみ扱い、管理用scopeを推測で付与しません。


## Target shared-audience diagnostics

`python -m megaton_lib.target_audience` provides `validate`, `snapshot`, `probe`, and
`token-store`. Consumer repositories supply their own thin entrypoint and case JSON.
`validate` performs no network calls; `snapshot` reads AA segment publishing metadata,
Target audience-to-AAM mappings and activity references. `probe` uses Visitor ID Service
blob/locationHint and prefetch only. It does not navigate pages or send execute,
display notifications, QA overrides or Analytics collection requests.

Pass the credential JSON explicitly through `--adobe-config` or
`ANALYSIS_ADOBE_CONFIG_PATH`. OAuth caching is disabled for this workflow.
Use a case with `schema_version: 1`, `tenant_id`, `property_id`, `url`, a dedicated
`mbox`, an `audiences` alias-to-Target-ID mapping, optional `activities`
(`id`, `audience_id`, `page_audience_id`), optional `aa_segment_ids`, and optional
`timings` with named timezone-aware timestamps. Members are a private JSON array
of `{label, ecid}` records. Labels must be anonymous; no customer identifiers belong
in source, tests, case examples or public documentation.

For one run, supply a debug token through stdin using `--debug-token-stdin` and
`--expires-at` with the actual timezone-aware expiry/cutoff. Never pass a token
as an argument or infer expiry from clipboard time. Explicitly requested persistence
uses `token-store --keychain-service ... --keychain-account ... --expires-at ...
--token-state <private-path>`. Secret storage belongs to the consumer: its entrypoint
passes `main(token_store=..., token_reader=...)` (for example a macOS Keychain adapter
in the consumer repository). Without them, `token-store` and `--token-state` stop with
`token_adapter_not_configured`. The state file contains no token; a subsequent probe
takes `--token-state`.

Use unique private `--output` files per run. Reports exclude raw ECIDs, tokens,
blobs, profile attributes and raw delivery responses. They distinguish unknown
membership from an explicit empty list, and unattributed offers from confirmed
activity offers. HTTP 200 with a trace authorization error is a failure. An added,
removed or changed profile attribute value stops the batch without restoration;
timestamp-only updates from the delivery call are reported as `profileTouched`. Page-load prefetch needs explicit
`--allow-page-load`; the default requires a dedicated mbox.

This tool has no admin mutation or scheduling operation. A consumer owns approvals,
activity lifecycle, sample selection, recurrence and stop conditions. Do not create
activities or schedules merely because a diagnosis failed.

## Coordinated validation consumers (0.47.0)

This version packages the read-only `target_audience` CLI (with consumer-supplied
token storage hooks), memory-only Adobe OAuth, and event-correlated collection receipts.
Consumers must install a pushed commit containing all these modules (the
`v0.47.0` tag or a later `main`), not rely on an editable checkout's untracked
files. Build a wheel and smoke-test the consumer against that artifact before
changing its Git dependency reference. Push the shared commit first and then
update the consumer; never change
collection settings or publish tag-manager libraries as part of this package
rollout. Existing OAuth callers retain their default caching behavior;
`token_cache_file=None` explicitly disables filesystem token caching.


## Keyless GA4/GSC authentication (0.48.0)

Requires Megaton >=2.9.0. In GitHub Actions, use `google-github-actions/auth@v3`
with `workload_identity_provider` and `service_account` after checkout, and grant
`permissions: {contents: read, id-token: write}`. Its exported
`GOOGLE_APPLICATION_CREDENTIALS` can point directly to the temporary
`external_account` file. Alternatively set `MEGATON_CREDS_PATH` to that file;
that variable retains precedence over ADC, including when it names a directory.

`get_megaton`, `get_ga4`, and `get_gsc` then use that explicit WIF candidate through
the existing resource registry. `query_ga4_with_credentials(credentials_path=...)`
uses the same file directly without Analytics Admin discovery. API resource
permissions still need to be granted to the impersonated service account.
WIF refresh failures stop; no alternative credential is silently selected.
Directory discovery continues to collect only service-account keys. Do not copy
an ephemeral Actions file into a persistent credential directory.


## Verify artifact shared links before delivery

Use the existing dedicated Box artifact OAuth client; no browser, other account,
or new consent is selected automatically. Upload and link creation are separate
operations. These are example calls, not instructions to run against production:

```python
from megaton_lib.box_api import BoxAPIError, client_from_env

required_lifetime = 7 * 24 * 60 * 60  # Caller policy, not a library default.
# Only when the file/link write has been approved:
writer = client_from_env(write=True)
link = writer.ensure_shared_link(
    'file', file_id, 'company', min_valid_for_seconds=required_lifetime,
    allow_company=True,
)
# link['action']: reused / created / extended / recreated
# link['url'], link['effective_access'], link['unshared_at'] contain readback data.

# Read only immediately before composing the delivery draft:
reader = client_from_env()
verified = reader.verify_shared_link(
    'file', file_id, 'company', min_valid_for_seconds=required_lifetime,
)
if not verified['valid'] or verified['url'] != link['url']:
    raise BoxAPIError('delivery_shared_link_not_verified')
# Use verified['url'] in the separately approved draft workflow.
```

An expiring/expired link is extended first without changing its URL. Only a
confirmed validation/policy rejection or insufficient lifetime after readback
permits remove-and-create. Re-creation can invalidate previously distributed
URLs. Unknown write outcomes, auth/permission/rate-limit/concurrency errors stop;
use read-only verification before deciding how to recover. Each write requires
a current ETag, and every final result is read back. Enterprise expiry restrictions
are respected; a recreated link that still expires too soon fails instead of
being treated as ready for delivery. `shared_link()` retains its legacy string
return; use the new methods when expiry and actual effective access matter.
