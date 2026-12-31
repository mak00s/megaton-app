# Google Drive

Use `python -m megaton_lib.drive_files COMMAND --account ALIAS`.
Treat output as private, including file links.

| Command | Inputs | Scope |
| --- | --- | --- |
| search | --name-contains, --mime-type, --modified-after, --limit | drive.metadata.readonly |
| search | with --text-contains | drive.readonly |
| meta | --file-id (returns version) | drive.metadata.readonly |
| export | --file-id, --output, optional --format | drive.readonly |
| permissions | --file-id | drive.metadata.readonly |
| create | --input, optional --name, --parent-id, --convert | drive.file or drive |
| update | --file-id, --expected-version, --input and/or --name, optional --allow-unmarked | drive.file or drive |

The table lists minimum read scopes. `drive.readonly` also covers metadata.
Use separate tokens for Calendar, Drive writes (`drive.file` only) and
Drive reads (`drive.readonly`). Avoid the broad `drive` grant. In a store
with one token per account, aliases for the same account share that token.
Use isolated credential stores to keep grants separate for the same account.
With `drive.file` alone, plan on permissions.list working only for files and
folders created by the app. Google enforces app access. This CLI does not
create folders, so an existing parent may be inaccessible. Use the My Drive
root when appropriate.

Creates set a private appProperties marker. Update requires this marker
even with full Drive access. For a reviewed, accessible file without the
marker, `--allow-unmarked` records `allow_unmarked=true` in the preview,
apply result and audit records. It cannot grant access to a file or bypass
any ownership, sharing or version checks.
Inaccessible parents or files stop the operation. All commands check the
account via about.get. No consent or scope changes are automatic.

Search covers owned files and files shared with the user, excluding shared
drives and trash. It combines escaped filters with AND. Rows include
`ownedByMe` and `shared` (null when unavailable). With an explicit file ID,
meta, export and permissions can access shared drives too, subject to file
permissions and OAuth scopes.

The permissions command returns only `permission_count` and `owner_only`
for the access list. Writes require exactly one user permission with the
owner role and the checked account's email. An incomplete page, additional
entry or unreadable list stops the operation even when `shared=false`.
Preview and the final pre-write check inspect the explicitly selected
parent or update target. Readback checks the saved file and any explicitly
selected parent. The implicit root needs no parent permission lookup.
An incomplete write check reports a null count. A failed check after the
write requires inspection without retrying.

Export writes a temporary 0600 file in the destination directory, then
links it into place without overwriting. A symlink as the immediate parent
is rejected. The limit is 10 MB. Binary files download as stored. Workspace formats
include pdf (default), docx, xlsx, pptx, csv, txt and md where supported.

Writes preview by default. Review before adding `--apply`. Uploads use one
multipart request up to 5 MB. Create checks the selected folder (default My
Drive root). Update previews show `scope` and `requires_creator_marker`.
After logging the attempt, create rechecks an explicitly selected parent.
Update rechecks version, parent IDs, type, ownership, sharing, drive and
trash status against the initial check in the same invocation. A failed
check records `applied=false`. An unknown write records `applied=null`.
Concurrent edits, moves or sharing changes can still occur between this
last check and the write. The check and write are separate requests.
Only active, owned, unshared My Drive targets qualify. Workspace files
support rename only. No moves, deletion, trash, sharing changes or comments.

For successful writes, `verified=true` applies only to the reported
`verification` scope. `content_checksum` includes MD5 verification.
`metadata_only` checks name, parents, ownership, sharing, drive, trash
status and format for imports and Workspace renames. Open the file and
inspect the content manually in this case.

Ordinary creates reserve an ID with files.generateIds on apply. If the result
is unknown, inspect that ID with meta. Imports (`--convert document`,
`spreadsheet` or `presentation`) cannot use reserved IDs or binary checksums.
Check the returned ID if available, otherwise search by name and inspect
parents. Never replay an uncertain upload.

Use `--home` on the operation or set `MEGATON_HOME` to select a dedicated credential store.
If a scope is missing, `next_action` includes `megaton auth --home <STORE> login …`
when the selected store differs from the default.
