# Google Drive

Use `python -m megaton_lib.drive_files COMMAND --account ALIAS`.
Treat output as private, including permission identities and file links.

| Command | Inputs | Scope |
| --- | --- | --- |
| search | --name-contains, --mime-type, --modified-after, --limit | drive.metadata.readonly |
| search | with --text-contains | drive.readonly |
| meta | --file-id (returns version) | drive.metadata.readonly |
| export | --file-id, --output, optional --format | drive.readonly |
| permissions | --file-id | drive.metadata.readonly |
| create | --input, optional --name, --parent-id, --convert | drive.file or drive |
| update | --file-id, --expected-version, --input and/or --name | drive.file or drive |

The table lists minimum read scopes. `drive.readonly` also covers metadata.
Write scopes also cover reads within their reach. Prefer `drive.file` for
app-created files. Google limits access to files authorized for the app.
Creates set a private appProperties marker. With drive.file alone or with
read scopes, update also requires this marker because an OAuth client can
have access to files created elsewhere.
Inaccessible parents or files stop the operation. All commands check the
account via about.get. No consent or scope changes are automatic.

Search covers owned files and files shared with the user, excluding shared
drives and trash. It combines escaped filters with AND. Rows include
`ownedByMe` and `shared` (null when unavailable). With an explicit file ID,
meta, export and permissions can access shared drives too, subject to file
permissions and OAuth scopes.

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
