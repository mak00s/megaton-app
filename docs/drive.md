# Google Drive

Use `python -m megaton_lib.drive_files COMMAND --account ALIAS`.
Treat output as private, including permission identities and file links.

| Command | Inputs | Scope |
| --- | --- | --- |
| search | --name-contains, --text-contains, --mime-type, --modified-after, --limit | drive.readonly |
| meta | --file-id (returns version) | drive.metadata.readonly or drive.readonly |
| export | --file-id, --output, optional --format | drive.readonly |
| permissions | --file-id | drive.readonly |
| create | --input, optional --name, --parent-id, --convert | drive.file or drive |
| update | --file-id, --expected-version, --input and/or --name | drive.file or drive |

Write scopes also cover reads within their reach. Prefer `drive.file` for
app-created files. Google limits access to files authorized for the app.
Creates set a private appProperties marker. With drive.file alone or with
read scopes, update also requires this marker because an OAuth client can
have access to files created elsewhere.
Inaccessible parents or files stop the operation. All commands check the
account via about.get. No consent or scope changes are automatic.

Search excludes trash and combines escaped filters with AND. Export writes a
new 0600 file up to 10 MB. Binary files download as stored. Workspace formats
include pdf (default), docx, xlsx, pptx, csv, txt and md where supported.

Writes preview by default. Review before adding `--apply`. Uploads use one
multipart request up to 5 MB. Create checks the selected folder (default My
Drive root). Update checks version immediately before applying. This check
cannot exclude a concurrent edit or sharing change between requests.
Only active, owned, unshared My Drive targets qualify. Workspace files
support rename only. No moves, deletion, trash, sharing changes or comments.

Ordinary creates reserve an ID with files.generateIds on apply. If the result
is unknown, inspect that ID with meta. Imports (`--convert document`,
`spreadsheet` or `presentation`) cannot use reserved IDs or binary checksums.
Check the returned ID if available, otherwise search by name and inspect
parents. Never replay an uncertain upload.
