"""Bounded Drive v3 reads and private My Drive uploads."""

import hashlib
from io import BytesIO
import mimetypes
import os
from pathlib import Path
from uuid import uuid4

from .audit_log import write_audit
from .google_personal import PREFIX, InputError, pages
from .service_guard import ReadbackFailed, WriteOutcomeUnknown

_WRITE = ("drive.file", "drive")
_READ = ("drive.readonly", *_WRITE)
_METADATA = ("drive.metadata.readonly", "drive.metadata", *_READ)
SCOPES = {
    "search": lambda args: (_READ if args.text_contains is not None else _METADATA,),
    "meta": (_METADATA,),
    "export": (_READ,),
    "permissions": (_METADATA,),
    "create": (_WRITE,),
    "update": (_WRITE,),
}
FIELDS = (
    "id,name,mimeType,parents,ownedByMe,shared,driveId,trashed,md5Checksum,"
    "size,modifiedTime,version,headRevisionId,webViewLink"
)
NATIVE = "application/vnd.google-apps."
FOLDER = NATIVE + "folder"
CONVERSIONS = {
    kind: NATIVE + kind for kind in ("document", "spreadsheet", "presentation")
}
FORMATS = {
    "pdf": "application/pdf",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "csv": "text/csv",
    "txt": "text/plain",
    "md": "text/markdown",
}
UPLOAD_LIMIT = 5_000_000
EXPORT_LIMIT = 10_000_000
CREATOR_KEY = "megatonDriveFiles"


class DriveWriteSkipped(InputError):
    """The final check stopped the operation before the mutation request."""


def identity(api):
    return (
        api.about()
        .get(fields="user(emailAddress)")
        .execute()["user"]
        .get("emailAddress")
    )


def _query(args):
    clauses = ["trashed = false"]
    for key, value in (
        ("name contains", args.name_contains),
        ("fullText contains", args.text_contains),
        ("mimeType =", args.mime_type),
        ("modifiedTime >", args.modified_after),
    ):
        if value is not None:
            escaped = value.replace("\\", "\\\\").replace("'", "\\'")
            clauses.append(f"{key} '{escaped}'")
    return " and ".join(clauses)


def _meta(api, file_id, *, fields=FIELDS):
    return (
        api.files().get(fileId=file_id, fields=fields, supportsAllDrives=True).execute()
    )


def _export(api, args):
    meta = _meta(api, args.file_id)
    native = meta["mimeType"].startswith(NATIVE)
    if native:
        request = api.files().export_media(
            fileId=args.file_id, mimeType=FORMATS[args.format]
        )
    else:
        if not 0 <= int(meta.get("size", -1)) <= EXPORT_LIMIT:
            raise InputError("Unknown size or download exceeds 10 MB.")
        request = api.files().get_media(fileId=args.file_id, supportsAllDrives=True)
        if int(meta["size"]):
            # Bound the requested range even if the file grows after metadata lookup.
            request.headers["Range"] = f"bytes=0-{EXPORT_LIMIT}"
    data = request.execute()
    if len(data) > EXPORT_LIMIT:
        raise InputError("Export exceeds 10 MB.")
    if not native and len(data) != int(meta["size"]):
        raise InputError("File size changed during download.")
    _save_export(Path(args.output), data)
    return {"file_id": args.file_id, "bytes": len(data)}


def _save_export(path, data):
    # Pin the directory for creation, publication and cleanup. link never replaces.
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        temp = f".drive-{uuid4().hex}.tmp"
        fd = os.open(
            temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory
        )
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.link(temp, path.name, src_dir_fd=directory, dst_dir_fd=directory)
        finally:
            os.unlink(temp, dir_fd=directory)
    finally:
        os.close(directory)


def _private(meta):
    return (
        meta.get("ownedByMe") is True
        and meta.get("shared") is False
        and "driveId" not in meta
        and meta.get("trashed") is False
    )


def _permission_summary(api, file_id, account, *, checking=False):
    """Only return aggregate information. A write requires a single complete page."""
    count = 0
    token = None
    while True:
        first_page = token is None
        try:
            page = (
                api.permissions()
                .list(
                    fileId=file_id,
                    supportsAllDrives=True,
                    pageToken=token,
                    fields="nextPageToken,permissions(role,type,emailAddress)",
                )
                .execute()
            )
            entries = page["permissions"]
            count += len(entries)
            token = page.get("nextPageToken")
        except Exception:
            raise InputError(
                "共有の状態を確かめられません。permissions.list を取得できませんでした。"
                "drive.file はアプリがアクセスできる対象に限られます。"
                "権限の閲覧には drive.metadata.readonly でも対応できます。"
            ) from None
        if not token or checking:
            break
    owner = entries[0] if first_page and not token and count == 1 else {}
    return {
        "permission_count": None if token else count,
        "owner_only": owner.get("role") == "owner"
        and owner.get("type") == "user"
        and (owner.get("emailAddress") or "").casefold() == account.casefold(),
    }


def _checked(api, file_id, *, require_creator=False):
    try:
        fields = FIELDS + ",appProperties" if require_creator else FIELDS
        meta = _meta(api, file_id, fields=fields)
    except Exception:
        raise InputError(
            "対象を確かめられません。drive.file ではアプリがアクセスできる対象に限られます。"
            "--allow-unmarked を付けてもアクセス権は増えません。"
        ) from None
    if not (
        _private(meta)
        and meta.get("id")
        and (file_id == "root" or meta["id"] == file_id)
    ):
        raise InputError("Cannot confirm private, active My Drive ownership.")
    if require_creator and (meta.get("appProperties") or {}).get(CREATOR_KEY) != "1":
        raise InputError(
            "この道具の作成目印がありません。対象を確認して --allow-unmarked を明示してください。"
            "drive.file のアクセス範囲は変わりません。"
        )
    return meta


def _upload(path):
    from googleapiclient.http import MediaIoBaseUpload

    with Path(path).open("rb") as stream:
        data = stream.read(UPLOAD_LIMIT + 1)
    if len(data) > UPLOAD_LIMIT:
        raise InputError("Upload exceeds 5 MB.")
    mime = mimetypes.guess_type(path)[0] or "application/octet-stream"
    media = MediaIoBaseUpload(BytesIO(data), mimetype=mime, resumable=False)
    return media, hashlib.md5(data, usedforsecurity=False).hexdigest()


def run(api, args, result, guard):
    from .google_write import execute_once

    name = args.command
    if name == "search":
        items = pages(
            api.files().list,
            "files",
            args.limit,
            corpora="user",
            spaces="drive",
            includeItemsFromAllDrives=False,
            q=_query(args),
            fields=f"nextPageToken,files({FIELDS})",
            pageSize=min(args.limit, 1000),
        )
        for item in items:
            item.setdefault("ownedByMe", None)
            item.setdefault("shared", None)
        return {"items": items}
    if name == "meta":
        return {"file": _meta(api, args.file_id)}
    if name == "permissions":
        return _permission_summary(api, args.file_id, result["account"])
    if name == "export":
        return _export(api, args)
    if name not in ("create", "update"):
        raise InputError("Unsupported file operation.")
    creating = name == "create"
    if not creating:
        result["allow_unmarked"] = args.allow_unmarked

    def check_permissions(target):
        result.update(permission_count=None, owner_only=False)
        result.update(
            _permission_summary(api, target, result["account"], checking=True)
        )
        if not result["owner_only"]:
            raise InputError(
                "共有の状態を確かめられません。確認済みの本人の所有権1件だけが必要です。"
            )

    if args.name is not None and not args.name.strip():
        raise InputError("File name cannot be blank.")
    media, checksum = _upload(args.input) if args.input is not None else (None, None)
    body = {}
    preview = {}
    expected_type = None
    if creating:
        parent = _checked(api, "root" if args.parent_id is None else args.parent_id)
        if parent.get("mimeType") != FOLDER:
            raise InputError("Parent must be a folder.")
        parents = [parent["id"]]
        if args.parent_id is not None:
            check_permissions(parents[0])
        # drive.file can also expose files opened through other tools on this client.
        body.update(
            name=args.name or Path(args.input).name,
            parents=parents,
            appProperties={CREATOR_KEY: "1"},
        )
        if args.convert:
            body["mimeType"] = CONVERSIONS[args.convert]
            expected_type = body["mimeType"]
            checksum = None
        elif args.apply:
            # Drive does not accept pre-generated IDs for Workspace imports.
            body["id"] = (
                api.files()
                .generateIds(count=1, space="drive", type="files")
                .execute()["ids"][0]
            )
            if not body["id"]:
                raise InputError("Drive did not reserve a file ID.")
        file_id = body.get("id")
        result["parent_id"] = parent["id"]
        expected_name = body["name"]
    else:
        file_id = args.file_id
        require_creator = not args.allow_unmarked
        preview.update(
            scope="drive" if PREFIX + "drive" in args.grants else "drive.file",
            requires_creator_marker=require_creator,
            allow_unmarked=args.allow_unmarked,
        )
        current = _checked(api, file_id, require_creator=require_creator)
        if not args.expected_version or current.get("version") != args.expected_version:
            raise InputError("File changed. Read meta again.")
        parents = list(current.get("parents") or [])
        if not parents or current["mimeType"] in (FOLDER, NATIVE + "shortcut"):
            raise InputError("Expected a file with a known parent.")
        check_permissions(file_id)
        native = current["mimeType"].startswith(NATIVE)
        if native:
            expected_type = current["mimeType"]
        if native and media:
            raise InputError("Only rename is supported for Workspace files.")
        if args.name is not None:
            body["name"] = args.name
        elif media is None:
            raise InputError("Specify --input or --name.")
        expected_name = args.name or current["name"]
        if media is None and not native:
            checksum = current.get("md5Checksum")
            if not checksum:
                raise InputError("Cannot verify existing checksum.")

    result["file_id"] = file_id
    preview.update(body, md5Checksum=checksum)

    def recheck():
        if creating:
            if args.parent_id is not None:
                latest = _checked(api, parents[0])
                if latest.get("mimeType") != FOLDER:
                    raise InputError("Parent is no longer a folder.")
                check_permissions(parents[0])
        else:
            latest = _checked(api, file_id, require_creator=require_creator)
            if (
                latest.get("version") != args.expected_version
                or latest.get("parents") != parents
                or latest.get("mimeType") != current["mimeType"]
            ):
                raise InputError("File changed.")
            check_permissions(file_id)

    def write():
        params = dict(body=body, fields="id")
        if media is not None:
            params["media_body"] = media
        request = (
            api.files().create(**params)
            if creating
            else api.files().update(fileId=file_id, **params)
        )
        try:
            recheck()
        except InputError as exc:
            raise DriveWriteSkipped(
                f"直前の確認で停止し、書き込んでいません。{exc}"
            ) from None
        except Exception:
            raise DriveWriteSkipped(
                "直前の確認に失敗したため書き込んでいません。対象を再確認してください。"
            ) from None
        return execute_once(request)

    def readback(response):
        saved_id = response["id"]
        if not saved_id or (file_id and saved_id != file_id):
            return None
        result["file_id"] = saved_id
        saved = _meta(api, saved_id)
        if creating and args.parent_id is not None:
            check_permissions(parents[0])
        check_permissions(saved_id)
        if (
            _private(saved)
            and saved.get("id") == saved_id
            and saved.get("name") == expected_name
            and saved.get("parents") == parents
            and (checksum is None or saved.get("md5Checksum") == checksum)
            and (expected_type is None or saved.get("mimeType") == expected_type)
        ):
            if checksum is None:
                return {
                    "file": saved,
                    "verification": "metadata_only",
                    "next_action": "メタデータのみ確認しました。ファイルを開き、中身を目で確認してください。",
                }
            return {"file": saved, "verification": "content_checksum"}
        return None

    def details():
        return {
            "file_id": result["file_id"],
            "parent_id": parents[0],
            **{
                key: result[key]
                for key in ("allow_unmarked", "permission_count", "owner_only")
                if key in result
            },
        }

    def record(applied, exception=None):
        write_audit(
            guard.service,
            operation=name,
            account=result["account"],
            apply=True,
            phase="result",
            ok=exception is None,
            count=int(exception is None),
            exception=exception,
            details={**details(), "applied": applied},
        )

    # The guard snapshots details before the upload. Only readback knows an import's ID.
    try:
        data = guard.run_write(
            name,
            account=result["account"],
            apply=args.apply,
            details=details(),
            preview=lambda: {"preview": preview},
            write=write,
            readback=readback,
            record_result=False,
        )
    except WriteOutcomeUnknown as exc:
        if isinstance(exc.original, DriveWriteSkipped):
            record(False, exc.exception_type)
            raise exc.original from None
        record(None, exc.exception_type)
        raise
    except ReadbackFailed as exc:
        record(True, exc.exception_type)
        raise
    if args.apply:
        record(True)
    return data
