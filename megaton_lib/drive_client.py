"""Bounded Drive v3 reads and private My Drive uploads."""

import hashlib
from io import BytesIO
import mimetypes
import os
from pathlib import Path

from .google_personal import PREFIX, InputError, pages

_WRITE = ("drive.file", "drive")
_READ = ("drive.readonly", *_WRITE)
SCOPES = {
    "search": (_READ,),
    "meta": (("drive.metadata.readonly", "drive.metadata", *_READ),),
    "export": (_READ,),
    "permissions": (_READ,),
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
    fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
    return {"file_id": args.file_id, "bytes": len(data)}


def _private(meta):
    return (
        meta.get("ownedByMe") is True
        and meta.get("shared") is False
        and "driveId" not in meta
        and meta.get("trashed") is False
    )


def _checked(api, file_id, *, require_creator=False):
    try:
        fields = FIELDS + ",appProperties" if require_creator else FIELDS
        meta = _meta(api, file_id, fields=fields)
    except Exception:
        raise InputError(
            "対象を確かめられません。drive.file ではアプリがアクセスできる対象に限られます。"
        ) from None
    if not (
        _private(meta)
        and meta.get("id")
        and (file_id == "root" or meta["id"] == file_id)
    ):
        raise InputError("Cannot confirm private, active My Drive ownership.")
    if require_creator and meta.get("appProperties", {}).get(CREATOR_KEY) != "1":
        raise InputError(
            "drive.file ではこの道具が作成したファイルか確かめられません。"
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
        return {
            "items": pages(
                api.files().list,
                "files",
                args.limit,
                q=_query(args),
                fields=f"nextPageToken,files({FIELDS})",
                pageSize=min(args.limit, 1000),
            )
        }
    if name == "meta":
        return {"file": _meta(api, args.file_id)}
    if name == "permissions":
        return {
            "items": pages(
                api.permissions().list,
                "permissions",
                fileId=args.file_id,
                supportsAllDrives=True,
                fields="nextPageToken,permissions(role,type,displayName,emailAddress)",
            )
        }
    if name == "export":
        return _export(api, args)
    if name not in ("create", "update"):
        raise InputError("Unsupported file operation.")
    creating = name == "create"
    if args.name is not None and not args.name.strip():
        raise InputError("File name cannot be blank.")
    media, checksum = _upload(args.input) if args.input is not None else (None, None)
    body = {}
    if creating:
        parent = _checked(api, "root" if args.parent_id is None else args.parent_id)
        if parent.get("mimeType") != FOLDER:
            raise InputError("Parent must be a folder.")
        parents = [parent["id"]]
        # drive.file can also expose files opened through other tools on this client.
        body.update(
            name=args.name or Path(args.input).name,
            parents=parents,
            appProperties={CREATOR_KEY: "1"},
        )
        if args.convert:
            body["mimeType"] = CONVERSIONS[args.convert]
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
        current = _checked(
            api, file_id, require_creator=PREFIX + "drive" not in args.grants
        )
        if not args.expected_version or current.get("version") != args.expected_version:
            raise InputError("File changed. Read meta again.")
        parents = current.get("parents")
        if not parents or current["mimeType"] in (FOLDER, NATIVE + "shortcut"):
            raise InputError("Expected a file with a known parent.")
        native = current["mimeType"].startswith(NATIVE)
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

    def write():
        params = dict(body=body, fields="id")
        if media is not None:
            params["media_body"] = media
        request = (
            api.files().create(**params)
            if creating
            else api.files().update(fileId=file_id, **params)
        )
        return execute_once(request)

    def readback(response):
        saved_id = response["id"]
        if not saved_id or (file_id and saved_id != file_id):
            return None
        result["file_id"] = saved_id
        saved = _meta(api, saved_id)
        if (
            _private(saved)
            and saved.get("id") == saved_id
            and saved.get("name") == expected_name
            and saved.get("parents") == parents
            and (checksum is None or saved.get("md5Checksum") == checksum)
            and (
                not creating
                or not args.convert
                or saved.get("mimeType") == body["mimeType"]
            )
        ):
            return {"file": saved}
        return None

    details = {"file_id": file_id, "parent_id": parents[0]}
    return guard.run_write(
        name,
        account=result["account"],
        apply=args.apply,
        details=details,
        preview=lambda: {"preview": {**body, "md5Checksum": checksum}},
        write=write,
        readback=readback,
    )
