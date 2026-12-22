"""Drive races, least privilege, verification and export safety."""

import os
from types import SimpleNamespace

import pytest

from test_drive_files import FILE, UPDATE, api as api, client


@pytest.fixture
def changing(api):
    respond = api.respond
    api.item["version"] = "17"
    api.change = {}
    api.checked_after_audit = False

    def respond_with_changes(action, params):
        if action == "files.get" and api.log.exists() and not api.writes:
            api.checked_after_audit = api.records()[-1]["phase"] == "before_write"
            target = api.parent if params["fileId"] == "parent" else api.item
            target.update(api.change)
        version = int(api.item["version"])
        data = respond(action, params)
        if action in ("files.update", "files.create"):
            api.item["version"] = str(version + 1)
        return data

    api.respond = respond_with_changes
    return api


def rename(api):
    return [*FILE, "--expected-version", api.item["version"], "--name", "renamed"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("version", "18"),
        ("parents", ["other"]),
        ("shared", True),
        ("driveId", "shared"),
        ("ownedByMe", False),
        ("trashed", True),
        ("mimeType", client.FOLDER),
    ],
)
def test_update_race(changing, field, value):
    api = changing
    api.change = {field: value}
    data = api.invoke("update", *rename(api), "--apply", ok=False)
    assert api.checked_after_audit and not api.writes
    assert data["applied"] is False and data["errors"] == ["DriveWriteSkipped"]
    before, after = api.records()
    assert before["phase"] == "before_write" and after["applied"] is False
    assert after["exception"] == "DriveWriteSkipped" and after["count"] == 0


@pytest.mark.parametrize(
    "change",
    [
        {"shared": True},
        {"ownedByMe": False},
        {"driveId": "shared"},
        {"trashed": True},
        {"mimeType": "text/plain"},
    ],
)
def test_parent_race(changing, change):
    api = changing
    api.change = change
    data = api.invoke(
        "create", *api.upload, "--parent-id", "parent", "--apply", ok=False
    )
    assert [c[0] for c in api.calls] == [
        "about.get",
        "files.get",
        "files.generateIds",
        "files.get",
    ]
    assert not api.writes and api.checked_after_audit and data["applied"] is False
    before, after = api.records()
    assert before["file_id"] == after["file_id"] == "new" and after["applied"] is False


def test_version_advances(changing):
    api = changing
    for version in ("18", "19"):
        data = api.invoke("update", *rename(api), "--apply")
        assert (
            data["file"]["version"] == version
            and data["verification"] == "content_checksum"
        )
    assert api.writes == ["files.update"] * 2


@pytest.mark.parametrize("scope", ["drive.file", "drive"])
def test_preview_marker(api, scope):
    api.grants = {client.PREFIX + scope}
    api.item["appProperties"] = {client.CREATOR_KEY: "1"}
    preview = api.invoke("update", *UPDATE)["preview"]
    assert preview["scope"] == scope and preview["requires_creator_marker"] is (
        scope == "drive.file"
    )
    assert not api.writes and not api.log.exists()


@pytest.mark.parametrize("mismatch", [False, True])
def test_conversion_result(api, mismatch):
    if mismatch:
        api.corrupt = {"mimeType": client.CONVERSIONS["spreadsheet"]}
    data = api.invoke(
        "create", *api.upload, "--convert", "document", "--apply", ok=not mismatch
    )
    before, after = api.records()
    assert before["file_id"] is None and after["file_id"] == data["file_id"] == "item"
    assert after["phase"] == "result" and after["applied"] is True
    if mismatch:
        assert data["errors"] == ["ReadbackFailed"] and not data["verified"]
    else:
        assert data["verified"] and data["verification"] == "metadata_only"
        assert "目で確認" in data["next_action"]


def test_native_rename(api):
    api.item["mimeType"] = client.CONVERSIONS["document"]
    data = api.invoke("update", *UPDATE, "--apply")
    assert data["verification"] == "metadata_only" and "目で確認" in data["next_action"]


def test_metadata_scope(api):
    api.grants = {client.PREFIX + "drive.metadata.readonly"}
    api.invoke("permissions", *FILE)
    assert api.calls[-1][1]["supportsAllDrives"]
    rows = api.invoke("search", "--name-contains", "example")["items"]
    assert rows and all({"ownedByMe", "shared"} <= row.keys() for row in rows)
    params = api.calls[-1][1]
    assert params["corpora"] == "user" and params["includeItemsFromAllDrives"] is False
    assert "ownedByMe,shared" in params["fields"]
    api.calls.clear()
    for args in [
        ("search", "--text-contains", "word"),
        ("export", *FILE, "--output", "unused"),
    ]:
        data = api.invoke(*args, ok=False)
        assert "drive.readonly" in data["next_action"]
    assert not api.calls


@pytest.mark.parametrize("args", [("search",), ("permissions", *FILE)])
def test_minimum_scope_hint(api, args):
    api.grants = set()
    data = api.invoke(*args, ok=False)
    assert (
        "--scopes " + client.PREFIX + "drive.metadata.readonly " in data["next_action"]
    )
    assert not api.calls


def test_refreshed_scopes(api, monkeypatch):
    refreshed = []

    def refresh(request):
        refreshed.append(True)
        creds.granted_scopes = [client.PREFIX + "drive.metadata.readonly"]
        creds.valid = True

    creds = SimpleNamespace(valid=False, granted_scopes=None, refresh=refresh)
    monkeypatch.setattr(
        "google.oauth2.credentials.Credentials.from_authorized_user_info",
        lambda *a, **k: creds,
    )
    data = api.invoke("update", *UPDATE, "--apply", ok=False)
    assert refreshed == [True] and "drive.file" in data["next_action"]
    assert not api.calls and not api.log.exists()


def test_export_failure(api, tmp_path, monkeypatch):
    folder = tmp_path / "exports"
    folder.mkdir()
    out = folder / "out"
    observed = []
    fsync = os.fsync

    def fail(fd):
        if observed:
            return fsync(fd)
        observed.append((os.fstat(fd).st_mode & 0o777, out.exists()))
        raise OSError

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail)
        api.invoke("export", *FILE, "--output", str(out), ok=False)
    assert observed[0] == (0o600, False) and not list(folder.iterdir())


def test_export_symlink(api, tmp_path):
    target = tmp_path / "real"
    target.mkdir()
    link = tmp_path / "link"
    link.symlink_to(target, target_is_directory=True)
    api.invoke("export", *FILE, "--output", str(link / "out"), ok=False)
    assert not list(target.iterdir())


def test_export_race(api, tmp_path, monkeypatch):
    folder = tmp_path / "exports"
    folder.mkdir()
    out = folder / "out"
    link = os.link

    def competing_export(*args, **kwargs):
        out.write_bytes(b"keep")
        return link(*args, **kwargs)

    monkeypatch.setattr(os, "link", competing_export)
    api.invoke("export", *FILE, "--output", str(out), ok=False)
    assert out.read_bytes() == b"keep" and list(folder.iterdir()) == [out]
