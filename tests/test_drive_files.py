import hashlib
import pytest

from google_personal_fake import Fake, missing_scope
from megaton_lib import drive_files as cli, drive_client as client

FILE = ["--file-id", "item"]
UPDATE = [*FILE, "--expected-version", "1", "--name", "private-name"]


class Drive(Fake):
    def about(self):
        return self.resource("about", "get")

    def files(self):
        return self.resource(
            "files",
            "list",
            "get",
            "get_media",
            "export_media",
            "generateIds",
            "create",
            "update",
        )

    def permissions(self):
        return self.resource("permissions", "list")

    def respond(self, action, p):
        if action == "about.get":
            assert p == {"fields": "user(emailAddress)"}
            return {"user": {"emailAddress": "owner"}}
        if action == "files.get":
            if self.denied:
                raise PermissionError
            if p["fileId"] in ("root", "parent"):
                return self.parent.copy()
            return self.item.copy()
        if action == "files.generateIds":
            return {"ids": ["new"]}
        if action == "permissions.list":
            assert "displayName" not in p["fields"]
            return {
                "permissions": [
                    {"type": "user", "role": "owner", "emailAddress": "owner"}
                ]
            }
        if action.endswith(".list"):
            return {
                action.split(".")[0]: [
                    {"name": "private-name"},
                    {"name": "private-name"},
                ],
                "nextPageToken": None if p["pageToken"] else "next",
            }
        if action.endswith("_media"):
            return b"private-content"
        if action in ("files.create", "files.update"):
            if "media_body" in p:
                media = p["media_body"]
                assert not media.resumable()
                self.item["md5Checksum"] = hashlib.md5(
                    media.getbytes(0, media.size()), usedforsecurity=False
                ).hexdigest()
            self.item.update(p["body"])
            self.item.update(version="2", modifiedTime="2030-01-02T00:00:00Z")
            self.item.update(self.corrupt)
            return {"id": self.item["id"]}
        raise AssertionError(action)


@pytest.fixture
def api(monkeypatch, tmp_path, capsys):
    fake = Drive(cli, monkeypatch, tmp_path, capsys)
    private = dict(ownedByMe=True, shared=False, trashed=False)
    fake.parent = dict(id="parent", mimeType=client.FOLDER, **private)
    fake.item = dict(
        id="item",
        name="original",
        mimeType="text/plain",
        parents=["parent"],
        md5Checksum="original",
        appProperties={client.CREATOR_KEY: "1"},
        version="1",
        size="15",
        modifiedTime="2030-01-01T00:00:00Z",
        **private,
    )
    fake.corrupt = {}
    fake.denied = False
    fake.source = tmp_path / "private-name.txt"
    fake.source.write_bytes(b"private-content")
    fake.upload = ["--input", str(fake.source)]
    return fake


@pytest.mark.parametrize(
    "name,methods",
    [
        ("search", ["files.list"] * 2),
        ("permissions", ["permissions.list"]),
        ("meta", ["files.get"]),
        ("export", ["files.get", "files.get_media"]),
        (
            "create",
            [
                "files.get",
                "files.generateIds",
                "files.create",
                "files.get",
                "permissions.list",
            ],
        ),
        (
            "update",
            ["files.get", "permissions.list"] * 2
            + ["files.update", "files.get", "permissions.list"],
        ),
    ],
)
def test_contract(api, name, methods, tmp_path):
    write = name in ("create", "update")
    assert cli.GUARD.operation(name).effects == ((name,) if write else ())
    args = {
        "create": [*api.upload, "--apply"],
        "update": [*UPDATE, *api.upload, "--apply"],
        "search": [
            "--name-contains",
            "a'b\\c",
            "--text-contains",
            "word",
            "--mime-type",
            "text/plain",
            "--modified-after",
            "2030-01-01T00:00:00Z",
            "--limit",
            "3",
        ],
        "export": [*FILE, "--output", str(tmp_path / "out")],
    }
    data = api.invoke(name, *args.get(name, FILE))
    assert [c[0] for c in api.calls] == ["about.get", *methods]
    if name == "search":
        p = api.calls[-1][1]
        assert len(data["items"]) == 3 and p["pageToken"] == "next"
        assert p["q"] == (
            "trashed = false and name contains 'a\\'b\\\\c' and fullText contains 'word' "
            "and mimeType = 'text/plain' and modifiedTime > '2030-01-01T00:00:00Z'"
        )
    if name == "permissions":
        assert (
            "emailAddress" in api.calls[-1][1]["fields"]
            and data["permission_count"] == 1
        )
        assert data["owner_only"] and "items" not in data
    if write:
        p = api.calls[-3][1]
        assert set(p) <= {"body", "fields", "media_body", "fileId"}
        if name == "update":
            assert p["body"] == {"name": "private-name"} and p["fileId"] == "item"
        else:
            assert p["body"] == {
                "id": "new",
                "appProperties": {client.CREATOR_KEY: "1"},
                "parents": ["parent"],
                "name": api.source.name,
            }
            assert api.calls[1][1]["fileId"] == "root"
        assert data["verified"] and data["file"]["version"] == "2"
        assert data["file"]["modifiedTime"] == "2030-01-02T00:00:00Z"
        assert [r["phase"] for r in api.records()] == ["before_write", "result"]
    assert "private-" not in api.log.read_text()


@pytest.mark.parametrize("name", ["create", "update"])
@pytest.mark.parametrize(
    "case", ["preview", "account", "audit", "timeout", "readback", "denied"]
)
def test_guard(api, name, case, monkeypatch):
    if case == "account":
        api.expected = "other"
    if case == "audit":
        monkeypatch.setenv("MEGATON_DRIVE_AUDIT_LOG", "off")
    if case == "timeout":
        api.fail = True
    if case == "readback":
        api.corrupt = {"md5Checksum": "wrong"}
    if case == "denied":
        api.denied = True
    args = api.upload if name == "create" else UPDATE
    data = api.invoke(
        name, *args, *([] if case == "preview" else ["--apply"]), ok=case == "preview"
    )
    if case in ("timeout", "readback"):
        assert len(api.writes) == 1 and not data["verified"] and data["file_id"]
        assert "不明" in data["next_action"] and api.records()[-1]["result"] == "error"
        assert "private-" not in api.log.read_text()
    else:
        assert not api.writes and not api.log.exists()
        if case == "denied":
            assert "drive.file" in data["next_action"]


@pytest.mark.parametrize("name", ["create", "update"])
@pytest.mark.parametrize(
    "change",
    [
        {"shared": True},
        {"driveId": "shared"},
        {"ownedByMe": False},
        {"trashed": True},
        {"shared": None},
    ],
)
def test_private(api, name, change):
    api.parent.update(change)
    api.item.update(change)
    args = [*api.upload, "--parent-id", "parent"] if name == "create" else UPDATE
    api.invoke(name, *args, "--apply", ok=False)
    assert not api.writes


def test_stale_and_nonfolder(api):
    api.item.update(version="2")
    api.invoke("update", *UPDATE, "--apply", ok=False)
    api.parent.update(mimeType="text/plain")
    api.invoke("create", *api.upload, "--parent-id", "parent", "--apply", ok=False)
    assert not api.writes


def test_convert(api):
    api.invoke("create", *api.upload, "--convert", "document", "--apply")
    assert [c[0] for c in api.calls] == [
        "about.get",
        "files.get",
        "files.create",
        "files.get",
        "permissions.list",
    ]
    assert api.calls[-3][1]["body"] == {
        "name": api.source.name,
        "parents": ["parent"],
        "mimeType": client.CONVERSIONS["document"],
        "appProperties": {client.CREATOR_KEY: "1"},
    }


def test_unknown_conversion(api):
    api.fail = True
    data = api.invoke(
        "create", *api.upload, "--convert", "document", "--apply", ok=False
    )
    assert data["file_id"] is None and "検索" in data["next_action"]
    assert api.writes == ["files.create"] and data["parent_id"] == "parent"


def test_content_only(api):
    data = api.invoke(
        "update", *FILE, "--expected-version", "1", *api.upload, "--apply"
    )
    assert data["file"]["name"] == "original"
    assert api.calls[-3][1]["body"] == {}


def test_export(api, tmp_path):
    api.item["mimeType"] = client.CONVERSIONS["document"]
    out = tmp_path / "out"
    args = [*FILE, "--output", str(out), "--format", "md"]
    api.invoke("export", *args)
    assert api.calls[-1][:2] == (
        "files.export_media",
        {"fileId": "item", "mimeType": "text/markdown"},
    )
    assert (
        out.read_bytes() == b"private-content" and out.stat().st_mode & 0o777 == 0o600
    )
    out.write_bytes(b"keep")
    api.invoke("export", *args, ok=False)
    assert out.read_bytes() == b"keep"


def test_limits(api, tmp_path, monkeypatch):
    monkeypatch.setattr(client, "UPLOAD_LIMIT", 1)
    monkeypatch.setattr(client, "EXPORT_LIMIT", 1)
    api.invoke("create", *api.upload, "--apply", ok=False)
    api.invoke("export", *FILE, "--output", str(tmp_path / "out"), ok=False)
    assert not api.writes and not (tmp_path / "out").exists()


@pytest.mark.parametrize("home_mode", ["default", "environment", "explicit"])
def test_scopes(monkeypatch, tmp_path, capsys, home_mode):
    missing_scope(cli, monkeypatch, tmp_path, capsys, ["update", *UPDATE, "--apply"], home_mode)


def test_file_grant_requires_creation_marker(api):
    api.item.pop("appProperties")
    api.grants = {
        cli.common.PREFIX + "drive.file",
        cli.common.PREFIX + "drive.readonly",
    }
    data = api.invoke("update", *UPDATE, "--apply", ok=False)
    assert not api.writes and "drive.file" in data["next_action"]
    api.item["appProperties"] = {client.CREATOR_KEY: "1"}
    api.invoke("update", *UPDATE, "--apply")
    assert "media_body" not in api.calls[-3][1]


def test_metadata_only(api):
    api.grants = {cli.common.PREFIX + "drive.metadata.readonly"}
    api.invoke("meta", *FILE)
    api.invoke("search")
    api.invoke("search", "--name-contains", "report")
    assert api.calls[-1][1]["q"] == "trashed = false and name contains 'report'"
    api.calls.clear()
    api.invoke("search", "--text-contains", "report", ok=False)
    api.invoke("update", *UPDATE, "--apply", ok=False)
    assert not api.calls


def test_unwritable_log(api):
    api.log.parent.mkdir(mode=0o700)
    api.log.mkdir()
    data = api.invoke("create", *api.upload, "--apply", ok=False)
    assert data["errors"] == ["AuditError"] and not api.writes


@pytest.mark.parametrize(
    "field", ["--add-parents", "--remove-parents", "--trashed", "--permissions"]
)
def test_no_unsafe_options(api, field):
    api.invoke("update", *UPDATE, field, "value", ok=False)
    api.invoke("search", "--query", "value", ok=False)
    assert not api.calls


@pytest.mark.parametrize(
    "change",
    [
        {"parents": []},
        {"ownedByMe": False},
        {"shared": True},
        {"trashed": True},
        {"driveId": "shared"},
        {"name": "wrong"},
    ],
)
def test_unsafe_readback(api, change):
    api.corrupt = change
    data = api.invoke("update", *UPDATE, "--apply", ok=False)
    assert data["errors"] == ["ReadbackFailed"] and len(api.writes) == 1
