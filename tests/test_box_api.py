import hashlib
import json
import time
import unicodedata
from unittest.mock import Mock

import pytest
import requests

from megaton_lib.box_api import (
    BoxAPIError,
    BoxArtifactClient,
    OAuthTokenFile,
    upload_files_to_box_folder_via_api_sync,
)


def response(data, status=200):
    return Mock(status_code=status, json=lambda: data)


def client(*responses, write=True):
    session = Mock()
    session.request.side_effect = [
        response({"login": "owner@example.test"}),
        *responses,
    ]
    api = BoxArtifactClient(
        "private-token",
        expected_login="owner@example.test",
        session=session,
        allow_write=write,
    )
    return api, session


def artifact(tmp_path):
    path = tmp_path / "report.xlsx"
    path.write_bytes(b"report")
    return path, hashlib.sha1(b"report").hexdigest()


def test_actor_mismatch():
    session = Mock()
    session.request.return_value = response({"login": "other@example.test"})
    with pytest.raises(BoxAPIError, match="box_actor_mismatch"):
        BoxArtifactClient("token", expected_login="owner@example.test", session=session)


def test_new_upload_attributes_first_and_readback(tmp_path):
    path, digest = artifact(tmp_path)
    verified = {"id": "2", "name": path.name, "sha1": digest, "parent": {"id": "1"}}
    api, session = client(
        response({"entries": [], "total_count": 0}),
        response({"entries": [{"id": "2"}]}),
        response(verified),
    )
    assert api.upload("1", path)["upload_status"] == "created"
    call = session.request.call_args_list[2]
    assert call.args[1] == "https://upload.box.com/api/2.0/files/content"
    assert [part[0] for part in call.kwargs["files"]] == ["attributes", "file"]
    assert call.kwargs["allow_redirects"] is False


def test_identical_skip_and_changed_requires_policy(tmp_path):
    path, digest = artifact(tmp_path)
    api, session = client(
        response(
            {
                "entries": [
                    {"id": "2", "type": "file", "name": path.name, "sha1": digest}
                ],
                "total_count": 1,
            }
        )
    )
    assert api.upload("1", path)["upload_status"] == "skipped_identical"
    assert session.request.call_count == 2
    api, _ = client(
        response(
            {
                "entries": [
                    {"id": "2", "type": "file", "name": path.name, "sha1": "different"}
                ],
                "total_count": 1,
            }
        )
    )
    with pytest.raises(BoxAPIError, match="existing_file_requires_version_policy"):
        api.upload("1", path)


def test_version_uses_etag_and_existing_id(tmp_path):
    path, digest = artifact(tmp_path)
    api, session = client(
        response(
            {
                "entries": [
                    {
                        "id": "2",
                        "type": "file",
                        "name": path.name,
                        "sha1": "old",
                        "etag": "3",
                    }
                ],
                "total_count": 1,
            }
        ),
        response({"entries": [{"id": "2"}]}),
        response({"id": "2", "name": path.name, "sha1": digest, "parent": {"id": "1"}}),
    )
    assert (
        api.upload("1", path, existing_policy="version")["upload_status"] == "versioned"
    )
    call = session.request.call_args_list[2]
    assert call.args[1].endswith("/files/2/content")
    assert call.kwargs["headers"]["If-Match"] == "3"


def test_unknown_write_never_retries_and_no_secret():
    api, session = client(requests.Timeout("private-token upstream-details"))
    with pytest.raises(BoxAPIError, match="^write_outcome_unknown$"):
        api.request("POST", "/folders", json={})
    assert session.request.call_count == 2


def test_write_disabled():
    api, session = client(write=False)
    with pytest.raises(BoxAPIError, match="write_not_enabled"):
        api.request("POST", "/folders", json={})
    assert session.request.call_count == 1


@pytest.mark.parametrize(
    "url",
    [
        "http://app.box.com/file/1",
        "https://evil.test/file/1",
        "https://user:password@app.box.com/file/1",
        "https://app.box.com/file/no",
    ],
)
def test_url_allowlist(url):
    api, session = client()
    with pytest.raises(BoxAPIError):
        api.resolve(url)
    assert session.request.call_count == 1


def test_shared_link_cannot_broaden():
    api, session = client(response({"shared_link": None}))
    with pytest.raises(BoxAPIError, match="shared_access_requires_separate_approval"):
        api.shared_link("file", "1", "open")
    assert session.request.call_count == 2


def test_duplicate_batch_fails_before_auth(tmp_path):
    path, _ = artifact(tmp_path)
    with pytest.raises(BoxAPIError, match="duplicate_batch_file_names"):
        upload_files_to_box_folder_via_api_sync(
            parent_folder_url="https://app.box.com/folder/1", file_paths=[path, path]
        )


def test_download_blocks_untrusted_redirect(tmp_path):
    api, session = client()
    session.get.return_value = Mock(
        status_code=302, headers={"Location": "https://evil.test/download"}
    )
    with pytest.raises(BoxAPIError, match="unsafe_download_redirect"):
        api.download({"id": "1", "name": "report.xlsx", "size": 1}, tmp_path)
    assert not (tmp_path / "report.xlsx").exists()


def test_download_hash_failure_removes_temp(tmp_path):
    api, session = client()
    session.get.return_value = Mock(status_code=200, iter_content=lambda n: [b"data"])
    with pytest.raises(BoxAPIError, match="download_integrity_failed"):
        api.download(
            {"id": "1", "name": "report.xlsx", "size": 4, "sha1": "wrong"}, tmp_path
        )
    assert list(tmp_path.iterdir()) == []


def test_refresh_rotation_and_uncertain_refresh(tmp_path, monkeypatch):
    path = tmp_path / "token.json"
    path.write_text(
        json.dumps(
            dict(
                client_id="id",
                client_secret="secret",
                refresh_token="old",
                access_token="expired",
                expires_at=0,
            )
        )
    )
    path.chmod(0o600)
    post = Mock(
        return_value=response(
            dict(access_token="new", refresh_token="rotated", expires_in=3600)
        )
    )
    monkeypatch.setattr(requests, "post", post)
    assert OAuthTokenFile(path)() == "new"
    assert json.loads(path.read_text())["refresh_token"] == "rotated"
    assert path.stat().st_mode & 0o077 == 0
    assert OAuthTokenFile(path)() == "new"
    assert post.call_count == 1
    data = json.loads(path.read_text())
    data["expires_at"] = time.time() - 1
    path.write_text(json.dumps(data))
    post.side_effect = requests.Timeout("secret")
    with pytest.raises(BoxAPIError, match="reauthentication_required"):
        OAuthTokenFile(path)()
    assert json.loads(path.read_text())["refresh_pending"] is True
    with pytest.raises(BoxAPIError, match="reauthentication_required"):
        OAuthTokenFile(path)()
    assert post.call_count == 2


def test_download_cdn_has_no_bearer_and_verified_bytes(tmp_path, monkeypatch):
    api, session = client()
    session.get.return_value = Mock(
        status_code=302, headers={"Location": "https://dl.boxcloud.com/download/signed"}
    )
    cdn = Mock(return_value=Mock(status_code=200, iter_content=lambda n: [b"data"]))
    monkeypatch.setattr(requests, "get", cdn)
    destination = api.download(
        {
            "id": "1",
            "name": "report.xlsx",
            "size": 4,
            "sha1": hashlib.sha1(b"data").hexdigest(),
        },
        tmp_path,
    )
    assert destination.read_bytes() == b"data"
    assert "headers" not in cdn.call_args.kwargs
    assert cdn.call_args.kwargs["allow_redirects"] is False


def test_folder_batch_creates_then_verifies_and_returns_ui_contract(tmp_path):
    path, digest = artifact(tmp_path)
    api, session = client(
        response({"id": "1", "type": "folder"}),
        response({"entries": [], "total_count": 0}),
        response({"id": "3"}),
        response({"name": "202609", "parent": {"id": "1"}}),
        response({"entries": [], "total_count": 0}),
        response({"entries": [{"id": "2"}]}),
        response({"id": "2", "name": path.name, "sha1": digest, "parent": {"id": "3"}}),
    )
    result = upload_files_to_box_folder_via_api_sync(
        parent_folder_url="https://app.box.com/folder/1",
        target_subfolder_name="202609",
        file_paths=[path],
        client=api,
    )[0]
    assert result["folder_created"] is True
    assert result["upload_mode"] == "box-api"
    assert result["web_url"] == "https://app.box.com/file/2"
    assert result["sha1"] == digest


def test_shared_context_propagates_only_to_box_api():
    api, session = client(
        response({"id": "1", "type": "folder"}),
        response({"entries": [], "total_count": 0}),
    )
    api.resolve("https://app.box.com/s/sharedkey")
    api.children("1")
    assert (
        session.request.call_args.kwargs["headers"]["BoxApi"]
        == "shared_link=https://app.box.com/s/sharedkey"
    )


def test_insecure_token_file_fails_without_request(tmp_path):
    path = tmp_path / "token.json"
    path.write_text("{}")
    path.chmod(0o644)
    with pytest.raises(BoxAPIError, match="token_file_permissions_require_0600"):
        OAuthTokenFile(path)()


@pytest.mark.parametrize("host", ["example.box.com", "example.app.box.com"])
def test_enterprise_shared_link_header_has_no_query_or_fragment(host):
    api, session = client(response({"id": "1", "type": "folder"}))
    api.resolve(f"https://{host}/s/key123?utm_source=email&unexpected=1#fragment")
    assert session.request.call_args.args[1] == "https://api.box.com/2.0/shared_items"
    assert (
        session.request.call_args.kwargs["headers"]["BoxApi"]
        == f"shared_link=https://{host}/s/key123"
    )


@pytest.mark.parametrize("host", ["box.com.evil.test", "evilbox.com", "a.b.box.com"])
def test_shared_link_host_lookalike_rejected(host):
    api, session = client()
    with pytest.raises(BoxAPIError, match="invalid_box_url"):
        api.resolve(f"https://{host}/s/key123")
    assert session.request.call_count == 1


@pytest.mark.parametrize(
    "level", [["2026-09", "September"], ("2026-09",), {"name": "2026-09"}, 202609, None]
)
def test_non_string_folder_rejected_before_auth(tmp_path, level):
    path, _ = artifact(tmp_path)
    with pytest.raises(BoxAPIError, match="subfolder_name_must_be_string"):
        upload_files_to_box_folder_via_api_sync(
            parent_folder_url="https://app.box.com/folder/1",
            target_subfolder_name=level,
            file_paths=[path],
        )


@pytest.mark.parametrize("target", ["file", "folder"])
@pytest.mark.parametrize("access", ["company", "open", "invited"])
def test_link_failure_retains_all_upload_results(tmp_path, target, access):
    path, digest = artifact(tmp_path)
    api = Mock()
    api.resolve.return_value = {"id": "1", "type": "folder"}
    api.upload.return_value = {"id": "2", "sha1": digest, "upload_status": "created"}
    api.shared_link.side_effect = BoxAPIError(
        "shared_access_requires_separate_approval"
    )
    results = upload_files_to_box_folder_via_api_sync(
        parent_folder_url="https://app.box.com/folder/1",
        file_paths=[path],
        client=api,
        create_shared_link=True,
        shared_link_target=target,
        shared_link_access=access,
    )
    assert results[0]["file_id"] == "2"
    assert results[0]["upload_status"] == "created"
    prefix = "folder_" if target == "folder" else ""
    assert results[0][prefix + "shared_link_status"] == "failed"
    assert (
        results[0][prefix + "shared_link_error"]
        == "shared_access_requires_separate_approval"
    )


def test_existing_zip_prevents_folder_content_download(tmp_path):
    import asyncio
    from megaton_lib.box_api import download_from_box_via_api

    (tmp_path / "box-download.zip").write_bytes(b"existing")
    api = Mock()
    api.resolve.return_value = {"id": "1", "type": "folder"}
    with pytest.raises(BoxAPIError, match="download_destination_exists"):
        asyncio.run(
            download_from_box_via_api(
                url="https://app.box.com/folder/1",
                download_dir=tmp_path,
                expected_folder_file_names=["report.xlsx"],
                client=api,
            )
        )
    api.children.assert_not_called()
    api.download.assert_not_called()
    assert (tmp_path / "box-download.zip").read_bytes() == b"existing"


def test_connect_timeout_unlocks_for_later_explicit_refresh(tmp_path, monkeypatch):
    path = tmp_path / "token.json"
    path.write_text(
        json.dumps(
            dict(
                client_id="id",
                client_secret="secret",
                refresh_token="old",
                access_token="expired",
                expires_at=0,
            )
        )
    )
    path.chmod(0o600)
    post = Mock(
        side_effect=[
            requests.ConnectTimeout("secret"),
            response(
                dict(access_token="new", refresh_token="rotated", expires_in=3600)
            ),
        ]
    )
    monkeypatch.setattr(requests, "post", post)
    with pytest.raises(BoxAPIError, match="refresh_connection_timeout"):
        OAuthTokenFile(path)()
    assert json.loads(path.read_text())["refresh_pending"] is False
    assert OAuthTokenFile(path)() == "new"
    assert post.call_count == 2


@pytest.mark.parametrize(
    "failure", [requests.ConnectionError("secret"), response({}, 503)]
)
def test_ambiguous_refresh_still_requires_reauthentication(
    tmp_path, monkeypatch, failure
):
    path = tmp_path / "token.json"
    path.write_text(
        json.dumps(
            dict(
                client_id="id",
                client_secret="secret",
                refresh_token="old",
                access_token="expired",
                expires_at=0,
            )
        )
    )
    path.chmod(0o600)
    post = (
        Mock(side_effect=failure)
        if isinstance(failure, Exception)
        else Mock(return_value=failure)
    )
    monkeypatch.setattr(requests, "post", post)
    with pytest.raises(BoxAPIError, match="reauthentication_required"):
        OAuthTokenFile(path)()
    with pytest.raises(BoxAPIError, match="reauthentication_required"):
        OAuthTokenFile(path)()
    assert post.call_count == 1


@pytest.mark.parametrize("box_form,local_form", [("NFD", "NFC"), ("NFC", "NFD")])
def test_unicode_equivalent_name_versions_existing_without_rename(tmp_path, box_form, local_form):
    base_name = "月次レポート.xlsx"
    box_name = unicodedata.normalize(box_form, base_name)
    local_name = unicodedata.normalize(local_form, base_name)
    path = tmp_path / local_name
    path.write_bytes(b"updated report")
    digest = hashlib.sha1(b"updated report").hexdigest()
    existing = {"id": "2", "type": "file", "name": box_name, "sha1": "old", "etag": "3"}
    api, session = client(
        response({"entries": [existing], "total_count": 1}),
        response({"entries": [{"id": "2"}]}),
        response({"id": "2", "name": box_name, "sha1": digest, "parent": {"id": "1"}}),
    )
    result = api.upload("1", path, existing_policy="version")
    assert result["upload_status"] == "versioned"
    assert result["name"] == box_name
    call = session.request.call_args_list[2]
    assert call.args[1] == "https://upload.box.com/api/2.0/files/2/content"
    assert call.kwargs["headers"]["If-Match"] == "3"
    attributes = json.loads(call.kwargs["files"][0][1][1])
    assert attributes == {"name": box_name}


def test_unicode_equivalent_identical_file_is_skipped(tmp_path):
    path = tmp_path / unicodedata.normalize("NFC", "レポート.xlsx")
    path.write_bytes(b"report")
    existing = {"id": "2", "type": "file", "name": unicodedata.normalize("NFD", path.name),
                "sha1": hashlib.sha1(b"report").hexdigest()}
    api, session = client(response({"entries": [existing], "total_count": 1}))
    assert api.upload("1", path, existing_policy="version")["upload_status"] == "skipped_identical"
    assert session.request.call_count == 2


def test_unicode_equivalent_batch_names_fail_before_auth(tmp_path):
    paths = []
    for index, form in enumerate(("NFD", "NFC")):
        directory = tmp_path / str(index)
        directory.mkdir()
        path = directory / unicodedata.normalize(form, "レポート.xlsx")
        path.write_bytes(b"report")
        paths.append(path)
    api = Mock()
    with pytest.raises(BoxAPIError, match="duplicate_batch_file_names"):
        upload_files_to_box_folder_via_api_sync(
            parent_folder_url="https://app.box.com/folder/1", file_paths=paths, client=api)
    api.resolve.assert_not_called()
    api.upload.assert_not_called()


@pytest.mark.parametrize("verified_name", ["different.xlsx", None])
def test_upload_verification_rejects_different_or_missing_name(tmp_path, verified_name):
    path, digest = artifact(tmp_path)
    api, session = client(
        response({"entries": [], "total_count": 0}),
        response({"entries": [{"id": "2"}]}),
        response({"id": "2", "name": verified_name, "sha1": digest, "parent": {"id": "1"}}),
    )
    with pytest.raises(BoxAPIError, match="upload_verification_failed"):
        api.upload("1", path)
    assert session.request.call_count == 4


LINK_NOW = 1800000000


def link_data(*, remaining=1209600, access="company", url="https://app.box.com/s/link123"):
    from datetime import datetime, timezone
    expiry = (datetime.fromtimestamp(LINK_NOW + remaining, timezone.utc).isoformat()
              if remaining is not None else None)
    return {"url": url, "access": access, "effective_access": access, "unshared_at": expiry}


def link_item(link, etag="1"):
    return {"id": "2", "type": "file", "etag": etag, "shared_link": link}


@pytest.fixture
def link_clock(monkeypatch):
    monkeypatch.setattr("megaton_lib.box_api.time.time", lambda: LINK_NOW)


@pytest.mark.parametrize("remaining,minimum,valid,reason", [
    (None, 604800, True, "ok"), (604800, 604800, True, "ok"),
    (604799, 604800, False, "expiring"), (1, 0, True, "ok"),
    (0, 0, False, "expired"), (-1, 604800, False, "expired"),
])
def test_verify_shared_link_lifetime_read_only(link_clock, remaining, minimum, valid, reason):
    link = link_data(remaining=remaining)
    api, session = client(response(link_item(link)), write=False)
    result = api.verify_shared_link("file", "2", "company", min_valid_for_seconds=minimum)
    assert result["valid"] is valid and result["reason"] == reason
    assert {key: result[key] for key in link} == link
    assert all(call.args[0] == "GET" for call in session.request.call_args_list)


@pytest.mark.parametrize("link,reason", [
    (None, "missing"), ([], "invalid_metadata"),
    ({"url": "https://app.box.com/s/key", "effective_access": "company"}, "invalid_metadata"),
    ({**link_data(), "unshared_at": "not a timestamp"}, "invalid_metadata"),
    ({**link_data(), "unshared_at": "2027-01-01T00:00:00"}, "invalid_metadata"),
    ({**link_data(), "effective_access": "invited"}, "access_mismatch"),
    ({**link_data(), "effective_access": None}, "access_mismatch"),
    ({**link_data(), "url": ""}, "invalid_metadata"),
])
def test_verify_shared_link_invalid_states(link_clock, link, reason):
    api, session = client(response(link_item(link)), write=False)
    result = api.verify_shared_link("file", "2", "company", min_valid_for_seconds=604800)
    assert result["valid"] is False and result["reason"] == reason
    assert session.request.call_count == 2


@pytest.mark.parametrize("minimum", [-1, True, 1.5, "604800", None, 10**1000])
def test_bad_link_lifetime_rejected_before_request(minimum):
    api, session = client()
    for method in (api.verify_shared_link, api.ensure_shared_link):
        with pytest.raises(BoxAPIError, match="invalid_min_valid_for_seconds"):
            method("file", "2", "company", min_valid_for_seconds=minimum)
    assert session.request.call_count == 1


@pytest.mark.parametrize("kind", ["file", "folder"])
def test_ensure_reuses_healthy_company_link_without_write_approval(link_clock, kind):
    api, session = client(response(link_item(link_data())), write=False)
    result = api.ensure_shared_link(kind, "2", "company", min_valid_for_seconds=604800)
    assert result["action"] == "reused" and result["valid"]
    assert session.request.call_count == 2
    assert session.request.call_args.args[1].endswith(f"/{kind}s/2")


@pytest.mark.parametrize("link", [None, link_data(remaining=-1), link_data(remaining=60)])
def test_company_creation_or_renewal_requires_explicit_approval(link_clock, link):
    api, session = client(response(link_item(link)))
    with pytest.raises(BoxAPIError, match="shared_access_requires_separate_approval"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800)
    assert session.request.call_count == 2


@pytest.mark.parametrize("access,approved", [("company", True), ("invited", False)])
def test_ensure_creates_and_reads_back_policy_expiry(link_clock, access, approved):
    link = link_data(access=access)
    api, session = client(response(link_item(None)), response({}), response(link_item(link)))
    result = api.ensure_shared_link("file", "2", access, min_valid_for_seconds=604800,
                                   allow_company=approved)
    assert result["action"] == "created" and result["valid"]
    assert result["unshared_at"] == link["unshared_at"]
    call = session.request.call_args_list[2]
    assert call.args[0] == "PUT" and call.kwargs["json"] == {"shared_link": {"access": access}}
    assert call.kwargs["headers"]["If-Match"] == "1"


@pytest.mark.parametrize("remaining", [-1, 60])
def test_ensure_extends_preserving_url(link_clock, remaining):
    from datetime import datetime
    old = link_data(remaining=remaining)
    extended = link_data(remaining=604800)
    api, session = client(response(link_item(old)), response({}), response(link_item(extended, "2")))
    result = api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800,
                                   allow_company=True)
    assert result["action"] == "extended" and result["url"] == old["url"]
    call = session.request.call_args_list[2]
    fields = call.kwargs["json"]["shared_link"]
    assert list(fields) == ["unshared_at"]
    assert datetime.fromisoformat(fields["unshared_at"]).timestamp() == LINK_NOW + 604800
    assert session.request.call_count == 4


@pytest.mark.parametrize("extension", [response({}, 400), response({}, 409), response({}, 422), response({})])
def test_ensure_recreates_only_after_failed_or_insufficient_extension(link_clock, extension):
    old = link_data(remaining=60)
    new = link_data(url="https://app.box.com/s/new123")
    api, session = client(
        response(link_item(old)), extension, response(link_item(old, "2")),
        response({}), response(link_item(None, "3")), response({}), response(link_item(new, "4")),
    )
    result = api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800,
                                   allow_company=True)
    assert result["action"] == "recreated" and result["valid"] and result["url"] == new["url"]
    writes = [call for call in session.request.call_args_list if call.args[0] == "PUT"]
    assert len(writes) == 3
    assert writes[1].kwargs["json"] == {"shared_link": None}
    assert writes[1].kwargs["headers"]["If-Match"] == "2"
    assert writes[2].kwargs["json"] == {"shared_link": {"access": "company"}}
    assert writes[2].kwargs["headers"]["If-Match"] == "3"


@pytest.mark.parametrize("failure,code", [
    (requests.Timeout("upstream details"), "write_outcome_unknown"),
    (response({}, 503), "write_outcome_unknown"),
    *[(response({}, status), f"box_http_{status}") for status in (401, 403, 429, 412, 404)],
])
def test_extension_unknown_auth_or_concurrency_error_never_recreates(link_clock, failure, code):
    api, session = client(response(link_item(link_data(remaining=-1))), failure)
    with pytest.raises(BoxAPIError, match=code):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800,
                               allow_company=True)
    assert session.request.call_count == 3


@pytest.mark.parametrize("access", ["invited", "open"])
def test_ensure_access_mismatch_is_not_broadened(link_clock, access):
    api, session = client(response(link_item(link_data(access=access))))
    with pytest.raises(BoxAPIError, match="existing_shared_access_mismatch"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800,
                               allow_company=True)
    assert session.request.call_count == 2


def test_ensure_never_creates_open_link(link_clock):
    api, session = client(response(link_item(None)))
    with pytest.raises(BoxAPIError, match="shared_access_requires_separate_approval"):
        api.ensure_shared_link("file", "2", "open", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 2


def test_ensure_write_disabled_cannot_create_company_link(link_clock):
    api, session = client(response(link_item(None)), write=False)
    with pytest.raises(BoxAPIError, match="write_not_enabled"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 2


@pytest.mark.parametrize("stage", ["creation", "recreation"])
def test_policy_expiry_still_too_short_fails_without_retry(link_clock, stage):
    if stage == "creation":
        replies = [response(link_item(None)), response({}), response(link_item(link_data(remaining=60)))]
    else:
        replies = [response(link_item(link_data(remaining=-1))), response({}),
                   response(link_item(link_data(remaining=60), "2")), response({}),
                   response(link_item(None, "3")), response({}),
                   response(link_item(link_data(remaining=60), "4"))]
    api, session = client(*replies)
    with pytest.raises(BoxAPIError, match="shared_link_verification_failed"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == len(replies) + 1


def test_extension_does_not_remove_concurrently_changed_url(link_clock):
    api, session = client(response(link_item(link_data(remaining=-1))), response({}),
                          response(link_item(link_data(remaining=60, url="https://app.box.com/s/changed"))))
    with pytest.raises(BoxAPIError, match="shared_link_changed"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 4


def test_recreation_verifies_removal_before_creating(link_clock):
    old = link_data(remaining=-1)
    api, session = client(response(link_item(old)), response({}), response(link_item(old, "2")),
                          response({}), response(link_item(old, "3")))
    with pytest.raises(BoxAPIError, match="shared_link_removal_verification_failed"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 6


def test_link_writes_require_etag(link_clock):
    api, session = client(response(link_item(None, etag=None)))
    with pytest.raises(BoxAPIError, match="missing_shared_link_guard"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 2


def test_legacy_shared_link_still_returns_string(link_clock):
    api, session = client(response(link_item(link_data())))
    assert api.shared_link("file", "2", "company") == "https://app.box.com/s/link123"
    assert session.request.call_count == 2


def test_ensure_missing_metadata_does_not_assume_link_absent(link_clock):
    api, session = client(response({"etag": "1"}))
    with pytest.raises(BoxAPIError, match="shared_link_verification_failed"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_count == 2


@pytest.mark.parametrize("preserved", [True, False])
def test_recreation_preserves_and_verifies_permission_restrictions(link_clock, preserved):
    old = {**link_data(remaining=-1), "permissions": {"can_download": False, "can_edit": False}}
    new = {**link_data(url="https://app.box.com/s/new123"),
           "permissions": {"can_download": not preserved, "can_edit": False}}
    api, session = client(response(link_item(old)), response({}), response(link_item(old, "2")),
                          response({}), response(link_item(None, "3")), response({}), response(link_item(new)))
    if preserved:
        assert api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800,
                                      allow_company=True)["action"] == "recreated"
    else:
        with pytest.raises(BoxAPIError, match="shared_link_verification_failed"):
            api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=604800, allow_company=True)
    assert session.request.call_args_list[6].kwargs["json"] == {
        "shared_link": {"access": "company", "permissions": {"can_download": False, "can_edit": False}}}


def test_verify_http_failure_raises_without_write(link_clock):
    api, session = client(response({}, 403), write=False)
    with pytest.raises(BoxAPIError, match="box_http_403"):
        api.verify_shared_link("file", "2", "company", min_valid_for_seconds=604800)
    assert session.request.call_count == 2


@pytest.mark.parametrize("kind,access", [("web_link", "company"), ("file", "invalid")])
def test_link_options_rejected_before_request(kind, access):
    api, session = client()
    for method in (api.verify_shared_link, api.ensure_shared_link):
        with pytest.raises(BoxAPIError):
            method(kind, "2", access, min_valid_for_seconds=0)
    assert session.request.call_count == 1


def test_approval_must_be_boolean_before_request():
    api, session = client()
    with pytest.raises(BoxAPIError, match="invalid_allow_company"):
        api.ensure_shared_link("file", "2", "company", min_valid_for_seconds=0, allow_company="true")
    assert session.request.call_count == 1
