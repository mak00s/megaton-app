from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from datetime import datetime, timedelta, timezone
import json
import os
import socket
import stat
from threading import Barrier
import traceback
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from urllib3 import exceptions as transport

from megaton_lib import todoist_auth as auth, todoist_completion, todoist_oauth as oauth, todoist_tasks
from megaton_lib.audit_log import audit_path
from megaton_lib.todoist_client import (
    API_BASE, TodoistAuthError, TodoistClient, TodoistHTTPError, TodoistRefreshNotSent,
)
from test_todoist_guard import FakeAPI, WRITES, prepare


NOW = datetime(2030, 1, 1, tzinfo=timezone.utc)
SCOPE = "data:read_write"
PRIVATE = ("old-access", "old-refresh", "new-access", "new-refresh", "sample-secret", "sample-code")
REPLY = dict(access_token="new-access", refresh_token="new-refresh", token_type="Bearer",
             expires_in=3600, scope=SCOPE)


def clean(text):
    for value in PRIVATE:
        assert value not in text


def response(data, status=200):
    def decode():
        if isinstance(data, Exception):
            raise data
        return data
    return SimpleNamespace(status_code=status, json=decode)


class HTTP(AbstractContextManager):
    def __exit__(self, *args):
        pass

    def __init__(self):
        self.calls = []
        self.exchange = response(REPLY)
        self.user = response({"id": "owner", "token": "old-access"})
        self.gets = []
        self.before_exchange = None

    def request(self, method, url, **kwargs):
        assert kwargs["allow_redirects"] is False
        self.calls.append((method, url, kwargs))
        if url == oauth.TOKEN_URL:
            assert method == "POST" and "data" in kwargs and "json" not in kwargs
            if self.before_exchange:
                self.before_exchange()
            if isinstance(self.exchange, Exception):
                raise self.exchange
            return self.exchange
        if method == "GET" and url == API_BASE + "/user":
            return self.gets.pop(0) if self.gets else self.user
        if method == "GET" and url == API_BASE + "/tasks":
            return response({"results": []})
        if method == "POST" and url == API_BASE + "/tasks":
            return response({"error_code": 477}, 401)
        pytest.fail("Unexpected HTTP request")

    @property
    def methods(self):
        return [method for method, _, _ in self.calls]


@pytest.fixture(autouse=True)
def http(monkeypatch):
    fake = HTTP()
    monkeypatch.delenv("TODOIST_TOKEN", raising=False)
    monkeypatch.delenv("TODOIST_TOKEN_FILE", raising=False)
    monkeypatch.delenv("TODOIST_EXPECTED_USER_ID", raising=False)
    monkeypatch.setattr(requests, "Session", lambda: fake)
    monkeypatch.setattr(oauth, "_utcnow", lambda: NOW)
    return fake


def store(path, seconds=3600, **kwargs):
    record = dict(schema_version=oauth.VERSION, access_token="old-access", refresh_token="old-refresh",
                  expires_at=(NOW + timedelta(seconds=seconds)).isoformat(), client_id="example",
                  client_secret="sample-secret", scope=SCOPE)
    record.update(kwargs)
    path.write_text(json.dumps(record))
    path.chmod(0o600)
    return path


@pytest.fixture
def path(tmp_path):
    return store(tmp_path / "credentials.json")


def read(path):
    return json.loads(path.read_text())


def test_refresh_before_expiry(path, http):
    now = NOW
    client = TodoistClient.from_token_file(path, timeout=7, clock=lambda: now)
    assert client.account() == {"id": "owner"}
    assert http.methods == ["GET"]
    now += timedelta(minutes=55)

    def check_marker():
        assert read(path)["refresh_started_at"] == now.isoformat()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600

    http.before_exchange = check_marker
    client.account()
    assert http.methods == ["GET", "POST", "GET"]
    assert http.calls[1][2] == dict(timeout=7, allow_redirects=False, data={
        "grant_type": "refresh_token", "client_id": "example", "client_secret": "sample-secret",
        "refresh_token": "old-refresh"})
    assert http.calls[2][2]["headers"]["Authorization"] == "Bearer new-access"
    saved = read(path)
    assert saved["access_token"] == "new-access" and saved["refresh_token"] == "new-refresh"
    assert saved["expires_at"] == (now + timedelta(hours=1)).isoformat()
    assert "refresh_started_at" not in saved and stat.S_IMODE(path.stat().st_mode) == 0o600
    clean(repr(client) + repr(client._token_file))


@pytest.mark.parametrize("repeat", [False, True])
def test_expired_get_only_retries_once(path, http, repeat):
    http.gets = [response({"error_code": 477}, 401)] * (2 if repeat else 1)
    client = TodoistClient.from_token_file(path)
    if repeat:
        with pytest.raises(TodoistHTTPError):
            client.account()
    else:
        assert client.account() == {"id": "owner"}
    assert http.methods == ["GET", "POST", "GET"]
    assert http.calls[0][1] == http.calls[2][1]
    assert http.calls[2][2]["headers"]["Authorization"] == "Bearer new-access"


def test_other_401_and_legacy_never_refresh(path, http):
    http.user = response({"error_code": 123}, 401)
    with pytest.raises(TodoistHTTPError):
        TodoistClient.from_token_file(path).account()
    legacy = read(path)
    del legacy["refresh_token"]
    legacy["expires_at"] = NOW.isoformat()
    path.write_text(json.dumps(legacy))
    http.user = response({"error_code": 477}, 401)
    with pytest.raises(TodoistHTTPError):
        TodoistClient.from_token_file(path).account()
    assert http.methods == ["GET", "GET"]


def test_post_401_not_retried_and_logs_private(path, http, tmp_path):
    receipt = tmp_path / "attempt.json"
    result = TodoistClient.from_token_file(path).create_task(
        content="Example", apply=True, receipt_path=receipt)
    assert http.methods == ["GET", "POST"] and http.calls[-1][1] == API_BASE + "/tasks"
    assert result["write_status"] == "rejected" and result["rejection_http_status"] == 401
    clean(repr(result) + receipt.read_text() + audit_path("todoist").read_text())


def test_concurrent_refresh(path, http):
    store(path, seconds=5)
    clients = [TodoistClient.from_token_file(path) for _ in range(2)]
    start = Barrier(2)

    def account(client):
        start.wait(timeout=5)
        return client.account()

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(account, clients)) == [{"id": "owner"}] * 2
    assert http.methods == ["POST", "GET", "GET"]
    assert all(call[2]["headers"]["Authorization"] == "Bearer new-access" for call in http.calls[1:])


def test_stale_get_uses_already_rotated_token(path, http):
    client = TodoistClient.from_token_file(path)

    def rejected():
        store(path, access_token="new-access", refresh_token="new-refresh")
        return {"error_code": 477}

    http.gets = [SimpleNamespace(status_code=401, json=rejected)]
    client.account()
    assert http.methods == ["GET", "GET"]
    assert http.calls[-1][2]["headers"]["Authorization"] == "Bearer new-access"


def test_interrupted_refresh(path, http):
    store(path, seconds=10, refresh_started_at=NOW.isoformat())
    TodoistClient.from_token_file(path).account()
    with pytest.raises(TodoistAuthError, match="Reauthorization"):
        TodoistClient.from_token_file(path, clock=lambda: NOW + timedelta(minutes=1)).account()
    http.user = response({"error_code": 477}, 401)
    with pytest.raises(TodoistAuthError):
        TodoistClient.from_token_file(path).account()
    assert http.methods == ["GET", "GET"]


def test_grace_response_consumes_refresh(path, http):
    store(path, seconds=2)
    http.exchange = response({k: v for k, v in REPLY.items() if k != "refresh_token"})
    TodoistClient.from_token_file(path).account()
    saved = read(path)
    assert "refresh_token" not in saved and "refresh_started_at" in saved
    assert saved["access_token"] == "new-access"
    assert saved["expires_at"] == (NOW + timedelta(hours=1)).isoformat()
    TodoistClient.from_token_file(path).account()
    with pytest.raises(TodoistAuthError):
        TodoistClient.from_token_file(path, clock=lambda: NOW + timedelta(hours=2)).account()
    assert http.methods == ["POST", "GET", "GET"]


@pytest.mark.parametrize("failure_at", [1, 2])
def test_replace_failure_never_reuses_grant(path, http, monkeypatch, failure_at):
    store(path, seconds=-1)
    replace = os.replace
    writes = 0

    def fail_once(src, dst):
        nonlocal writes
        writes += 1
        if writes == failure_at:
            raise OSError("sample-secret")
        return replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", fail_once)
        with pytest.raises(TodoistAuthError) as exc:
            TodoistClient.from_token_file(path).account()
        clean("".join(traceback.format_exception(exc.value)))
    if failure_at == 1:
        assert not http.calls and "refresh_started_at" not in read(path)
    else:
        assert "refresh_started_at" in read(path)
        with pytest.raises(TodoistAuthError):
            TodoistClient.from_token_file(path).account()
        assert http.methods == ["POST"]


def test_expiry_between_preflight_and_write(path, http, tmp_path):
    times = iter([NOW, NOW + timedelta(minutes=59)])
    client = TodoistClient.from_token_file(path, clock=lambda: next(times))
    receipt = tmp_path / "attempt.json"

    def before_exchange():
        assert not receipt.exists() and not audit_path("todoist").exists()

    http.before_exchange = before_exchange
    result = client.create_task(content="Example", apply=True, receipt_path=receipt)
    assert result["write_status"] == "rejected"
    assert [url for _, url, _ in http.calls] == [API_BASE + "/user", oauth.TOKEN_URL, API_BASE + "/tasks"]
    assert http.calls[-1][2]["headers"]["Authorization"] == "Bearer new-access"


@pytest.mark.parametrize("failure", ["connect_timeout", "refused", "dns", "explicit_cause"])
def test_refresh_not_sent_preserves_grant_for_next_run(path, http, failure):
    store(path, seconds=-1)
    original = read(path)
    reason = transport.NewConnectionError(None, "sample-secret")
    if failure == "connect_timeout":
        http.exchange = requests.exceptions.ConnectTimeout("old-refresh")
    elif failure == "explicit_cause":
        http.exchange = requests.ConnectionError("sample-secret")
        http.exchange.__cause__ = reason
    else:
        if failure == "dns":
            reason = transport.NameResolutionError("example.com", None, socket.gaierror("old-refresh"))
        http.exchange = requests.ConnectionError(transport.MaxRetryError(None, "/oauth", reason))

    with pytest.raises(TodoistRefreshNotSent, match="No reauthorization required") as exc:
        TodoistClient.from_token_file(path).account()
    clean("".join(traceback.format_exception(exc.value)))
    assert http.methods == ["POST"]
    assert read(path) == original and stat.S_IMODE(path.stat().st_mode) == 0o600

    http.exchange = response(REPLY)
    assert TodoistClient.from_token_file(path).account() == {"id": "owner"}
    assert http.methods == ["POST", "POST", "GET"]
    assert http.calls[1][2]["data"]["refresh_token"] == original["refresh_token"]
    assert read(path)["refresh_token"] == "new-refresh"


def test_unrelated_connection_error_context_keeps_marker(path, http):
    store(path, seconds=-1)

    def unrelated_failure():
        try:
            raise transport.NewConnectionError(None, "old-refresh")
        except transport.NewConnectionError:
            raise requests.ConnectionError("sample-secret")

    http.before_exchange = unrelated_failure
    with pytest.raises(TodoistAuthError, match="Reauthorization may be required") as exc:
        TodoistClient.from_token_file(path).account()
    assert not isinstance(exc.value, TodoistRefreshNotSent)
    assert "refresh_started_at" in read(path) and http.methods == ["POST"]
    clean("".join(traceback.format_exception(exc.value)))


def test_unavailable_transport_type_keeps_marker(path, http, monkeypatch):
    store(path, seconds=-1)
    http.exchange = requests.ConnectionError(transport.NewConnectionError(None, "sample-secret"))
    monkeypatch.delattr(transport, "NewConnectionError")
    with pytest.raises(TodoistAuthError, match="Reauthorization may be required"):
        TodoistClient.from_token_file(path).account()
    assert "refresh_started_at" in read(path) and http.methods == ["POST"]


@pytest.mark.parametrize("stage", ["replace", "directory_fsync"])
def test_failed_marker_cleanup_blocks_refresh(path, http, monkeypatch, stage):
    store(path, seconds=-1)
    http.exchange = requests.exceptions.ConnectTimeout("sample-secret")
    fsync = os.fsync

    def fail_directory(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("sample-secret")
        fsync(fd)

    def fail_replace(*args):
        raise OSError("sample-secret")

    def after_marking():
        assert "refresh_started_at" in read(path)
        if stage == "replace":
            monkeypatch.setattr(os, "replace", fail_replace)
        else:
            monkeypatch.setattr(os, "fsync", fail_directory)

    http.before_exchange = after_marking
    with pytest.raises(TodoistAuthError, match="Reauthorization may be required") as exc:
        TodoistClient.from_token_file(path).account()
    assert not isinstance(exc.value, TodoistRefreshNotSent)
    clean("".join(traceback.format_exception(exc.value)))
    assert "refresh_started_at" in read(path)
    with pytest.raises(TodoistAuthError, match="Unresolved"):
        TodoistClient.from_token_file(path).account()
    assert http.methods == ["POST"]


@pytest.mark.parametrize("stage", ["expired_get", "before_write"])
def test_not_sent_leaves_task_unclaimed(path, http, tmp_path, stage):
    if stage == "expired_get":
        http.gets = [response({"error_code": 477}, 401)]
    times = iter([NOW, NOW + timedelta(minutes=59)])
    client = TodoistClient.from_token_file(path, clock=lambda: next(times))
    http.exchange = requests.exceptions.ConnectTimeout("old-refresh")
    receipt = tmp_path / "attempt.json"
    with pytest.raises(TodoistRefreshNotSent, match="No reauthorization required"):
        client.create_task(content="Example", apply=True, receipt_path=receipt)
    assert [(m, url) for m, url, _ in http.calls] == [("GET", API_BASE + "/user"), ("POST", oauth.TOKEN_URL)]
    assert "refresh_started_at" not in read(path)
    assert not receipt.exists() and not audit_path("todoist").exists()


@pytest.mark.parametrize("operation", WRITES)
def test_failed_pre_write_refresh_leaves_attempt_available(operation, path, http, tmp_path):
    api = FakeAPI()
    preview, args = prepare(api, operation)
    assert preview(**args)["ok"]
    # Advance time just after the last preflight GET for this operation.
    preflight_calls = len(api.calls)
    api.calls.clear()
    receipt = tmp_path / "attempt.json"
    audit = audit_path("todoist")

    def clock():
        return NOW if len(api.calls) < preflight_calls else NOW + timedelta(minutes=59)

    client = TodoistClient.from_token_file(path, session=api, expected_user_id="owner", clock=clock)
    write = getattr(client, preview.__name__)
    http.exchange = requests.Timeout("sample-secret")
    with pytest.raises(TodoistAuthError, match="No task POST.*Reauthorization"):
        write(**args, receipt_path=receipt, apply=True)
    assert len(api.calls) == preflight_calls and not api.posts
    assert http.methods == ["POST"] and "refresh_started_at" in read(path)
    assert not receipt.exists() and not audit.exists()

    # Simulate fresh credentials after reauthorization, keeping the original Receipt path.
    store(path, seconds=7200, access_token="new-access", refresh_token="new-refresh")
    assert write(**args, receipt_path=receipt, apply=True)["verified"]
    assert len(api.posts) == 1 and http.methods == ["POST"]
    assert api.posts[0][2]["headers"]["Authorization"] == "Bearer new-access"
    clean(receipt.read_text() + audit.read_text())


def test_refresh_not_sent_after_write_directs_to_verify(path, http, tmp_path):
    api = FakeAPI()
    receipt = tmp_path / "attempt.json"
    http.exchange = requests.exceptions.ConnectTimeout("sample-secret")
    client = TodoistClient.from_token_file(
        path, session=api, clock=lambda: NOW + timedelta(minutes=59) if api.posts else NOW)
    with pytest.raises(TodoistRefreshNotSent) as exc:
        client.create_task(content="Example", apply=True, receipt_path=receipt)
    message = str(exc.value)
    assert "acknowledged the task write" in message and "Do not repeat the write" in message
    assert "verify later with the existing Receipt" in message and "No task POST" not in message
    clean(message)
    assert read(receipt)["write_status"] == "acknowledged"
    result = json.loads(audit_path("todoist").read_text().splitlines()[-1])
    assert result["write_status"] == "acknowledged" and not result["verified"]
    assert len(api.posts) == 1 and http.methods == ["POST"]
    http.exchange = response(REPLY)
    assert client.verify_receipt(receipt)["verified"]
    assert len(api.posts) == 1


def test_task_timeout_after_refresh_preserves_unknown_receipt(path, http, tmp_path):
    receipt = tmp_path / "attempt.json"
    api = FakeAPI()
    api.post_error = requests.Timeout("new-access")
    client = TodoistClient.from_token_file(store(path, seconds=30), session=api)
    for _ in range(2):
        result = client.create_task(content="Example", apply=True, receipt_path=receipt)
        assert result["write_status"] == "unknown"
    assert read(receipt)["write_status"] == "unknown"
    assert len(api.posts) == 1 and http.methods == ["POST"]
    assert json.loads(audit_path("todoist").read_text().splitlines()[-1])["write_status"] == "unknown"


@pytest.mark.parametrize("failure", [
    response({"error": "invalid_grant", "detail": "sample-secret"}),
    response({"error": "invalid_client"}, 400),
    response({"error": "old-refresh"}, 500),
    response(REPLY, 302),
    response(ValueError("new-access")),
    response(dict(REPLY, refresh_token="old-refresh")),
    requests.Timeout("old-refresh"), requests.ConnectionError("sample-secret"),
    requests.exceptions.ReadTimeout("old-refresh"),
    requests.ConnectionError(transport.ProtocolError("sample-secret")),
    requests.exceptions.SSLError(transport.NewConnectionError(None, "sample-secret")),
    requests.exceptions.ProxyError(transport.NewConnectionError(None, "sample-secret")),
    response(requests.exceptions.ConnectTimeout("sample-secret")),
])
def test_failed_rotation_stops_and_redacts(path, http, failure):
    store(path, seconds=-1)
    http.exchange = failure
    for _ in range(2):
        with pytest.raises(TodoistAuthError, match="Reauthorization") as exc:
            TodoistClient.from_token_file(path).account()
        clean(repr(exc.value) + "".join(traceback.format_exception(exc.value)))
    assert "refresh_started_at" in read(path)
    assert http.methods == ["POST"]


@pytest.mark.parametrize("case", ["symlink", "hardlink", "permissions", "parent", "owner", "lock", "fifo"])
def test_unsafe_file_refused(path, http, case, monkeypatch):
    if case == "symlink":
        link = path.with_name("link")
        link.symlink_to(path)
        path = link
    elif case == "hardlink":
        os.link(path, path.with_name("link"))
    elif case == "permissions":
        path.chmod(0o640)
    elif case == "parent":
        path.parent.chmod(0o777)
    elif case == "owner":
        fake_os = SimpleNamespace(**vars(os))
        real_fstat = os.fstat

        def other_owner(fd):
            info = real_fstat(fd)
            if info.st_ino == path.stat().st_ino:
                return SimpleNamespace(st_mode=info.st_mode, st_uid=info.st_uid + 1, st_nlink=1)
            return info

        fake_os.fstat = other_owner
        monkeypatch.setattr(oauth, "os", fake_os)
    elif case == "lock":
        path.with_name(path.name + ".lock").symlink_to(path)
    else:
        path = path.with_name("pipe")
        os.mkfifo(path)
    with pytest.raises(TodoistAuthError):
        TodoistClient.from_token_file(path)
    assert not http.calls


def test_env_and_completion(path, http, monkeypatch, capsys):
    monkeypatch.setenv("TODOIST_TOKEN_FILE", str(path))
    assert todoist_tasks.main(["list"]) == 0
    clean(capsys.readouterr().out)
    assert todoist_completion.list_active_tasks() == []
    with pytest.raises(TodoistAuthError):
        todoist_completion.list_active_tasks(token="old-access")
    monkeypatch.setenv("TODOIST_TOKEN", "old-access")
    with pytest.raises(TodoistAuthError):
        TodoistClient.from_env()
    assert todoist_tasks.main(["list"]) == 1
    clean(capsys.readouterr().out)


def test_string_token_unchanged(http, monkeypatch):
    monkeypatch.setenv("TODOIST_TOKEN", "old-access")
    for client in (TodoistClient("old-access"), TodoistClient.from_env()):
        assert client.account() == {"id": "owner"}
        http.user = response({"error_code": 477}, 401)
        with pytest.raises(TodoistHTTPError):
            client.account()
        http.user = response({"id": "owner"})
    assert http.methods == ["GET"] * 4


@pytest.fixture
def init(tmp_path, monkeypatch):
    target = tmp_path / "new.json"
    monkeypatch.setattr(auth.secrets, "token_urlsafe", lambda n: "random-state")

    def invoke(*, state="random-state", replace=False, bare=False):
        answers = iter(["sample-code", state, "sample-secret"] if bare else [
            f"https://example.com/callback?code=sample-code&state={state}", "sample-secret"])
        monkeypatch.setattr(auth.getpass, "getpass", lambda prompt: next(answers))
        args = ["init", "--token-file", str(target), "--client-id", "example", "--scope", SCOPE,
                "--expected-user-id", "owner", "--redirect-uri", "https://example.com/callback"]
        return auth.main(args + (["--replace"] if replace else []))
    return target, invoke


def test_parent_must_be_private(init, http, capsys, monkeypatch):
    target, invoke = init
    store(target)
    target.parent.chmod(0o755)
    monkeypatch.setattr(oauth, "_private_fd", lambda *args: pytest.fail("opened a file"))
    with pytest.raises(TodoistAuthError, match="0700"):
        TodoistClient.from_token_file(target)
    assert auth.main(["status", "--token-file", str(target)]) == 1
    assert invoke(replace=True) == 1
    out, err = capsys.readouterr()
    clean(out + err)
    assert not out and err.count("0700") == 2 and not http.calls


def test_init_uses_dedicated_exchange_session(tmp_path, http):
    account_session = HTTP()
    target = tmp_path / "private" / "new.json"
    oauth.TokenFile(target).initialize(client_id="example", client_secret="sample-secret",
                                       code="sample-code", scope=SCOPE, expected_user_id="owner",
                                       session=account_session, timeout=9)
    assert http.methods == ["POST"] and http.calls[0][2]["timeout"] == 9
    assert account_session.methods == ["GET"]
    assert stat.S_IMODE(target.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(target.stat().st_mode) == 0o600


@pytest.mark.parametrize("failure", ["user", "mismatch", "save", "directory_fsync"])
def test_init_after_issuance_failure(init, http, capsys, monkeypatch, failure):
    target, invoke = init
    if failure == "user":
        http.user = response({"detail": "old-access"}, 500)
    elif failure == "mismatch":
        http.user = response({"id": "other"})
    elif failure == "save":
        def fail_save(*args, **kwargs):
            raise OSError("sample-secret")
        monkeypatch.setattr(oauth, "_save", fail_save)
    else:
        fsync = os.fsync

        def fail_directory(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError("new-access")
            fsync(fd)
        monkeypatch.setattr(os, "fsync", fail_directory)
    assert invoke() == 1
    out, err = capsys.readouterr()
    clean(out + err)
    assert not out and http.methods == ["POST", "GET"]
    assert "Credentials issued" in err and "Do not reuse" in err
    assert "todoist_auth status" in err and "todoist_auth init" in err
    if failure in ("user", "mismatch"):
        assert "not saved" in err
    else:
        assert "Save outcome uncertain" in err
    if failure == "mismatch":
        assert "disconnect the app in Todoist settings" in err
    assert target.exists() == (failure == "directory_fsync")


@pytest.mark.parametrize("bare", [True, False])
def test_init_and_offline_status(init, http, capsys, bare):
    target, invoke = init
    assert invoke(bare=bare) == 0
    out, err = capsys.readouterr()
    clean(out + err)
    assert parse_qs(urlsplit(err.strip()).query)["state"] == ["random-state"]
    assert set(json.loads(out)) == {"token_file", "expires_at", "scope", "has_refresh_token", "account_id"}
    assert http.methods == ["POST", "GET"]
    assert http.calls[0][2]["data"] == dict(client_id="example", client_secret="sample-secret",
                                          code="sample-code", redirect_uri="https://example.com/callback")
    assert http.calls[1][1] == API_BASE + "/user"
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert auth.main(["status", "--token-file", str(target)]) == 0
    out, err = capsys.readouterr()
    clean(out + err)
    assert json.loads(out)["refresh_started"] is False
    assert http.methods == ["POST", "GET"]


def test_init_stops_before_save(init, http, capsys):
    target, invoke = init
    assert invoke(state="mismatch") == 1
    assert not target.exists() and not http.calls
    http.user = response({"id": "other"})
    assert invoke() == 1
    assert not target.exists()
    store(target)
    original = target.read_bytes()
    assert invoke() == 1
    assert http.methods == ["POST", "GET"]
    assert invoke(replace=True) == 1
    assert target.read_bytes() == original
    http.user = response({"id": "owner"})
    assert invoke(replace=True) == 0
    assert read(target)["access_token"] == "new-access"
    out, err = capsys.readouterr()
    clean(out + err)


def test_exchange_error_redacted(init, http, capsys):
    target, invoke = init
    http.exchange = requests.Timeout("sample-code sample-secret")
    assert invoke() == 1 and not target.exists()
    out, err = capsys.readouterr()
    clean(out + err)
    assert http.methods == ["POST"]


def test_init_connect_timeout_does_not_offer_refresh_recovery(init, http, capsys):
    target, invoke = init
    http.exchange = requests.exceptions.ConnectTimeout("sample-secret")
    assert invoke() == 1 and not target.exists()
    out, err = capsys.readouterr()
    clean(out + err)
    assert "Reauthorization may be required" in err
    assert http.methods == ["POST"]


def test_auth_parser_does_not_echo_unexpected_secret(path, capsys, http):
    with pytest.raises(SystemExit):
        auth.main(["status", "--token-file", str(path), "--client-secret", "sample-secret"])
    out, err = capsys.readouterr()
    clean(out + err)
    assert not http.calls


def test_legacy_init(init, http, capsys):
    target, invoke = init
    http.exchange = response(dict(access_token="new-access", token_type="Bearer",
                                  expires_in=315360000, scope=SCOPE))
    assert invoke() == 0
    out, err = capsys.readouterr()
    clean(out + err)
    assert not json.loads(out)["has_refresh_token"]
    assert "refresh_token" not in read(target)
    assert TodoistClient.from_token_file(target).account() == {"id": "owner"}
    assert http.methods == ["POST", "GET", "GET"]
