import ast
import base64
import hashlib
import json
import stat
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from megaton_lib import gmail_audit, gmail_client as api, gmail_draft as cli


def encoded(data):
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def part(mime, data, filename=""):
    return {"mimeType": mime, "filename": filename,
            "body": {"data": encoded(data), "size": len(data)}}


@pytest.fixture
def mailbox(monkeypatch, tmp_path):
    account = "reader@example.com"
    monkeypatch.setenv("GMAIL_DRAFT_EXPECTED_EMAIL", account)
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", str(tmp_path / "private" / "log"))
    monkeypatch.setenv("MEGATON_CALLER", "example")
    client = object.__new__(api.GmailClient)
    client._service = MagicMock()
    users = client._service.users.return_value
    users.getProfile.return_value.execute.return_value = {"emailAddress": account}
    monkeypatch.setattr(api, "GmailClient", lambda creds: client)
    monkeypatch.setattr(api, "load_draft_credentials_from_env", lambda **kwargs: None)
    headers = {"From": "author@example.com", "To": account, "Cc": "copy@example.com",
               "Subject": "Test", "Date": "Mon, 01 Jan 2024 00:00:00 +0000", "Message-ID": "<m@example.com>"}
    msg = {"id": "m1", "threadId": "t1", "labelIds": ["INBOX"], "snippet": "private-snippet",
           "internalDate": "1704067200000", "payload": {
               "headers": [{"name": k, "value": v} for k, v in headers.items()],
               "mimeType": "multipart/mixed",
               "parts": [{"mimeType": "multipart/alternative",
                          "parts": [part("text/plain", b"private-body"), part("text/html", b"<b>private-body</b>")]},
                         part("text/plain", b"private-file", "../report.txt"),
                         {"mimeType": "application/pdf", "filename": "report.pdf",
                          "body": {"attachmentId": "a1", "size": 4}}]}}
    messages = users.messages.return_value
    messages.get.return_value.execute.return_value = msg
    messages.attachments.return_value.get.return_value.execute.return_value = {"data": encoded(b"data")}
    threads = users.threads.return_value
    threads.get.return_value.execute.return_value = {"messages": [msg, dict(msg, id="m2")]}
    drafts = users.drafts.return_value
    drafts.get.return_value.execute.return_value = {"id": "d1", "message": dict(msg, labelIds=["DRAFT"])}
    for name, identifier in (("messages", "m1"), ("threads", "t1"), ("drafts", "d1")):
        getattr(users, name).return_value.list.return_value.execute.return_value = {
            name: [{"id": identifier}], "nextPageToken": "page-two"}
    return users, msg


@pytest.fixture
def run(mailbox, capsys):
    def invoke(*args, code=0):
        assert cli.main(list(map(str, args))) == code
        captured = capsys.readouterr()
        for marker in ("private-body", "private-file"):
            assert marker not in captured.out + captured.err
        return json.loads(captured.out), captured.err
    return invoke


@pytest.mark.parametrize("by", ["message", "thread"])
def test_search(run, mailbox, tmp_path, by):
    users, _ = mailbox
    args = ["search", "--query", "subject:test", "--by", by]
    result, _ = run(*args)
    row, = result["items"]
    assert "snippet" not in row and row["has_attachments"] and row["labels"] == ["INBOX"]
    assert "authuser" not in row["url"] and row["thread_url"].endswith("#all/t1")
    assert result["next_page_token"] == "page-two"
    resource = getattr(users, by + "s").return_value
    resource.list.assert_called_once_with(userId="me", q="subject:test", maxResults=20)
    result, _ = run(*args, "--snippet", "--url-authuser", "--max", 100, "--page-token", "page-two")
    row, = result["items"]
    assert row["snippet"] == "private-snippet" and "authuser=reader%40example.com" in row["url"]
    resource.list.assert_called_with(userId="me", q="subject:test", maxResults=100, pageToken="page-two")
    log = (tmp_path / "private/log").read_text()
    assert not any(secret in log for secret in ("private-", "page-two", encoded(b"private-body")))
    entry = json.loads(log.splitlines()[-1])
    assert entry["query"] == "subject:test" and entry["count"] == 1 and entry["items"][0]["subject"] == "Test"
    run(*args, "--max", 101, code=1)
    assert resource.list.call_count == 2


def test_message_and_body(run, tmp_path):
    out = tmp_path / "body"
    args = ["message", "--message-id", "m1"]
    result, _ = run(*args)
    assert result["has_body"] and result["body_length"] == 31
    assert result["rfc_message_id"] == "<m@example.com>" and result["cc"] == "copy@example.com"
    assert result["attachments"][1]["attachment_id"] == "a1" and "snippet" not in result
    assert not out.exists()
    run(*args, "--body-output", out, "--body-format", "html")
    run(*args, "--body-output", out, code=1)
    assert out.read_bytes() == b"<b>private-body</b>" and stat.S_IMODE(out.stat().st_mode) == 0o600


def test_thread(run, tmp_path):
    directory = tmp_path / "bodies"
    args = ["thread", "--thread-id", "t1"]
    result, _ = run(*args)
    assert [row["message_id"] for row in result["items"]] == ["m1", "m2"]
    assert not directory.exists()
    run(*args, "--body-output-dir", directory)
    run(*args, "--body-output-dir", directory, code=1)
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    assert len(list(directory.iterdir())) == 2
    for path in directory.iterdir():
        assert path.read_bytes() == b"private-body" and stat.S_IMODE(path.stat().st_mode) == 0o600


@pytest.mark.parametrize("flag,value,data", [("--attachment-id", "a1", b"data"),
                                             ("--filename", "../report.txt", b"private-file")])
def test_attachment(run, tmp_path, flag, value, data):
    out = tmp_path / "chosen"
    args = ["attachment", "--message-id", "m1", flag, value, "--output", out]
    result, _ = run(*args)
    assert result["size"] == len(data) and result["sha256"] == hashlib.sha256(data).hexdigest()
    assert out.read_bytes() == data and stat.S_IMODE(out.stat().st_mode) == 0o600
    run(*args, code=1)


def test_duplicate_filename(run, mailbox, tmp_path):
    _, msg = mailbox
    msg["payload"]["parts"].append(part("text/plain", b"private-file", "report.pdf"))
    result, _ = run("attachment", "--message-id", "m1", "--filename", "report.pdf",
                    "--output", tmp_path / "out", code=1)
    assert len(result["attachments"]) == 3 and not (tmp_path / "out").exists()


def test_drafts(run, mailbox):
    users, _ = mailbox
    result, _ = run("drafts", "--query", "subject:test", "--max", 5)
    row, = result["items"]
    assert row["draft_id"] == "d1" and row["message_id"] == "m1" and row["updated_at"]
    assert row["to"] == "reader@example.com" and row["message_url"].endswith("/m1")
    users.drafts.return_value.list.assert_called_once_with(userId="me", q="subject:test", maxResults=5)
    for granted in (api.SCOPES_DETECT, api.SCOPES_DRAFT):
        api._require_gmail_scopes(granted, api.SCOPES_DETECT, draft_read=True)


def test_scope_error(run, monkeypatch):
    def loader(scopes):
        api._require_gmail_scopes(api.SCOPES_DRAFT, scopes)
    monkeypatch.setattr(api, "load_draft_credentials_from_env", loader)
    result, _ = run("message", "--message-id", "m1", code=1)
    assert "gmail.readonly" in result["next_action"]


def test_audit(run, tmp_path):
    run("message", "--message-id", "m1")
    path = tmp_path / "private/log"
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    record = json.loads(path.read_text())
    assert record["hostname"] and datetime.fromisoformat(record["timestamp"]).tzinfo
    assert record["operation"] == "message" and record["account"] == "reader@example.com"
    assert record["caller"] == "example" and record["result"] == "ok" and not record["apply"]
    assert record["message_id"] == "m1" and record["thread_id"] == "t1" and record["exception"] is None
    assert "private-" not in path.read_text()


def test_unavailable_log(run, mailbox, tmp_path, monkeypatch):
    users, _ = mailbox
    body = tmp_path / "body"
    body.write_text("private-body")
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", str(body / "log"))
    _, warning = run("drafts")
    assert "Warning" in warning
    run("create", "--to", "other@example.com", "--subject", "Test", "--body-file", body, "--apply", code=1)
    users.drafts.return_value.create.assert_not_called()
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", "off")
    assert not run("drafts")[1]


def test_no_destructive_calls():
    for module in (api, cli, gmail_audit):
        tree = ast.parse(Path(module.__file__).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                assert node.func.attr not in {"send", "delete", "trash", "untrash", "batchDelete", "modify", "batchModify"}


def test_private_api_error(run, mailbox, tmp_path):
    users, _ = mailbox
    users.messages.return_value.get.return_value.execute.side_effect = ValueError("private-body")
    run("message", "--message-id", "m1", code=1)
    log = (tmp_path / "private/log").read_text()
    assert "private-body" not in log
    assert json.loads(log)["exception"] == "ValueError" and json.loads(log)["result"] == "error"


def test_concurrent_records(tmp_path):
    path = tmp_path / "private/log"
    def append(index):
        gmail_audit._append(path, {"index": index, "subject": "x" * 8192})

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(append, range(16)))
    assert sorted(json.loads(line)["index"] for line in path.read_text().splitlines()) == list(range(16))
