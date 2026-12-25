import ast
import base64
import hashlib
import json
import stat
import subprocess
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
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
    monkeypatch.setenv("MEGATON_MACHINE", "example")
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
                         dict(part("text/plain", b"private-file", "../report.txt"), partId="0.1"),
                         {"partId": "1", "mimeType": "application/pdf", "filename": "report.pdf",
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
    for row in result["items"]:
        assert [(a["part_id"], a["index"]) for a in row["attachments"]] == [("0.1", 0), ("1", 1)]
    assert not directory.exists()
    run(*args, "--body-output-dir", directory)
    run(*args, "--body-output-dir", directory, code=1)
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    assert len(list(directory.iterdir())) == 2
    for path in directory.iterdir():
        assert path.read_bytes() == b"private-body" and stat.S_IMODE(path.stat().st_mode) == 0o600


@pytest.mark.parametrize("flag,value,data", [("--attachment-id", "a1", b"data"),
                                             ("--part-id", "0.1", b"private-file"),
                                             ("--index", "0", b"private-file"),
                                             ("--filename", "../report.txt", b"private-file")])
def test_attachment(run, tmp_path, flag, value, data):
    out = tmp_path / "chosen"
    args = ["attachment", "--message-id", "m1", flag, value, "--output", out]
    result, _ = run(*args)
    assert result["size"] == len(data) and result["sha256"] == hashlib.sha256(data).hexdigest()
    assert out.read_bytes() == data and stat.S_IMODE(out.stat().st_mode) == 0o600
    run(*args, code=1)


@pytest.mark.parametrize("key", ["part_id", "index", "filename", "attachment_id"])
def test_attachment_id_changes_between_calls(run, mailbox, tmp_path, key):
    users, first = mailbox
    second = deepcopy(first)
    second["payload"]["parts"][2]["body"]["attachmentId"] = "a2"
    messages = users.messages.return_value
    messages.get.return_value.execute.side_effect = [first, second]
    result, _ = run("message", "--message-id", "m1")
    item = result["attachments"][1]
    assert item["part_id"] == "1" and item["index"] == 1 and item["attachment_id"] == "a1"
    output = tmp_path / "chosen"
    stale = key == "attachment_id"
    result, _ = run("attachment", "--message-id", "m1", "--" + key.replace("_", "-"), item[key],
                    "--output", output, code=1 if stale else 0)
    download = messages.attachments.return_value.get
    if stale:
        assert result["errors"] == ["AttachmentSelectionError"]
        assert all(s in result["next_action"] for s in ("attachment_id", "--part-id", "--filename"))
        download.assert_not_called()
        assert not output.exists()
    else:
        download.assert_called_once_with(userId="me", messageId="m1", id="a2")
        assert output.read_bytes() == b"data"


def test_attachment_selector_validation(run, mailbox, tmp_path):
    args = ["attachment", "--message-id", "m1", "--output", tmp_path / "chosen"]
    for selectors in ([], ["--part-id", "1", "--index", "1"]):
        with pytest.raises(SystemExit):
            cli.create_parser().parse_args([*map(str, args), *selectors])
    for index in (-1, 2):
        run(*args, "--index", index, code=1)
    assert not (tmp_path / "chosen").exists()


@pytest.mark.parametrize("selector", ["--part-id", "--attachment-id", "--index", "--filename"])
def test_attachment_with_empty_part_id_uses_index_or_filename(run, mailbox, tmp_path, selector):
    users, message = mailbox
    attachment = message["payload"]["parts"][2]
    attachment["partId"] = ""
    value = {"--part-id": "", "--attachment-id": "stale", "--index": "1",
             "--filename": attachment["filename"]}[selector]
    invalid = selector in {"--part-id", "--attachment-id"}
    output = tmp_path / "chosen"
    result, _ = run("attachment", "--message-id", "m1", selector, value, "--output", output,
                    code=1 if invalid else 0)
    download = users.messages.return_value.attachments.return_value.get
    if invalid:
        assert "--index" in result["next_action"] and "--filename" in result["next_action"]
        assert "--part-id" not in result["next_action"]
        download.assert_not_called()
        assert not output.exists()
    else:
        download.assert_called_once()
        assert output.read_bytes() == b"data"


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
    assert row["draft_url_unverified"] == "https://mail.google.com/mail/u/0/#drafts?compose=m1"
    assert row["url"] == row["thread_url"] == "https://mail.google.com/mail/#all/t1"
    users.drafts.return_value.list.assert_called_once_with(userId="me", q="subject:test", maxResults=5)
    for granted in (api.SCOPES_DETECT, api.SCOPES_DRAFT):
        api._require_gmail_scopes(granted, api.SCOPES_DETECT, draft_read=True)


def test_draft_url_authuser(run):
    result, _ = run("drafts", "--url-authuser")
    row, = result["items"]
    assert row["draft_url_unverified"] == "https://mail.google.com/mail/u/0/?authuser=reader%40example.com#drafts?compose=m1"
    assert row["thread_url"] == "https://mail.google.com/mail/?authuser=reader%40example.com#all/t1"
    message, _ = run("message", "--message-id", "m1")
    assert "draft_url_unverified" not in message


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
    assert record["hostname"] == "example" and datetime.fromisoformat(record["timestamp"]).tzinfo
    assert record["operation"] == "message" and record["account"] == "reader@example.com"
    assert record["caller"] == "example" and record["result"] == "ok" and not record["apply"]
    assert record["message_id"] == "m1" and record["thread_id"] == "t1" and record["exception"] is None
    assert "private-" not in path.read_text()


@pytest.mark.parametrize("platform,override,answers,expected", [
    ("darwin", "override", [], "override"),
    ("darwin", None, ["local-example\n"], "local-example"),
    ("darwin", None, [subprocess.CalledProcessError(1, "scutil"), "Example Name\n"], "Example Name"),
    ("darwin", None, [subprocess.TimeoutExpired("scutil", 1), ""], "fallback"),
    ("linux", None, [], "fallback"),
])
def test_audit_machine_name(run, tmp_path, monkeypatch, platform, override, answers, expected):
    monkeypatch.setattr(gmail_audit.sys, "platform", platform)
    monkeypatch.setattr(gmail_audit.socket, "gethostname", lambda: "fallback")
    if override:
        monkeypatch.setenv("MEGATON_MACHINE", override)
    else:
        monkeypatch.delenv("MEGATON_MACHINE")
    scutil = MagicMock(side_effect=[a if isinstance(a, Exception) else MagicMock(stdout=a) for a in answers])
    monkeypatch.setattr(gmail_audit.subprocess, "run", scutil)
    gmail_audit._system_hostname.cache_clear()
    try:
        for _ in range(2):
            run("message", "--message-id", "m1")
        log = (tmp_path / "private/log").read_text().splitlines()
        assert [json.loads(line)["hostname"] for line in log] == [expected, expected]
        assert scutil.call_count == len(answers)
        for call, key in zip(scutil.call_args_list, ("LocalHostName", "ComputerName")):
            assert call.args == (["/usr/sbin/scutil", "--get", key],)
            assert call.kwargs["check"] and 0 < call.kwargs["timeout"] <= 2
    finally:
        gmail_audit._system_hostname.cache_clear()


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
                assert node.func.attr not in {"send", "delete", "trash", "untrash", "batchDelete", "batchModify"}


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


@pytest.fixture
def label_users(mailbox):
    users, _ = mailbox
    users.labels.return_value.list.return_value.execute.return_value = {"labels": [
        {"id": "Label_1", "name": "Review", "type": "user"},
        {"id": "INBOX", "name": "Inbox", "type": "system"},
        {"id": "TRASH", "name": "Bin", "type": "system"},
        {"id": "CATEGORY_SOCIAL", "name": "Social", "type": "system"},
    ]}
    return users


def test_labels_and_preview(run, label_users):
    labels, _ = run("labels")
    assert labels["items"][0]["name"] == "Review" and labels["items"][0]["id"] == "Label_1"
    result, _ = run("label", "--message-id", "m1", "--add", "Review", "--star", "--read", "--archive")
    assert result["before"] == {"m1": ["INBOX"]} and not result["applied"]
    assert result["add"] == ["Label_1", "STARRED"] and result["remove"] == ["INBOX", "UNREAD"]
    command, = result["undo_commands"]
    assert "--unarchive" in command and "--remove Label_1" in command and "UNREAD" not in command
    label_users.messages.return_value.modify.assert_not_called()


@pytest.mark.parametrize("name", ["SPAM", "TRASH", "Bin", "INBOX", "Inbox", "DRAFT", "SENT",
                                  "Social", "CATEGORY_SOCIAL", "missing"])
@pytest.mark.parametrize("flag", ["--add", "--remove"])
def test_label_restrictions(run, label_users, name, flag):
    run("label", "--message-id", "m1", flag, name, "--apply", code=1)
    label_users.messages.return_value.modify.assert_not_called()
    label_users.labels.return_value.create.assert_not_called()


def test_label_readback_and_log(run, label_users, tmp_path):
    messages = label_users.messages.return_value
    messages.get.return_value.execute.side_effect = [
        {"id": "m1", "labelIds": ["UNREAD"]}, {"id": "m1", "labelIds": ["Label_1", "INBOX"]}]
    result, _ = run("label", "--message-id", "m1", "--add", "Label_1", "--unarchive", "--read", "--apply")
    assert result["applied"] and result["verified"]
    assert result["after"] == {"m1": ["INBOX", "Label_1"]} and result["message_url"]
    messages.modify.assert_called_once_with(userId="me", id="m1",
                                           body={"addLabelIds": ["INBOX", "Label_1"], "removeLabelIds": ["UNREAD"]})
    assert messages.get.call_count == 2
    records = [json.loads(line) for line in (tmp_path / "private/log").read_text().splitlines()]
    assert [r["phase"] for r in records] == ["before_write", "result"]
    assert records[-1]["add"] == result["add"] and records[-1]["remove"] == ["UNREAD"]


def test_thread_labels_undo_only_changed_messages(run, label_users):
    threads = label_users.threads.return_value
    threads.get.return_value.execute.side_effect = [
        {"id": "t1", "messages": [{"id": "m1", "labelIds": ["STARRED"]}, {"id": "m2", "labelIds": ["UNREAD"]}]},
        {"id": "t1", "messages": [{"id": "m1", "labelIds": ["UNREAD"]}, {"id": "m2", "labelIds": ["UNREAD"]}]}]
    result, _ = run("label", "--thread-id", "t1", "--unstar", "--unread", "--apply")
    assert result["verified"] and result["url"].endswith("/t1")
    command, = result["undo_commands"]
    assert "--message-id m1" in command and "--add STARRED" in command and "--remove UNREAD" in command
    threads.modify.assert_called_once()
    assert threads.get.call_count == 2
    label_users.messages.return_value.modify.assert_not_called()


@pytest.mark.parametrize("failure", ["write", "read", "mismatch"])
def test_label_unknown_or_unverified(run, label_users, failure):
    resource = label_users.messages.return_value
    if failure == "write":
        resource.modify.return_value.execute.side_effect = TimeoutError("private-body")
    if failure == "read":
        resource.get.return_value.execute.side_effect = [{"id": "m1"}, TimeoutError("private-body")]
    result, _ = run("label", "--message-id", "m1", "--star", "--apply", code=1)
    resource.modify.assert_called_once()
    assert not result["verified"] and result["applied"] is (None if failure == "write" else True)


@pytest.mark.parametrize("grant", ["readonly", "labels", "compose"])
def test_label_needs_modify(run, label_users, monkeypatch, grant):
    def loader(scopes):
        api._require_gmail_scopes(["https://www.googleapis.com/auth/gmail." + grant], scopes)
    monkeypatch.setattr(api, "load_draft_credentials_from_env", loader)
    result, _ = run("label", "--message-id", "m1", "--star", "--apply", code=1)
    assert "gmail.modify" in result["next_action"]
    label_users.messages.return_value.modify.assert_not_called()


def test_missing_scope_metadata_blocks_modify():
    with pytest.raises(api.GmailScopeError, match="gmail.modify"):
        api.credentials_from_authorized_user_info({}, api.SCOPES_MODIFY)


def test_label_conflicts_and_audit_failure(run, label_users, tmp_path, monkeypatch):
    run("label", "--message-id", "m1", "--star", "--unstar", "--apply", code=1)
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", str(tmp_path))
    run("label", "--message-id", "m1", "--star", "--apply", code=1)
    label_users.messages.return_value.modify.assert_not_called()


@pytest.mark.parametrize("kind", ["plain", "html"])
def test_exports_exclude_named_inline_text(run, mailbox, tmp_path, kind):
    _, msg = mailbox
    pieces = [part("text/" + fmt, b"private-file", "file." + fmt) for fmt in ("plain", "html")]
    for piece in pieces:
        piece["headers"] = [{"name": "Content-Disposition", "value": "inline"}]
    pieces.append(dict(part("text/html", b"private-file"),
                       headers=[{"name": "Content-Disposition", "value": 'inline; filename="extra.html"'}]))
    pieces.append(dict(part("text/plain", b"private-file"),
                       headers=[{"name": "Content-Disposition", "value": "attachment"}]))
    pieces.append(part("text/" + kind, b"private-body"))
    msg["payload"]["parts"] = pieces
    out = tmp_path / "body"
    summary, _ = run("message", "--message-id", "m1", "--body-output", out)
    assert out.read_bytes() == b"private-body" and len(summary["attachments"]) == 4
    assert summary["attachments"][2]["filename"] == "extra.html"
    directory = tmp_path / "thread"
    run("thread", "--thread-id", "t1", "--body-output-dir", directory)
    assert [p.read_bytes() for p in directory.iterdir()] == [b"private-body"] * 2


@pytest.mark.parametrize("thread", [True, False])
def test_unrequested_label_changes_fail_readback(run, label_users, thread):
    before = {"id": "m1", "labelIds": ["Label_1"]}
    after = {"id": "m1", "labelIds": ["STARRED", "UNREAD"]}
    if thread:
        resource = label_users.threads.return_value
        target = ["--thread-id", "t1"]
        before = {"id": "t1", "messages": [before, {"id": "m2", "labelIds": []}]}
        after = {"id": "t1", "messages": [after, {"id": "m2", "labelIds": ["STARRED"]}]}
    else:
        resource = label_users.messages.return_value
        target = ["--message-id", "m1"]
    resource.get.return_value.execute.side_effect = [before, after]
    result, _ = run("label", *target, "--star", "--apply", code=1)
    assert result["applied"] and not result["verified"]
    assert result["label_differences"] == {"m1": {"added": ["UNREAD"], "removed": ["Review"]}}
    resource.modify.assert_called_once()
    resource.modify.return_value.execute.assert_called_once_with(num_retries=0)


@pytest.mark.parametrize("start", [True, False])
def test_related_exports_only_root(run, mailbox, tmp_path, start):
    _, msg = mailbox
    root = part("text/html", b"private-body")
    root["headers"] = [{"name": "Content-ID", "value": "<root@example.com>"}]
    resource = part("text/plain", b"private-file")
    content_type = "multipart/related"
    if start:
        content_type += '; start="<root@example.com>"'
    msg["payload"] = {
        "mimeType": "multipart/related",
        "headers": [{"name": "Content-Type", "value": content_type}],
        "parts": [resource, root] if start else [root, resource],
    }
    output = tmp_path / "body"
    result, _ = run("message", "--message-id", "m1", "--body-output", output)
    assert output.read_bytes() == b"private-body"
    assert result["body_format"] == "html" and len(result["attachments"]) == 1
