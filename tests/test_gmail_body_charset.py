import json
from pathlib import Path

import pytest

from megaton_lib import gmail_client as api, gmail_draft as cli
from test_gmail_reads import encoded, mailbox as mailbox, part, run as run


TEXT = "確認です。"


def inline(text=TEXT, charset="iso-2022-jp", mime="text/plain", original=None):
    payload = part(mime, text.encode("utf-8"))
    content_type = mime + (f'; charset="{charset}"' if charset else "")
    payload["headers"] = [
        {"name": "Content-Type", "value": content_type},
        {"name": "Content-Transfer-Encoding", "value": "quoted-printable"},
    ]
    payload["body"]["size"] = len(text.encode(original or charset))
    return payload


@pytest.mark.parametrize("charset", ["iso-2022-jp", "Shift_JIS", "EUC-JP", "utf-8"])
@pytest.mark.parametrize("kind", ["plain", "html"])
def test_utf8_export_preserves_bytes(mailbox, run, tmp_path, charset, kind):
    text = TEXT if kind == "plain" else f'<meta charset="{charset}"><p>{TEXT}</p>'
    payload = inline(text, charset, f"text/{kind}")
    mailbox[1]["payload"] = payload
    data = text.encode("utf-8")
    exact = charset == "utf-8"
    assert (payload["body"]["size"] == len(data)) == exact
    assert api._part_size_check(payload, data) == ("exact" if exact else "declared_charset")
    path = tmp_path / "body"
    row, stderr = run("message", "--message-id", "m1", "--body-output", path, "--body-format", kind)
    assert row["ok"] and "warnings" not in row and path.read_bytes() == data
    assert TEXT not in json.dumps(row, ensure_ascii=False) + stderr
    assert api._extract_plain_text(payload) == text


@pytest.mark.parametrize("charset", [None, "unknown-charset", "utf-8", "ascii", "EUC-JP"])
def test_unverified_size_only_warns(mailbox, run, tmp_path, charset):
    payload = inline(charset=charset, original="iso-2022-jp")
    mailbox[1]["payload"] = payload
    path = tmp_path / "body"
    row, _ = run("message", "--message-id", "m1", "--body-output", path)
    assert row["ok"] and row["warnings"] == ["body_size_unverified"]
    assert path.read_bytes() == TEXT.encode()


@pytest.mark.parametrize("external", [True, False])
def test_attachment_and_inline_image_size_remain_strict(mailbox, run, tmp_path, external):
    users, message = mailbox
    payload = inline()
    if external:
        payload["filename"] = "sample.txt"
        payload["body"].pop("data")
        payload["body"]["attachmentId"] = "file"
        users.messages.return_value.attachments.return_value.get.return_value.execute.return_value = {
            "data": encoded(TEXT.encode())}
    else:
        payload = part("image/png", b"sample")
        payload["body"]["size"] += 1
    message["payload"] = payload
    path = tmp_path / "file"
    result, _ = run("attachment", "--message-id", "m1", "--index", "0", "--output", path, code=1)
    assert result["next_action"] == "Gmail part size mismatch"
    assert not path.exists()


def test_thread_warnings_are_local(mailbox, run, tmp_path):
    users, message = mailbox
    users.threads.return_value.get.return_value.execute.return_value = {"messages": [
        dict(message, payload=inline()),
        dict(message, id="m2", payload=inline(charset=None, original="Shift_JIS")),
    ]}
    result, _ = run("thread", "--thread-id", "t1", "--body-output-dir", tmp_path / "bodies")
    assert result["ok"] and "failed_message_ids" not in result
    first, second = result["items"]
    assert "warnings" not in first and second["warnings"] == ["body_size_unverified"]
    for row in result["items"]:
        assert Path(row["body_output"]).read_bytes() == TEXT.encode()


@pytest.mark.parametrize("failure, error", [("fetch", "ValueError"), ("write", "PermissionError")])
def test_thread_keeps_exports_around_failure(mailbox, run, tmp_path, monkeypatch, failure, error):
    users, message = mailbox
    middle = inline()
    if failure == "fetch":
        middle["body"] = {"attachmentId": "body", "size": 100}
    else:
        write = cli._write_private

        def fail_middle(path, data):
            if path.name == "0002.txt":
                raise PermissionError("private-body")
            write(path, data)

        monkeypatch.setattr(cli, "_write_private", fail_middle)
    users.threads.return_value.get.return_value.execute.return_value = {"messages": [
        dict(message, payload=inline()),
        dict(message, id="m2", payload=middle),
        dict(message, id="m3", payload=inline(charset="Shift_JIS")),
    ]}
    directory = tmp_path / "bodies"
    result, _ = run("thread", "--thread-id", "t1", "--body-output-dir", directory, code=1)
    assert not result["ok"] and result["exit_code"] == 1 and result["failed_message_ids"] == ["m2"]
    first, failed, last = result["items"]
    assert failed["body_output"] is None and failed["errors"] == [error]
    assert not (directory / "0002.txt").exists()
    for row, filename in [(first, "0001.txt"), (last, "0003.txt")]:
        assert row["body_output"] == str(directory / filename)
        assert (directory / filename).read_bytes() == TEXT.encode()
    audit = (tmp_path / "private/log").read_text()
    assert json.loads(audit)["result"] == "error"
    assert TEXT not in audit and "private-body" not in audit
