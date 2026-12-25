import io
import json
import os
import errno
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
    assert api._part_size_check(payload, data, inline_body=True) == ("exact" if exact else "declared_charset")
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


def test_shift_jis_variant_matches_original_size(mailbox, run, tmp_path):
    text = "例①Ⅳ㈱"
    payload = inline(text, charset="sjis", original="cp932")
    mailbox[1]["payload"] = payload
    data = text.encode()
    assert len(data) != payload["body"]["size"]
    assert api._part_size_check(payload, data, inline_body=True) == "charset_variant"
    path = tmp_path / "variant"
    row, _ = run("message", "--message-id", "m1", "--body-output", path)
    assert "warnings" not in row and path.read_bytes() == data
    payload["body"]["size"] = 100
    assert api._part_size_check(payload, data, inline_body=True) == "unverified"


@pytest.mark.parametrize(("charset", "shift_bytes"), [("iso-2022-jp", 12), ("euc-jp", 0)])
@pytest.mark.parametrize("size_delta", [-1, 0, 1])
def test_two_byte_extensions_use_original_size(mailbox, run, tmp_path, charset, shift_bytes, size_delta):
    data = "A①㈱～BⅣ髙C".encode()
    payload = part("text/plain", data)
    payload["headers"] = [{"name": "Content-Type", "value": f"text/plain; charset={charset}"}]
    payload["body"]["size"] = 3 + 5 * 2 + shift_bytes + size_delta
    assert payload["body"]["size"] != len(data)
    mailbox[1]["payload"] = payload
    path = tmp_path / "variant"
    row, _ = run("message", "--message-id", "m1", "--body-output", path)
    expected = "unverified" if size_delta else "charset_variant"
    assert api._part_size_check(payload, data, inline_body=True) == expected
    assert row.get("warnings", []) == (["body_size_unverified"] if size_delta else [])
    assert path.read_bytes() == data


@pytest.mark.parametrize(("charset", "text"), [
    ("iso-2022-jp", "A①ｶB"), ("iso-2022-jp", "A①😀B"), ("euc-jp", "A①😀B"),
])
def test_two_byte_extensions_do_not_guess_unsupported_characters(charset, text):
    declared = api.codecs.lookup(charset).name
    assert api._japanese_variant_size(text, declared) is None


def test_private_file_fdopen_failure_closes_descriptor_and_removes_file(tmp_path, monkeypatch):
    leaked = []

    def fail_open(fd, mode):
        leaked.append(fd)
        raise OSError("fdopen failed")

    path = tmp_path / "partial"
    monkeypatch.setattr(cli.os, "fdopen", fail_open)
    with pytest.raises(OSError, match="fdopen failed"):
        cli._write_private(path, b"sample")
    assert not path.exists()
    assert len(leaked) == 1
    with pytest.raises(OSError) as error:
        os.fstat(leaked[0])
    assert error.value.errno == errno.EBADF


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


@pytest.mark.parametrize("related", [False, True])
def test_nameless_text_attachments_are_strict(mailbox, run, tmp_path, related):
    payload = inline(mime="text/calendar")
    if related:
        payload = {"mimeType": "multipart/related", "parts": [inline(mime="text/html"), inline()]}
    mailbox[1]["payload"] = payload
    path = tmp_path / "attachment"
    result, _ = run("attachment", "--message-id", "m1", "--index", "0", "--output", path, code=1)
    assert result["next_action"] == "Gmail part size mismatch"
    assert not path.exists()


@pytest.mark.parametrize("exact", [False, True])
def test_truncated_utf8_only_rejected_on_size_mismatch(mailbox, run, tmp_path, exact):
    data = TEXT.encode()[:-1]
    payload = part("text/plain", data)
    if not exact:
        payload["body"]["size"] += 1
    mailbox[1]["payload"] = payload
    path = tmp_path / "body"
    result, _ = run("message", "--message-id", "m1", "--body-output", path, code=0 if exact else 1)
    assert "warnings" not in result
    if exact:
        assert path.read_bytes() == data
    else:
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


@pytest.mark.parametrize("failure, error", [
    ("fetch", "ValueError"), ("truncated", "ValueError"), ("write", "OSError"),
])
def test_thread_keeps_exports_around_failure(mailbox, run, tmp_path, monkeypatch, failure, error):
    users, message = mailbox
    middle = inline()
    if failure == "fetch":
        middle["body"] = {"attachmentId": "body", "size": 100}
    elif failure == "truncated":
        middle["body"]["data"] = encoded(TEXT.encode()[:-1])
    else:
        class PartialWrite(io.FileIO):
            def write(self, data):
                if data == b"private-body":
                    super().write(data[:1])
                    raise OSError("private-body")
                return super().write(data)

        middle = part("text/plain", b"private-body")
        monkeypatch.setattr(cli.os, "fdopen", PartialWrite)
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


def test_thread_stops_fetching_after_refresh_error(mailbox, run, tmp_path):
    users, message = mailbox
    remote = {"mimeType": "text/plain", "body": {"attachmentId": "body", "size": 4}}
    fetch = users.messages.return_value.attachments.return_value.get
    fetch.return_value.execute.side_effect = api.RefreshError("private-body")
    users.threads.return_value.get.return_value.execute.return_value = {"messages": [
        dict(message, payload=remote),
        dict(message, id="m2", payload=inline()),
        dict(message, id="m3", payload=remote),
    ]}
    directory = tmp_path / "bodies"
    result, _ = run("thread", "--thread-id", "t1", "--body-output-dir", directory, code=1)
    fetch.assert_called_once()
    assert result["failed_message_ids"] == ["m1", "m3"]
    first, middle, last = result["items"]
    for row in (first, last):
        assert row["errors"] == ["RefreshError"] and row["body_output"] is None
    assert Path(middle["body_output"]).read_bytes() == TEXT.encode()


def test_private_file_close_failure_only_removes_new_file(tmp_path, monkeypatch):
    class FailingClose(io.FileIO):
        def close(self):
            super().close()
            raise OSError("close failed")

    existing = tmp_path / "existing"
    existing.write_bytes(b"original")
    partial = tmp_path / "partial"
    with monkeypatch.context() as patch:
        patch.setattr(cli.os, "fdopen", FailingClose)
        with pytest.raises(OSError, match="close failed"):
            cli._write_private(partial, TEXT.encode())
        with pytest.raises(FileExistsError):
            cli._write_private(existing, TEXT.encode())
    assert not partial.exists()
    assert existing.read_bytes() == b"original"
