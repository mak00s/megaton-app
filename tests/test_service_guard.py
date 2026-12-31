import json
import traceback
from unittest.mock import ANY, Mock, call

import pytest

from megaton_lib import gmail_draft
from megaton_lib.audit_log import AuditError
from megaton_lib.service_guard import (
    ALLOWED_EFFECTS, FORBIDDEN_EFFECTS, NO_READBACK,
    AccountMismatchError, ForbiddenOperationError, Operation, ReadbackFailed,
    ServiceGuard, WriteOutcomeUnknown,
)


READ = Operation("fetch", "read")
WRITE = Operation("edit", "write", ("update",))


@pytest.fixture
def log(tmp_path, monkeypatch):
    path = tmp_path / "private" / "events.jsonl"
    monkeypatch.setenv("MEGATON_SAMPLE_AUDIT_LOG", str(path))
    monkeypatch.setenv("MEGATON_MACHINE", "example")
    return path


@pytest.fixture
def guard(log):
    return ServiceGuard("sample", [READ, WRITE])


def test_only_normalized_allowed_effects_are_registered():
    assert ALLOWED_EFFECTS == {"create", "update", "label"}
    assert ALLOWED_EFFECTS.isdisjoint(FORBIDDEN_EFFECTS)
    guard = ServiceGuard("sample", [Operation("edit", "write", (" CREATE ", "Update", "label "))])
    assert guard.operation("edit").effects == ("create", "update", "label")


@pytest.mark.parametrize("effect", [
    "send", "delete", "publish", "permission_change", "SEND", "delete ",
    "permission-change", " Publish ", "archive", " ", None,
])
def test_forbidden_effect_even_among_allowed_tags(effect):
    with pytest.raises(ForbiddenOperationError):
        ServiceGuard("sample", [Operation("edit", "write", ("update", effect))])


@pytest.mark.parametrize("operations", [
    [Operation("fetch", "read", ("update",))],
    [Operation("edit", "write")],
    [Operation("fetch", "other")],
    [READ, READ],
    [READ, Operation("fetch", "write", ("update",))],
])
def test_invalid_declarations(operations):
    with pytest.raises(ForbiddenOperationError):
        ServiceGuard("sample", operations)


def test_only_declared_writes_can_run(guard, log):
    assert guard.operation("fetch") == READ
    assert guard.is_write("edit") and not guard.is_write("fetch")
    with pytest.raises(ForbiddenOperationError):
        guard.operation("unknown")
    callback = Mock()
    for name in ("fetch", "unknown"):
        with pytest.raises(ForbiddenOperationError):
            guard.run_write(name, account="sample", apply=True, preview=callback, write=callback, readback=callback)
    callback.assert_not_called()
    assert not log.exists()


@pytest.mark.parametrize("expected", ["other", "", "  ", None])
def test_account_check_stops_before_write(guard, expected, log):
    assert guard.check_account("sample", "Sample") == "Sample"
    write = Mock()
    with pytest.raises(AccountMismatchError):
        account = guard.check_account(expected, "sample")
        guard.run_write("edit", account=account, apply=True, preview=Mock(), write=write, readback=Mock())
    write.assert_not_called()
    assert not log.exists()


def test_preview_only(guard, log):
    write, readback = Mock(), Mock()
    assert guard.run_write("edit", account="sample", apply=False, preview=lambda: "plan",
                           write=write, readback=readback) == "plan"
    write.assert_not_called()
    readback.assert_not_called()
    assert not log.exists()


@pytest.mark.parametrize("record_result", [True, False])
def test_audit_before_single_write_and_optional_result(guard, log, record_result):
    def write():
        before = json.loads(log.read_text())
        assert before["phase"] == "before_write" and before["count"] == 0
        assert before["operation"] == "edit" and before["field"] == "title"
        return "saved"

    preview = Mock()
    once = Mock(side_effect=write)
    verify = Mock(return_value="checked")
    result = guard.run_write("edit", account="sample", apply=True, preview=preview, write=once,
                             readback=verify, details={"field": "title"}, record_result=record_result)
    assert result == "checked"
    preview.assert_not_called()
    once.assert_called_once_with()
    verify.assert_called_once_with("saved")
    records = [json.loads(line) for line in log.read_text().splitlines()]
    assert len(records) == 1 + int(record_result)
    if record_result:
        assert records[-1]["phase"] == "result" and records[-1]["result"] == "ok"


def test_failed_prewrite_log_blocks_write(guard, log):
    log.parent.write_text("blocked")
    write = Mock()
    with pytest.raises(AuditError, match="Cannot record Sample audit log; write refused"):
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write, readback=Mock())
    write.assert_not_called()


@pytest.mark.parametrize("failed_step,error", [("write", WriteOutcomeUnknown), ("readback", ReadbackFailed)])
def test_failure_is_not_retried(guard, log, failed_step, error):
    write, readback = Mock(), Mock()
    failed = write if failed_step == "write" else readback
    failed.side_effect = TimeoutError("private content")
    with pytest.raises(error) as caught:
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write, readback=readback)
    assert caught.value.exception_type == "TimeoutError"
    assert caught.value.original is failed.side_effect
    formatted = "".join(traceback.format_exception(caught.value))
    assert "private content" not in formatted + repr(caught.value) + log.read_text()
    write.assert_called_once_with()
    assert readback.call_count == int(failed_step == "readback")
    before, result = map(json.loads, log.read_text().splitlines())
    assert before["phase"] == "before_write"
    assert result["result"] == "error" and result["exception"] == "TimeoutError"


@pytest.mark.parametrize("options", [{}, {"readback": None}, {"readback": False}])
def test_explicit_readback_required_before_write(guard, log, options):
    write = Mock()
    with pytest.raises(TypeError):
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write, **options)
    write.assert_not_called()
    assert not log.exists()


@pytest.mark.parametrize("value", [None, False, {}, [], 0, ""])
def test_unconfirmed_readback_is_failure(guard, log, value):
    write = Mock(return_value="saved")
    verify = Mock(return_value=value)
    with pytest.raises(ReadbackFailed):
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write, readback=verify)
    write.assert_called_once_with()
    verify.assert_called_once_with("saved")
    before, result = map(json.loads, log.read_text().splitlines())
    assert before["phase"] == "before_write"
    assert result["phase"] == "result" and result["result"] == "error"


def test_confirmed_readback_is_preserved(guard):
    value = {"verified": True}
    assert guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=Mock(),
                           readback=lambda saved: value) is value


def test_adapter_readback_and_audit_snapshot(guard, log):
    details = {"field": "title"}

    def save_and_verify():
        details.update(field="changed", operation="override")
        return "verified"

    result = guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=save_and_verify,
                             readback=NO_READBACK, details=details)
    assert result == "verified"
    before, after = map(json.loads, log.read_text().splitlines())
    assert before["field"] == after["field"] == "title"
    assert after["operation"] == "edit" and after["result"] == "ok"


def test_gmail_declarations_match_cli():
    commands = gmail_draft.create_parser()._subparsers._group_actions[0].choices
    assert set(commands) == {op.name for op in gmail_draft.OPERATIONS}
    for name, parser in commands.items():
        assert gmail_draft.GUARD.is_write(name) == ("--apply" in parser._option_string_actions)


@pytest.mark.parametrize("command,effect,target", [
    ("create", "create", "drafts"), ("reply", "create", "drafts"),
    ("forward", "create", "drafts"), ("update", "update", "drafts"),
    ("label", "label", "messages"), ("label", "label", "threads"),
])
def test_gmail_write_contract(command, effect, target, tmp_path, monkeypatch, capsys):
    from test_gmail_drafts import Service, new_content, raw
    from megaton_lib import gmail_client

    service = Service()
    client = object.__new__(gmail_client.GmailClient)
    client._service = Mock(spec_set=["users"])
    users = client._service.users.return_value
    users.getProfile.side_effect = service.getProfile
    users.drafts.return_value = Mock(wraps=service.drafts(), spec_set=["get", "create", "update"])
    users.messages.return_value.get.side_effect = service.messages().get
    monkeypatch.setattr(gmail_client, "GmailClient", lambda credentials: client)
    monkeypatch.setattr(gmail_client, "load_draft_credentials_from_env", lambda **kwargs: None)
    monkeypatch.setenv("MEGATON_MACHINE", "example")
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", str(tmp_path / "audit.jsonl"))
    check = Mock(wraps=ServiceGuard.check_account)
    monkeypatch.setattr(ServiceGuard, "check_account", staticmethod(check))

    body = tmp_path / "body.txt"
    body.write_text("Sample")
    args = [command, "--apply"]
    if effect == "label":
        users.labels.return_value.list.return_value.execute.return_value = {"labels": []}
        snapshots = [{"id": "m1", "labelIds": labels} for labels in ([], ["STARRED"])]
        if target == "threads":
            snapshots = [{"id": "t1", "messages": [m]} for m in snapshots]
        resource = getattr(users, target).return_value
        resource.get.side_effect = None
        resource.get.return_value.execute.side_effect = snapshots
        args += ["--thread-id" if target == "threads" else "--message-id", snapshots[0]["id"], "--star"]
        expected = getattr(call, target)().modify(
            userId="me", id=snapshots[0]["id"], body={"addLabelIds": ["STARRED"], "removeLabelIds": []})
    else:
        args += ["--body-file", str(body)]
        if command in ("create", "forward"):
            args += ["--to", "reader@example.com"]
        if command in ("reply", "forward"):
            args += ["--message-id", "m1"]
        if command == "create":
            args += ["--subject", "Sample"]
        message = {"raw": ANY}
        if command == "reply":
            message["threadId"] = "thread-1"
        expected = call.drafts().create(userId="me", body={"message": message})
        if command == "update":
            service.drafts_data["d1"] = {"id": "d1", "message": {
                "id": "m1", "raw": raw(new_content().message), "labelIds": ["DRAFT"]}}
            args += ["--draft-id", "d1", "--expected-fingerprint", client.get_draft("d1").fingerprint]
            expected = call.drafts().update(userId="me", id="d1", body={"message": message})

    assert gmail_draft.GUARD.operation(command).effects == (effect,)
    users.reset_mock()
    assert gmail_draft.main([*args, "--expected-email", "other@example.com"]) == 1
    check.assert_called_once_with("other@example.com", service.account)
    assert users.mock_calls == [call.getProfile(userId="me")]
    capsys.readouterr()

    users.reset_mock()
    check.reset_mock()
    assert gmail_draft.main([*args, "--expected-email", service.account]) == 0
    check.assert_called_with(service.account, service.account)
    assert json.loads(capsys.readouterr().out)["verified"]
    reads = {"getProfile", "drafts", "drafts().get", "messages", "messages().get", "threads",
             "threads().get", "labels", "labels().list", "labels().list().execute"}
    if effect == "label":
        reads.update({f"{target}().get().execute", f"{target}().modify().execute"})
        resource.modify.return_value.execute.assert_called_once_with(num_retries=0)
    writes = [entry for entry in users.mock_calls if entry[0] not in reads]
    assert writes == [expected]
