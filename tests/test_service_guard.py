import json
from unittest.mock import Mock

import pytest

from megaton_lib import gmail_draft
from megaton_lib.audit_log import AuditError
from megaton_lib.service_guard import (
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


@pytest.mark.parametrize("effect", ["send", "delete", "publish", "permission_change"])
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
            guard.run_write(name, account="sample", apply=True, preview=callback, write=callback)
    callback.assert_not_called()
    assert not log.exists()


@pytest.mark.parametrize("expected", ["other", "", "  ", None])
def test_account_check_stops_before_write(guard, expected, log):
    assert guard.check_account("sample", "Sample") == "Sample"
    write = Mock()
    with pytest.raises(AccountMismatchError):
        account = guard.check_account(expected, "sample")
        guard.run_write("edit", account=account, apply=True, preview=Mock(), write=write)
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
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write)
    write.assert_not_called()


@pytest.mark.parametrize("failed_step,error", [("write", WriteOutcomeUnknown), ("readback", ReadbackFailed)])
def test_failure_is_not_retried(guard, log, failed_step, error):
    write, readback = Mock(), Mock()
    failed = write if failed_step == "write" else readback
    failed.side_effect = TimeoutError("private content")
    with pytest.raises(error) as caught:
        guard.run_write("edit", account="sample", apply=True, preview=Mock(), write=write, readback=readback)
    assert caught.value.exception_type == "TimeoutError"
    assert "private content" not in str(caught.value) + log.read_text()
    write.assert_called_once_with()
    assert readback.call_count == int(failed_step == "readback")
    before, result = map(json.loads, log.read_text().splitlines())
    assert before["phase"] == "before_write"
    assert result["result"] == "error" and result["exception"] == "TimeoutError"


def test_gmail_declarations_match_cli():
    commands = gmail_draft.create_parser()._subparsers._group_actions[0].choices
    assert set(commands) == {op.name for op in gmail_draft.OPERATIONS}
    for name, parser in commands.items():
        assert gmail_draft.GUARD.is_write(name) == ("--apply" in parser._option_string_actions)
