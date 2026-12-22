import json
import os
import stat
from datetime import datetime

import pytest

from megaton_lib import audit_log, gmail_audit
from megaton_lib.audit_log import AuditError, audit_path, write_audit


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MEGATON_AUDIT_DIR", str(tmp_path / "private"))
    monkeypatch.setenv("MEGATON_MACHINE", "example")
    monkeypatch.setenv("MEGATON_CALLER", "example")
    for key in ("MEGATON_GMAIL_AUDIT_LOG", "MEGATON_SAMPLE_AUDIT_LOG", "MEGATON_TEST_A_2_AUDIT_LOG"):
        monkeypatch.delenv(key, raising=False)


def record(service="sample", phase="before_write", **kwargs):
    write_audit(service, operation="edit", account="sample", apply=True, phase=phase, ok=True, **kwargs)


def test_path_precedence_and_disable(tmp_path, monkeypatch):
    assert audit_path("test-a_2") == tmp_path / "private/test-a_2-audit.jsonl"
    override = tmp_path / "specific.jsonl"
    monkeypatch.setenv("MEGATON_TEST_A_2_AUDIT_LOG", str(override))
    assert audit_path("test-a_2") == override
    monkeypatch.setenv("MEGATON_TEST_A_2_AUDIT_LOG", "off")
    assert audit_path("test-a_2") is None
    record("test-a_2")
    assert not override.exists() and not (tmp_path / "private").exists()
    assert audit_path("sample") == tmp_path / "private/sample-audit.jsonl"
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", str(override))
    assert audit_path("gmail") == override


@pytest.mark.parametrize("key", ["MEGATON_AUDIT_DIR", "MEGATON_SAMPLE_AUDIT_LOG"])
@pytest.mark.parametrize("value", ["", "  \t "])
def test_blank_path_never_writes_in_current_directory(tmp_path, monkeypatch, capsys, key, value):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match=key):
        audit_path("sample")
    with pytest.raises(AuditError):
        record()
    record(phase="result")
    assert capsys.readouterr().err == "Warning: Sample audit log unavailable\n"
    assert not list(tmp_path.iterdir())


def test_off_is_only_valid_for_a_service(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MEGATON_AUDIT_DIR", "off")
    with pytest.raises(ValueError, match="MEGATON_AUDIT_DIR"):
        audit_path("sample")
    with pytest.raises(AuditError):
        record()
    record(phase="result")
    assert capsys.readouterr().err == "Warning: Sample audit log unavailable\n"
    monkeypatch.setenv("MEGATON_GMAIL_AUDIT_LOG", "off")
    assert audit_path("gmail") is None
    record("gmail")
    assert not list(tmp_path.iterdir())


def test_gmail_default_and_exports(tmp_path, monkeypatch):
    monkeypatch.delenv("MEGATON_AUDIT_DIR")
    assert audit_path("gmail") == tmp_path / ".local/state/megaton/gmail-audit.jsonl"
    assert gmail_audit.AuditError is AuditError
    assert gmail_audit._append is audit_log._append
    assert gmail_audit._system_hostname is audit_log._system_hostname


@pytest.mark.parametrize("service", ["", "../x", "a/b", "a.b", "Sample", "0example", "a\n", "é", None])
def test_invalid_service(service):
    with pytest.raises(ValueError):
        audit_path(service)
    with pytest.raises(ValueError):
        record(service)


@pytest.mark.parametrize("key", [
    "timestamp", "hostname", "caller", "service", "operation", "account",
    "apply", "phase", "result", "exception", "count",
])
def test_no_common_field_overrides(key):
    with pytest.raises(ValueError):
        record(details={key: "override"})
    assert not audit_path("sample").exists()


def test_private_record():
    record(count=0, details={"field": "title"})
    path = audit_path("sample")
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    row = json.loads(path.read_text())
    assert datetime.fromisoformat(row.pop("timestamp")).tzinfo
    assert row == dict(hostname="example", caller="example", service="sample", operation="edit",
                       account="sample", apply=True, phase="before_write", result="ok",
                       exception=None, count=0, field="title")


@pytest.mark.parametrize("unsafe", ["symlink", "hardlink", "public_file", "public_parent", "parent_link"])
def test_refuse_unsafe_paths(tmp_path, unsafe, capsys):
    path = audit_path("gmail")
    target = tmp_path / "target"
    target.write_text("unchanged")
    target.chmod(0o600)
    if unsafe == "parent_link":
        path.parent.symlink_to(tmp_path, target_is_directory=True)
    else:
        path.parent.mkdir(mode=0o700)
        if unsafe == "symlink":
            path.symlink_to(target)
        elif unsafe == "hardlink":
            os.link(target, path)
        elif unsafe == "public_file":
            path.write_text("unchanged")
            path.chmod(0o640)
        else:
            path.parent.chmod(0o750)
    with pytest.raises(AuditError, match="Cannot record Gmail audit log; write refused"):
        record("gmail")
    record("gmail", phase="result")
    assert capsys.readouterr().err == "Warning: Gmail audit log unavailable\n"
    assert target.read_text() == "unchanged"
    assert not path.exists() or path.read_text() == "unchanged"


def test_partial_writes_and_sync_failure(monkeypatch):
    write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: write(fd, data[:7]))
    record()
    assert json.loads(audit_path("sample").read_text())["service"] == "sample"

    def fail(fd):
        raise OSError("sync failed")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(AuditError):
        record()
