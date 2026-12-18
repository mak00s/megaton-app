from __future__ import annotations

import json
import multiprocessing
import os
import stat
from datetime import datetime, timedelta

import pytest

from megaton_lib.validation import followups

from megaton_lib.validation.followups import finalize_followup_verification


def test_finalize_followup_verification_updates_file_and_pending_store(tmp_path):
    verification_path = tmp_path / "verification.json"
    pending_path = tmp_path / "pending.json"

    verification_payload = {
        "executionMode": "live",
        "status": "pending",
    }
    verification_path.write_text(
        json.dumps(verification_payload, ensure_ascii=False),
        encoding="utf-8",
    )
    pending_path.write_text(
        json.dumps(
            {
                "_comment": "test",
                "verifications": [
                    {
                        "id": "task-1",
                        "verification_file": str(verification_path),
                        "verification_type": "specialcode",
                        "status": "pending",
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    updated_task = finalize_followup_verification(
        verification_payload,
        json_path=verification_path,
        pending_file=pending_path,
        verification_type="specialcode",
        result="pass",
        project="account-c-analysis",
        scenario="specialcode_aa_followup",
        extra={"rsid": "example-commerce-all"},
    )

    assert updated_task is not None
    assert updated_task["status"] == "completed"
    assert updated_task["result"] == "pass"

    saved_verification = json.loads(verification_path.read_text(encoding="utf-8"))
    assert saved_verification["aa_followup_metadata"]["project"] == "account-c-analysis"
    assert saved_verification["aa_followup_metadata"]["scenario"] == "specialcode_aa_followup"
    assert saved_verification["aa_followup_metadata"]["rsid"] == "example-commerce-all"

    saved_pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert saved_pending["verifications"][0]["status"] == "completed"
    assert saved_pending["verifications"][0]["result"] == "pass"


CHECKED_AT = datetime(2026, 1, 1, 10, 15, 12, tzinfo=followups.JST)


@pytest.fixture
def pending_file(tmp_path):
    path = tmp_path / "pending.json"
    task = followups.build_pending_verification_task(
        task_id="sample",
        description="Sample check",
        verification_file=str(tmp_path / "verification.json"),
        verification_type="sample",
        now=CHECKED_AT - timedelta(hours=2),
    )
    followups.append_pending_verification_task(path, task)
    return path


def _check(path, result, now=CHECKED_AT, **kwargs):
    return followups.mark_verification_task_completed_by_file(
        path, str(path.with_name("verification.json")), result=result, now=now, **kwargs
    )


@pytest.mark.parametrize("result", ["partial", "incomplete"])
def test_rechecks_stay_pending_until_next_batch(pending_file, result):
    for count in (1, 2):
        now = CHECKED_AT + timedelta(hours=count - 1)
        due = now.replace(hour=now.hour + 1, minute=0, second=0)
        task = _check(pending_file, result, now, notes="retry", extra_updates={"attempt": count})
        assert task["status"] == "pending"
        assert "completed_at" not in task
        assert task["result"] == result
        assert task["last_checked_at"] == now.isoformat()
        assert task["check_count"] == count
        assert task["due_at"] == due.isoformat()
        assert task["notes"] == "retry"
        assert task["attempt"] == count
        data = followups.load_pending_verification_store(pending_file)
        assert followups.get_pending_verification_tasks(data) == [task]
        assert followups.get_overdue_verification_tasks(data, now=due) == []
        assert followups.get_overdue_verification_tasks(data, now=due + timedelta(minutes=1)) == [
            {**task, "_overdue_minutes": 1}
        ]


@pytest.mark.parametrize("result", ["fail", "mismatch", "pass", "verified"])
def test_file_check_completes_other_results(pending_file, result):
    task = _check(pending_file, result)
    assert task["status"] == "completed"
    assert task["result"] == result
    assert task["completed_at"] == task["last_checked_at"] == CHECKED_AT.isoformat()
    assert task["check_count"] == 1


def test_pass_after_partial(pending_file):
    _check(pending_file, "partial")
    now = CHECKED_AT + timedelta(hours=1)
    task = _check(pending_file, "pass", now)
    assert task["status"] == "completed"
    assert task["result"] == "pass"
    assert task["completed_at"] == task["last_checked_at"] == now.isoformat()
    assert task["check_count"] == 2
    assert followups.load_pending_verification_store(pending_file)["verifications"] == [task]


def test_disable_rechecks(pending_file):
    assert _check(pending_file, "partial", recheck_results=())["status"] == "completed"


def test_manual_completion_closes_partial(pending_file):
    _check(pending_file, "partial")
    task = followups.mark_verification_task_completed(pending_file, "sample", result="partial")
    assert task["status"] == "completed"
    assert task["check_count"] == 1
    assert followups.load_pending_verification_store(pending_file)["verifications"] == [task]


def test_pass_upgrades_legacy_completed_partial(pending_file):
    followups.mark_verification_task_completed(pending_file, "sample", result="partial")
    task = _check(pending_file, "pass")
    assert task["status"] == "completed"
    assert task["result"] == "pass"
    assert followups.load_pending_verification_store(pending_file)["verifications"] == [task]


def test_finalize_rechecks_by_default_and_forwards_override(pending_file):
    options = dict(
        json_path=pending_file.with_name("verification.json"),
        pending_file=pending_file,
        verification_type="sample",
        result="incomplete",
        project="example",
        scenario="sample",
    )
    first = finalize_followup_verification({}, **options)
    assert first["status"] == "pending"
    assert first["check_count"] == 1
    second = finalize_followup_verification({}, **options, recheck_results=())
    assert second["status"] == "completed"
    assert second["check_count"] == 2


def test_pending_display_includes_previous_result_and_count(pending_file):
    _check(pending_file, "partial")
    task = _check(pending_file, "partial")
    line = "   前回の結果: partial（照合 2 回）"
    lines = followups.format_pending_verification_task(task).splitlines()
    lines.remove(line)
    for key in ("result", "check_count"):
        old_task = task.copy()
        del old_task[key]
        assert followups.format_pending_verification_task(old_task).splitlines() == lines


def _append_tasks(path, worker, barrier):
    barrier.wait(timeout=30)
    for index in range(10):
        followups.append_pending_verification_task(path, {"id": f"{worker}-{index}"})


@pytest.mark.skipif(followups.fcntl is None, reason="requires flock")
def test_concurrent_appends_keep_every_task(tmp_path):
    path = tmp_path / "shared" / "pending.json"
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(4)
    workers = [ctx.Process(target=_append_tasks, args=(path, i, barrier)) for i in range(4)]
    for worker in workers:
        worker.start()
    try:
        for worker in workers:
            worker.join(timeout=45)
            assert worker.exitcode == 0
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
                worker.join()

    tasks = followups.load_pending_verification_store(path)["verifications"]
    assert sorted(task["id"] for task in tasks) == sorted(
        f"{i}-{j}" for i in range(4) for j in range(10)
    )


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX permissions")
@pytest.mark.parametrize("mode", [0o600, 0o640])
def test_append_preserves_store_and_directory_modes(tmp_path, mode):
    tmp_path.chmod(0o700)
    path = tmp_path / "pending.json"
    path.write_text("{}", encoding="utf-8")
    path.chmod(mode)
    followups.append_pending_verification_task(path, {"id": "sample"})
    assert stat.S_IMODE(path.stat().st_mode) == mode
    assert path.stat().st_nlink == 1
    assert stat.S_IMODE(tmp_path.stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "pending.json.lock").stat().st_mode) == 0o600


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX umask")
def test_new_store_respects_umask(tmp_path):
    path = tmp_path / "pending.json"
    previous = os.umask(0o027)
    try:
        assert followups.save_pending_verification_store(path, {"label": "確認"}) == path
    finally:
        os.umask(previous)
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert path.read_text(encoding="utf-8") == '{\n  "label": "確認"\n}\n'


def test_failed_save_preserves_original_and_removes_temp(tmp_path):
    path = tmp_path / "pending.json"
    original = b'{"verifications": []}\n'
    path.write_bytes(original)
    with pytest.raises(TypeError):
        followups.save_pending_verification_store(path, {"verifications": [1, object()]})
    assert path.read_bytes() == original
    assert list(tmp_path.iterdir()) == [path]


def test_updates_without_fcntl(tmp_path, monkeypatch):
    monkeypatch.setattr(followups, "fcntl", None)
    path = tmp_path / "pending.json"
    followups.append_pending_verification_task(path, {"id": "sample"})
    followups.mark_verification_task_completed(path, "sample")
    tasks = followups.load_pending_verification_store(path)["verifications"]
    assert tasks[0]["status"] == "completed"
    assert list(tmp_path.iterdir()) == [path]
