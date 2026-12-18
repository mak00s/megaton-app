from __future__ import annotations

import json
import multiprocessing
import os
import stat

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
