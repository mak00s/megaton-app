import json
from types import SimpleNamespace

import pytest

from megaton_lib import todoist_tasks
from megaton_lib.audit_log import AuditError, audit_path
from megaton_lib.todoist_client import TodoistAuditError, TodoistError, task_fingerprint
from test_todoist_guard import FakeAPI, client, prepare


class ScheduledAPI(FakeAPI):
    def __init__(self):
        super().__init__()
        self.item["due"] = {"date": "2029-12-31", "is_recurring": False}
        self.response_due = {"date": "2030-01-01", "is_recurring": False}

    def request(self, method, url, **kwargs):
        response = super().request(method, url, **kwargs)
        if method == "POST" and "due_string" in kwargs["json"]:
            data = dict(response.json(), due=self.response_due)
            self.item["due"] = self.drift.get("due", self.response_due)
            return SimpleNamespace(status_code=200, json=lambda: data)
        return response


def change_due(api, path, apply=True):
    return client(api).update_task("sample", expected_fingerprint=task_fingerprint(api.item),
                                   due_string="tomorrow", apply=apply, receipt_path=path)


@pytest.mark.parametrize("where", ["response", "readback", "both"])
@pytest.mark.parametrize("invalid", [None, {}, {"date": "2030-01-01", "is_recurring": True}])
def test_unconfirmed_date(tmp_path, where, invalid):
    api = ScheduledAPI()
    if where != "readback":
        api.response_due = invalid
    api.drift["due"] = api.item["due"] if where == "response" else invalid
    path = tmp_path / "edit.json"
    result = change_due(api, path)
    assert result["write_status"] == "acknowledged"
    assert not result["verified"] and result["mismatches"] == ["due"]
    assert json.loads(path.read_text())["expected"]["due"] == api.response_due
    assert not client(api).verify_receipt(path)["verified"]
    assert len(api.posts) == 1


def test_date_bound_to_post_response(tmp_path):
    api = ScheduledAPI()
    path = tmp_path / "edit.json"
    assert change_due(api, path)["verified"]
    assert json.loads(path.read_text())["expected"]["due"] == api.response_due
    api.item["due"] = {"date": "2030-02-01", "is_recurring": False}
    result = client(api).verify_receipt(path)
    assert not result["verified"] and result["mismatches"] == ["due"]
    assert len(api.posts) == 1


@pytest.mark.parametrize("apply", [False, True])
def test_recurring_due_refused(tmp_path, apply):
    api = ScheduledAPI()
    api.item["due"]["is_recurring"] = True
    with pytest.raises(TodoistError, match="recurring"):
        change_due(api, tmp_path / "edit.json", apply)
    assert not api.posts and not audit_path("todoist").exists()


@pytest.mark.parametrize("operation", ["update", "label"])
@pytest.mark.parametrize("suffix", ["", ".txt", ".JSON"])
def test_edit_receipt_suffix(tmp_path, operation, suffix):
    api = FakeAPI()
    write, args = prepare(api, operation)
    with pytest.raises(TodoistError, match=r"\.json"):
        write(**args, apply=True, receipt_path=tmp_path / ("edit" + suffix))
    assert not api.posts and not audit_path("todoist").exists()


@pytest.mark.parametrize("operation", ["update", "label"])
@pytest.mark.parametrize("shared", [True, None])
def test_preview_checks_privacy(operation, shared):
    api = FakeAPI()
    api.project["is_shared"] = shared
    write, args = prepare(api, operation)
    with pytest.raises(TodoistError, match="project"):
        write(**args)
    assert not api.posts and not audit_path("todoist").exists()


@pytest.mark.parametrize("operation", ["update", "label"])
def test_apply_rechecks_privacy(operation, tmp_path):
    api = FakeAPI()
    write, args = prepare(api, operation)
    assert write(**args)["ok"]
    api.project["is_shared"] = True
    with pytest.raises(TodoistError, match="project"):
        write(**args, apply=True, receipt_path=tmp_path / "edit.json")
    assert not api.posts


@pytest.mark.parametrize("operation", ["create", "rename", "complete", "restore-occurrence", "label", "update"])
def test_audit_error_is_todoist_error(operation, tmp_path, monkeypatch):
    api = FakeAPI()
    write, args = prepare(api, operation)
    monkeypatch.setenv("MEGATON_TODOIST_AUDIT_LOG", str(tmp_path))
    path = tmp_path / "edit.json"
    with pytest.raises(TodoistError, match="No POST was made") as exc:
        write(**args, apply=True, receipt_path=path)
    assert isinstance(exc.value, TodoistAuditError) and isinstance(exc.value, AuditError)
    assert not api.posts and not path.exists()


@pytest.mark.parametrize("operation", ["update", "label"])
def test_no_abbreviated_apply(operation):
    parser = todoist_tasks._parser()
    with pytest.raises(SystemExit) as exc:
        parser.parse_args([operation, "--task-id", "sample", "--expected-fingerprint", "hash", "--app"])
    assert exc.value.code == 2
    assert parser.parse_args(["create", "--content", "Example", "--app"]).apply
