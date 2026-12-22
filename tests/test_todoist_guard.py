import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from megaton_lib import todoist_completion, todoist_tasks
from megaton_lib.audit_log import AuditError, audit_path
from megaton_lib.service_guard import FORBIDDEN_EFFECTS
from megaton_lib.todoist_client import API_BASE, GUARD, OPERATIONS, TodoistClient, TodoistError, task_fingerprint
from test_todoist_client import Session, task


class FakeAPI(Session):
    def __init__(self):
        super().__init__()
        self.user_id = "owner"
        self.item = task(id="sample", project_id="private", labels=["old", "keep"])
        self.tasks = {"sample": self.item}
        self.project = dict(id="private", name="Example", is_shared=False, is_inbox_project=True)
        self.personal_labels = ["private-label", "a", "b"]
        self.drift = {}
        self.failure = None

    def request(self, method, url, **kwargs):
        path = url.removeprefix(API_BASE)
        if method == "GET" and path == "/labels":
            self.calls.append((method, url, kwargs))
            if kwargs["params"] == {}:
                data = {"results": [{"name": "old"}, {"name": "keep"}], "next_cursor": "more"}
            else:
                assert kwargs["params"] == {"cursor": "more"}
                data = {"results": [{"name": name} for name in self.personal_labels]}
            return SimpleNamespace(status_code=200, json=lambda: data)
        if method == "GET" and path in {"/projects", "/projects/private"}:
            self.calls.append((method, url, kwargs))
            data = {"results": [self.project]} if path == "/projects" else self.project
            return SimpleNamespace(status_code=200, json=lambda: data)
        if method == "POST" and self.failure:
            self.calls.append((method, url, kwargs))
            return SimpleNamespace(status_code=self.failure)
        response = super().request(method, url, **kwargs)
        if method == "POST" and path == "/tasks/sample":
            if self.item.pop("due_string", None):
                self.item["due"] = {"date": "2030-01-01", "is_recurring": False}
                saved = deepcopy(self.item)
                response = SimpleNamespace(status_code=200, json=lambda: saved)
            self.item.update(self.drift)
        return response


def client(api, expected="owner"):
    return TodoistClient("private-token", session=api, expected_user_id=expected)


def records():
    return [json.loads(line) for line in audit_path("todoist").read_text().splitlines()]


@pytest.mark.parametrize("apply", [False, True])
@pytest.mark.parametrize("changes, message", [
    (dict(add=["private-label", "missing-label"]), "personal labels"),
    (dict(remove=["private-label"]), "not on the task"),
])
def test_invalid_label_change_never_posts(tmp_path, apply, changes, message):
    api = FakeAPI()
    path = tmp_path / "edit.json"
    with pytest.raises(TodoistError, match=message):
        client(api).set_labels("sample", expected_fingerprint=task_fingerprint(api.item),
                               apply=apply, receipt_path=path, **changes)
    assert not api.posts and not path.exists() and not audit_path("todoist").exists()


def test_apply_rechecks_personal_labels_after_preview(tmp_path):
    api = FakeAPI()
    write, args = prepare(api, "label")
    assert write(**args)["ok"]
    api.personal_labels.clear()
    with pytest.raises(TodoistError, match="personal labels"):
        write(**args, apply=True, receipt_path=tmp_path / "edit.json")
    assert not api.posts
    assert [kwargs["params"] for method, url, kwargs in api.calls
            if method == "GET" and url == API_BASE + "/labels"] == [{}, {"cursor": "more"}] * 2


@pytest.mark.parametrize("apply", [False, True])
def test_complete_refuses_other_assigner(tmp_path, apply):
    api = FakeAPI()
    api.item["assigned_by_uid"] = "other"
    path = tmp_path / "complete.json"
    with pytest.raises(TodoistError, match="assigned by another user"):
        client(api).complete_task("sample", apply=apply, receipt_path=path)
    assert not api.posts and not path.exists() and not audit_path("todoist").exists()


@pytest.mark.parametrize("fields", [{}, {"assigned_by_uid": None}, {"assigned_by_uid": ""},
                                    {"assigned_by_uid": "owner"}])
def test_complete_unassigned_or_self(tmp_path, fields):
    api = FakeAPI()
    api.item.update(fields)
    result = client(api).complete_task("sample", apply=True, receipt_path=tmp_path / "complete.json")
    assert result["verified"] and len(api.posts) == 1
    assert api.posts[0][1] == API_BASE + "/tasks/sample/close"


CHANGES = dict(content="private-title", description="private-description", priority=3, due_string="tomorrow")
WRITES = {
    "create": ("create", "/tasks", dict(content="private-title", description="", labels=[])),
    "complete": ("update", "/tasks/sample/close", None),
    "rename": ("update", "/tasks/sample", dict(content="private-title")),
    "restore-occurrence": ("update", "/sync", None),
    "update": ("update", "/tasks/sample", CHANGES),
    "label": ("label", "/tasks/sample", dict(labels=["keep", "private-label"])),
}


def test_cli_matches_guard():
    todoist_tasks._parser()  # Checks the actual argparse choices against the declarations.
    assert {op.name for op in OPERATIONS if op.kind == "read"} == {
        "list", "get", "verify", "projects", "completed"}
    assert {op.name for op in OPERATIONS if op.kind == "write"} == set(WRITES)
    assert all(FORBIDDEN_EFFECTS.isdisjoint(op.effects) for op in OPERATIONS)


def prepare(api, operation, expected="owner"):
    c = client(api, expected)
    if operation == "restore-occurrence":
        api.item["due"] = dict(date="2030-02-01", is_recurring=True)
    fp = task_fingerprint(api.item)
    common = dict(task_id="sample", expected_fingerprint=fp)
    return {
        "create": (c.create_task, dict(content="private-title")),
        "complete": (c.complete_task, common),
        "rename": (c.rename_task, dict(**common, content="private-title")),
        "restore-occurrence": (c.restore_recurring_occurrence,
                               dict(**common, expected_due="2030-02-01", occurrence_date="2030-01-01")),
        "update": (c.update_task, dict(**common, **CHANGES)),
        "label": (c.set_labels, dict(**common, add=["private-label"], remove=["old"])),
    }[operation]


@pytest.mark.parametrize("operation", WRITES)
def test_write_contract(operation, tmp_path):
    api = FakeAPI()
    write, args = prepare(api, operation)
    path = tmp_path / "receipt.json" if operation in {"update", "label"} else tmp_path / "receipt"

    def project_checks():
        return sum(method == "GET" and url == API_BASE + "/projects/private"
                   for method, url, _ in api.calls)

    strict = operation in {"update", "label"}
    assert write(**args)["write_status"] == "not_attempted"
    assert project_checks() == (1 if strict else 0)
    assert not api.posts and not audit_path("todoist").exists()
    result = write(**args, apply=True, receipt_path=path)
    assert result["verified"]
    assert project_checks() == (2 if strict else 0)
    assert write(**args, apply=True, receipt_path=path)["verified"]
    effect, endpoint, body = WRITES[operation]
    assert GUARD.operation(operation).effects == (effect,)
    assert all(method in {"GET", "POST"} for method, _, _ in api.calls)
    assert project_checks() == (2 if strict else 0)
    [(_, url, kwargs)] = api.posts
    assert url == API_BASE + endpoint
    assert kwargs["headers"]["X-Request-Id"] == result["request_id"]
    assert kwargs["params"] is None and not kwargs["allow_redirects"]
    if operation == "restore-occurrence":
        body = {"commands": [{"type": "item_update", "uuid": result["request_id"],
                              "args": {"id": "sample", "due": {"date": "2030-01-01", "is_recurring": True}}}]}
    assert kwargs["json"] == body
    if operation == "label":
        assert json.loads(path.read_text())["before"]["labels"] == ["old", "keep"]
    before, after = records()
    if operation == "label":
        for row in (before, after):
            assert all(json.dumps(name) not in json.dumps(row) for name in ("old", "keep", "private-label"))
    assert (before["phase"], after["phase"]) == ("before_write", "result")
    for row in (before, after):
        assert row["operation"] == operation and row["account"] == "owner"
        assert row["request_id"] == result["request_id"] and row["action"] == result["action"]
        assert all(secret not in json.dumps(row) for secret in (
            "private-title", "private-description", "private-label", "private-token", "Review report"))
    assert after["verified"] and after["write_status"] == "acknowledged"


@pytest.mark.parametrize("operation", WRITES)
def test_wrong_account_never_posts(operation, tmp_path):
    api = FakeAPI()
    write, args = prepare(api, operation, "OWNER")
    with pytest.raises(TodoistError, match="expected_user_id"):
        write(**args, apply=True, receipt_path=tmp_path / "receipt.json")
    assert not api.posts


@pytest.mark.parametrize("operation", ["update", "label"])
@pytest.mark.parametrize("case", ["missing_account", "shared", "unknown", "stale"])
def test_strict_preconditions(operation, case, tmp_path):
    api = FakeAPI()
    write, args = prepare(api, operation, None if case == "missing_account" else "owner")
    if case == "stale":
        api.item["priority"] = 4
    if case == "shared":
        api.project["is_shared"] = True
    if case == "unknown":
        api.project.pop("is_shared")
    with pytest.raises(TodoistError):
        write(**args, apply=True, receipt_path=tmp_path / "receipt.json")
    assert not api.posts and not audit_path("todoist").exists()


@pytest.mark.parametrize("operation,field,value", [
    ("update", "content", "other"), ("update", "due", None), ("update", "labels", []),
    ("label", "labels", ["old"]), ("label", "priority", 4),
])
def test_readback_drift(operation, field, value, tmp_path):
    api = FakeAPI()
    api.drift = {field: value}
    write, args = prepare(api, operation)
    result = write(**args, apply=True, receipt_path=tmp_path / "receipt.json")
    assert not result["verified"] and result["mismatches"] == [field]
    assert records()[-1]["result"] == "error" and not records()[-1]["verified"]


def test_audit_failure_stops_before_claim(monkeypatch, tmp_path):
    api = FakeAPI()
    monkeypatch.setenv("MEGATON_TODOIST_AUDIT_LOG", str(tmp_path))
    path = tmp_path / "receipt"
    with pytest.raises(AuditError):
        client(api).create_task(content="sample", apply=True, receipt_path=path)
    assert not path.exists() and not api.posts


@pytest.mark.parametrize("operation", ["update", "label"])
@pytest.mark.parametrize("failure", [None, 500])
def test_completion_checks_prior_edits(monkeypatch, tmp_path, operation, failure):
    api = FakeAPI()
    api.failure = failure
    write, args = prepare(api, operation)
    write(**args, apply=True, receipt_path=tmp_path / "edit.json")
    monkeypatch.setattr(todoist_completion, "_client", lambda *args: client(api))
    params = dict(token="fake", task_id="sample", receipt_path=tmp_path / "complete.json", apply=True)
    if failure:
        with pytest.raises(TodoistError, match="Unresolved metadata"):
            todoist_completion.close_task(**params)
        assert len(api.posts) == 1
    else:
        assert todoist_completion.close_task(**params)["verified"]
        assert len(api.posts) == 2


def test_legacy_warning_does_not_require_project_lookup(tmp_path):
    api = FakeAPI()
    write, args = prepare(api, "rename", None)
    for apply in (False, True):
        result = write(**args, apply=apply, receipt_path=tmp_path / "receipt")
        assert result["warnings"] == ["expected_user_id_not_set"]
    assert all("/projects/" not in url for _, url, _ in api.calls)


@pytest.mark.parametrize("code,status", [(403, "rejected"), (500, "unknown")])
def test_failure_logged_once(code, status, tmp_path):
    api = FakeAPI()
    api.failure = code
    for _ in range(2):
        result = client(api).create_task(content="sample", apply=True, receipt_path=tmp_path / "receipt")
        assert result["write_status"] == status
    assert len(api.posts) == 1
    before, after = records()
    assert after["write_status"] == status and not after["verified"] and after["result"] == "error"


def test_new_commands(monkeypatch, capsys, tmp_path):
    api = FakeAPI()
    monkeypatch.setenv("TODOIST_EXPECTED_USER_ID", "owner")
    monkeypatch.setattr(TodoistClient, "from_env", lambda expected_user_id: client(api, expected_user_id))

    def run(*args):
        assert todoist_tasks.main(list(args)) == 0
        return json.loads(capsys.readouterr().out)

    assert run("projects")["projects"] == [api.project]
    assert run("completed", "--since", "2030-01-01T00:00Z", "--until", "2030-01-02T00:00Z",
               "--project-id", "private")["tasks"] == []
    assert api.calls[-1][1] == API_BASE + "/tasks/completed/by_completion_date"
    assert api.calls[-1][2]["params"]["project_id"] == "private"
    for operation, flags in [("update", ["--description", "new"]), ("label", ["--add", "a", "--add", "b"])]:
        assert run(operation, "--task-id", "sample", "--expected-fingerprint", task_fingerprint(api.item),
                   "--apply", "--receipt", str(tmp_path / f"{operation}.json"), *flags)["verified"]
    assert api.item["labels"] == ["old", "keep", "a", "b"]
    assert api.item["description"] == "new"
