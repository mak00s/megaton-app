"""Narrow task handoff adapter; no scheduling policy or automatic completion hooks."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import re
import tempfile
from uuid import uuid4

import requests

from .audit_log import AuditError, write_audit
from .service_guard import (
    NO_READBACK, AccountMismatchError, Operation, ServiceGuard, WriteOutcomeUnknown,
)

OPERATIONS = (
    *(Operation(name, "read") for name in ("list", "get", "verify", "projects", "completed")),
    Operation("create", "write", ("create",)),
    *(Operation(name, "write", ("update",))
      for name in ("complete", "rename", "restore-occurrence", "update")),
    Operation("label", "write", ("label",)),
)
GUARD = ServiceGuard("todoist", OPERATIONS)
RECEIPT_ACTIONS = frozenset(op.name.replace("-", "_") for op in OPERATIONS if op.kind == "write")

API_BASE = "https://api.todoist.com/api/v1"
SCHEMA_VERSION = "todoist-task/v1"
# The completed-history endpoint accepts ranges of up to three months.
MAX_COMPLETED_WINDOW = timedelta(days=89)


class TodoistError(ValueError):
    """Safe-to-display input, API or receipt error (never an API response body)."""


class TodoistAuthError(TodoistError):
    """OAuth credentials cannot be used safely."""


class TodoistRefreshNotSent(TodoistAuthError):
    """The refresh never reached Todoist and the original grant is still usable."""


class TodoistAuditError(TodoistError, AuditError):
    """The pre-write audit failed before any POST."""


class TodoistHTTPError(TodoistError):
    """HTTP status only; never retain response bodies or credential headers."""

    def __init__(self, status: int):
        self.status = status
        super().__init__(f"Todoist HTTP {status}; no automatic retry or fallback.")


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timezone is required.")
    return parsed.astimezone(timezone.utc)


def _id(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise TodoistError("Use an explicit Todoist ID, not a URL.")
    return value


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=True).encode()).hexdigest()


def task_fingerprint(task: dict) -> str:
    """Detect content/state edits; not an atomic lock against other Todoist clients."""
    return _digest({key: task.get(key) for key in (
        "id", "content", "description", "project_id", "parent_id", "labels", "priority", "due", "checked",
    )})


def find_unique_task(tasks: list[dict], *, content_prefix: str) -> dict | None:
    """Match a consumer prefix at a word/colon boundary; reject ambiguity."""
    if not content_prefix:
        raise TodoistError("A nonempty task prefix is required.")
    matches = []
    for task in tasks:
        content = task.get("content", "")
        if content.startswith(content_prefix):
            rest = content[len(content_prefix):]
            if not rest or rest[0] == ":" or rest[0].isspace():
                matches.append(task)
    if len(matches) > 1:
        raise TodoistError("Multiple matching tasks; select an explicit task ID.")
    return matches[0] if matches else None


def _save(path: Path, value: dict, *, exclusive: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".todoist-", delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        if exclusive:
            os.link(temporary, path)
        else:
            os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _load_receipt(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        if (value["schema_version"] != SCHEMA_VERSION
                or value["action"] not in RECEIPT_ACTIONS
                or not isinstance(value["intent_digest"], str)
                or not isinstance(value["account_id"], str)
                or not isinstance(value["request_id"], str)
                or value["write_status"] not in {"unknown", "acknowledged", "rejected"}
                or not isinstance(value["payload"], dict)):
            raise ValueError
        if value["intent_digest"] != _digest({
            "account_id": value["account_id"], "action": value["action"], "payload": value["payload"],
        }):
            raise ValueError
        if value["task_id"] is not None:
            _id(value["task_id"])
        if value["write_status"] == "acknowledged":
            TodoistClient._validate_task(value["expected"], value["task_id"])
        if value["action"] in {"complete", "update", "label"} and value["task_id"] != value["payload"].get("task_id"):
            raise ValueError
        if value["action"] == "complete":
            window = value["completion_window"]
            since, until = _timestamp(window["since"]), _timestamp(window["until"])
            if not timedelta(0) < until - since <= timedelta(days=1):
                raise ValueError
            _id(window["project_id"])
            if (not since <= _timestamp(value["write_started_at"]) < until
                    or window["project_id"] != value["before"]["project_id"]):
                raise ValueError
        if value["write_status"] == "rejected" and value["rejection_http_status"] not in {400, 401, 403, 404, 429}:
            raise ValueError
    except (ValueError, TypeError, KeyError, AttributeError, OSError):
        raise TodoistError("Invalid or unreadable Todoist receipt; inspect it before proceeding.") from None
    return value


class TodoistClient:
    """Caller-selected tasks only. Writes default to preview and never retry.

    Pass a personal API token or use from_token_file or from_env. No token discovery,
    browser/connector fallback, or workflow-success-to-task-completion inference.
    """

    def __init__(self, token: str, *, timeout: float = 15.0, session=None,
                 expected_user_id: str | None = None):
        if not isinstance(token, str) or not token.strip():
            raise TodoistError("Set TODOIST_TOKEN explicitly.")
        if timeout <= 0:
            raise TodoistError("timeout must be positive.")
        self._token = token.strip()
        self._token_file = None
        self._session = session if session is not None else requests.Session()
        self._timeout = timeout
        self._expected_user_id = _id(expected_user_id) if expected_user_id is not None else None

    @classmethod
    def from_env(cls, **kwargs):
        if "TODOIST_TOKEN_FILE" in os.environ:
            return cls.from_token_file(os.environ["TODOIST_TOKEN_FILE"], **kwargs)
        return cls(os.environ.get("TODOIST_TOKEN", ""), **kwargs)

    @classmethod
    def from_token_file(cls, path, *, clock=None, refresh_margin=timedelta(minutes=5), **kwargs):
        from .todoist_oauth import TokenFile

        if "TODOIST_TOKEN" in os.environ or "token" in kwargs:
            raise TodoistAuthError("Choose either TODOIST_TOKEN or TODOIST_TOKEN_FILE.")
        source = TokenFile(path, clock=clock, refresh_margin=refresh_margin)
        client = cls(source.load_access(), **kwargs)
        client._token_file = source
        return client

    def _access_token(self):
        return self._token_file.access(self._timeout) if self._token_file else self._token

    def _request(self, method: str, path: str, *, params=None, payload=None, request_id=None, write_access=None):
        def send(access):
            headers = {"Authorization": f"Bearer {access}"}
            if request_id:
                headers["X-Request-Id"] = request_id
            try:
                return self._session.request(
                    method, API_BASE + path, headers=headers, params=params, json=payload,
                    timeout=self._timeout, allow_redirects=False,
                )
            except requests.RequestException:
                raise TodoistError("Todoist request failed; no automatic retry or fallback.") from None

        source = self._token_file
        access = write_access if method == "POST" else self._access_token()
        if not access:
            raise TodoistAuthError("Missing prepared Todoist credentials.")
        response = send(access)
        if source and method == "GET" and response.status_code == 401:
            try:
                error = response.json()
            except ValueError:
                error = None
            if isinstance(error, dict) and error.get("error_code") == 477:
                replacement = source.access(self._timeout, rejected=access)
                if replacement is not None:
                    response = send(replacement)
        if response.status_code not in (200, 201, 204):
            raise TodoistHTTPError(response.status_code)
        if response.status_code == 204:
            return None
        try:
            return response.json()
        except ValueError:
            raise TodoistError("Invalid Todoist JSON response.") from None

    def account(self) -> dict:
        user = self._request("GET", "/user")
        if not isinstance(user, dict) or not isinstance(user.get("id"), (str, int)):
            raise TodoistError("Todoist account identity is missing.")
        account_id = _id(str(user["id"]))
        if self._expected_user_id is not None:
            try:
                GUARD.check_account(self._expected_user_id, account_id)
            except AccountMismatchError:
                raise TodoistError("Todoist account does not match expected_user_id.") from None
            # Opaque Todoist IDs also require exact case.
            if account_id != self._expected_user_id:
                raise TodoistError("Todoist account does not match expected_user_id.")
        return {"id": account_id}

    @staticmethod
    def _shared(project):
        flags = [project[k] for k in ("is_shared", "shared") if k in project]
        if not flags or any(type(flag) is not bool or flag != flags[0] for flag in flags):
            raise TodoistError("Cannot confirm Todoist project sharing state.")
        return flags[0]

    def list_projects(self) -> list[dict]:
        self.account()
        projects = []
        for project in self._pages("/projects", "results", {}):
            if not isinstance(project, dict) or not isinstance(project.get("name"), str):
                raise TodoistError("Invalid Todoist project.")
            inbox = project.get("is_inbox_project", project.get("inbox_project"))
            if not isinstance(inbox, bool):
                raise TodoistError("Missing Todoist project inbox state.")
            projects.append({"id": _id(project.get("id")), "name": project["name"],
                             "is_shared": self._shared(project), "is_inbox_project": inbox})
        return projects

    def list_tasks(self, *, label: str | None = None, project_id: str | None = None) -> list[dict]:
        self.account()
        params = {}
        if label is not None:
            params["label"] = label
        if project_id is not None:
            params["project_id"] = _id(project_id)
        return self._list_tasks("/tasks", "results", params)

    def list_completed_tasks(self, *, since: datetime, until: datetime,
                             project_id: str | None = None) -> list[dict]:
        """Read completed-task history by completion time; never writes.

        Membership in this history with ``completed_at`` inside ``[since, until)``
        is the completion evidence. The active-task endpoints cannot return
        completed tasks, so a missing active task alone proves nothing.
        """
        for value in (since, until):
            if not isinstance(value, datetime) or value.tzinfo is None:
                raise TodoistError("since/until must be timezone-aware datetimes.")
        since_utc, until_utc = since.astimezone(timezone.utc), until.astimezone(timezone.utc)
        if not timedelta(0) < until_utc - since_utc <= MAX_COMPLETED_WINDOW:
            raise TodoistError("Completed-task window must be positive and at most 89 days.")
        self.account()
        params = {"since": since_utc.isoformat(), "until": until_utc.isoformat()}
        if project_id is not None:
            params["project_id"] = _id(project_id)
        tasks = self._list_tasks("/tasks/completed/by_completion_date", "items", params)
        for task in tasks:
            try:
                completed_at = _timestamp(task["completed_at"])
            except (KeyError, TypeError, ValueError, AttributeError):
                raise TodoistError("Completed task has no valid completed_at.") from None
            if not since_utc <= completed_at < until_utc:
                raise TodoistError("Completed task lies outside the requested window.")
        return tasks

    def _list_tasks(self, path: str, key: str, params: dict) -> list[dict]:
        tasks = []
        for task in self._pages(path, key, params):
            self._validate_task(task)
            tasks.append(task)
        return tasks

    def _personal_label_names(self) -> set[str]:
        names = set()
        for label in self._pages("/labels", "results", {}):
            if not isinstance(label, dict) or not isinstance(label.get("name"), str):
                raise TodoistError("Cannot confirm personal Todoist labels.")
            if label.get("is_deleted", False) is False:
                names.add(label["name"])
        return names

    def _pages(self, path, key, params):
        seen = set()
        while True:
            response = self._request("GET", path, params=params.copy())
            if not isinstance(response, dict) or not isinstance(response.get(key), list):
                raise TodoistError("Invalid Todoist task listing.")
            yield from response[key]
            cursor = response.get("next_cursor")
            if not cursor:
                return
            if not isinstance(cursor, str) or cursor in seen:
                raise TodoistError("Invalid/repeated Todoist cursor; incomplete listing.")
            seen.add(cursor)
            params["cursor"] = cursor

    @staticmethod
    def _validate_task(task, task_id=None):
        if (not isinstance(task, dict) or not isinstance(task.get("id"), str)
                or not isinstance(task.get("content"), str)
                or not isinstance(task.get("checked"), bool) or task.get("is_deleted") is not False):
            raise TodoistError("Todoist task ID/content/completion state is missing.")
        _id(task["id"])
        if task_id is not None and task["id"] != task_id:
            raise TodoistError("Todoist returned a different task ID.")

    def get_task(self, task_id: str) -> dict:
        """Fetch task state; completed tasks may return either 404 or checked=true.

        Neither response alone is sufficient for receipt completion verification.
        """
        _id(task_id)
        self.account()
        task = self._request("GET", f"/tasks/{task_id}")
        self._validate_task(task, task_id)
        return task

    def create_task(self, *, content: str, description: str = "", priority: int | None = None,
                    due_string: str | None = None, labels: list[str] | None = None,
                    project_id: str | None = None, parent_id: str | None = None,
                    apply: bool = False, receipt_path: str | Path | None = None) -> dict:
        if not isinstance(content, str) or not content.strip() or not isinstance(description, str):
            raise TodoistError("A nonempty content string and a description string are required.")
        if priority is not None and (type(priority) is not int or priority not in (1, 2, 3, 4)):
            raise TodoistError("priority must be a native API integer from 1 to 4.")
        if labels is not None and (not isinstance(labels, list) or any(
            not isinstance(label, str) or not label.strip() for label in labels
        )):
            raise TodoistError("labels must be a list of nonempty strings.")
        payload = {"content": content, "description": description,
                   "labels": list(dict.fromkeys(labels or []))}
        if priority is not None:
            payload["priority"] = priority
        if due_string is not None:
            if not isinstance(due_string, str) or not due_string.strip():
                raise TodoistError("due_string must be nonempty when specified.")
            payload["due_string"] = due_string
        for key, value in (("project_id", project_id), ("parent_id", parent_id)):
            if value is not None:
                payload[key] = _id(value)
        return self._write("create", payload, apply=apply, receipt_path=receipt_path)

    def complete_task(self, task_id: str, *, expected_fingerprint: str | None = None,
                      expected_occurrence: str | None = None,
                      apply: bool = False, receipt_path: str | Path | None = None) -> dict:
        """Complete one reviewed task/occurrence. Never advance an unspecified recurrence."""
        payload = {"task_id": _id(task_id), "expected_fingerprint": expected_fingerprint}
        if expected_occurrence is not None:
            payload["expected_occurrence"] = expected_occurrence
        return self._write("complete", payload, apply=apply, receipt_path=receipt_path)

    def restore_recurring_occurrence(self, task_id: str, *, expected_due: str,
                                     occurrence_date: str, expected_fingerprint: str,
                                     apply: bool = False,
                                     receipt_path: str | Path | None = None) -> dict:
        """Restore one explicitly approved date-only occurrence, preserving its rule."""
        try:
            if date.fromisoformat(occurrence_date) >= date.fromisoformat(expected_due):
                raise ValueError
        except (TypeError, ValueError):
            raise TodoistError("Restore requires an earlier YYYY-MM-DD occurrence and expected due date.") from None
        if not expected_fingerprint:
            raise TodoistError("Restore requires a reviewed fingerprint.")
        return self._write('restore_occurrence', {
            'task_id': _id(task_id), 'expected_due': expected_due,
            'occurrence_date': occurrence_date, 'expected_fingerprint': expected_fingerprint,
        }, apply=apply, receipt_path=receipt_path)

    def rename_task(self, task_id: str, *, content: str, expected_fingerprint: str,
                    apply: bool = False, receipt_path: str | Path | None = None) -> dict:
        """Rename one reviewed task; preserve its schedule and other fields."""
        if not isinstance(content, str) or not content.strip() or not expected_fingerprint:
            raise TodoistError('Rename requires nonempty content and a reviewed fingerprint.')
        return self._write('rename', {'task_id': _id(task_id), 'content': content,
                           'expected_fingerprint': expected_fingerprint},
                           apply=apply, receipt_path=receipt_path)

    def update_task(self, task_id: str, *, expected_fingerprint: str, content=None,
                    description=None, priority=None, due_string=None, apply=False, receipt_path=None) -> dict:
        fields = dict(content=content, description=description, priority=priority, due_string=due_string)
        changes = {key: value for key, value in fields.items() if value is not None}
        if not expected_fingerprint or not changes:
            raise TodoistError("Update requires a reviewed fingerprint and at least one field.")
        for key in ("content", "description", "due_string"):
            if key in changes and (not isinstance(changes[key], str)
                                   or (key != "description" and not changes[key].strip())):
                raise TodoistError("Invalid task text or due string.")
        if priority is not None and (type(priority) is not int or priority not in (1, 2, 3, 4)):
            raise TodoistError("priority must be a native API integer from 1 to 4.")
        return self._write("update", dict(task_id=_id(task_id), expected_fingerprint=expected_fingerprint,
                                          **changes), apply=apply, receipt_path=receipt_path)

    def set_labels(self, task_id: str, *, expected_fingerprint: str, add=(), remove=(),
                   apply=False, receipt_path=None) -> dict:
        if isinstance(add, str) or isinstance(remove, str):
            raise TodoistError("Pass collections of label names.")
        add, remove = list(add), list(remove)
        if (not expected_fingerprint or not (add or remove)
                or any(not isinstance(name, str) or not name.strip() for name in add + remove)
                or set(add).intersection(remove)):
            raise TodoistError("Label requires a reviewed fingerprint and distinct label changes.")
        return self._write("label", dict(task_id=_id(task_id), expected_fingerprint=expected_fingerprint,
                                         add=add, remove=remove), apply=apply, receipt_path=receipt_path)

    def _write(self, action, payload, *, apply, receipt_path):
        operation = action.replace("_", "-")
        if not GUARD.is_write(operation):
            raise TodoistError("Expected a Todoist write operation.")
        strict = action in {"update", "label"}
        if strict and apply and not self._expected_user_id:
            raise TodoistError("Applying update or label requires expected_user_id.")
        account_id = self.account()["id"]
        intent = _digest({"account_id": account_id, "action": action, "payload": payload})
        path = Path(receipt_path).expanduser() if receipt_path is not None else None
        if strict and path is not None and path.suffix != ".json":
            raise TodoistError("Update and label require a Receipt filename ending in .json.")
        if path is not None and path.exists():
            receipt = _load_receipt(path)
            if receipt["intent_digest"] != intent or receipt["account_id"] != account_id:
                raise TodoistError("Receipt belongs to a different operation; inspect it, do not overwrite.")
            return self.verify_receipt(path)
        before = None
        if action != "create":
            before = self.get_task(payload["task_id"])
            if before["checked"]:
                raise TodoistError("Task is already completed; verify its existing receipt instead. No write attempted.")
            _id(before.get("project_id"))
            if action == "complete":
                assigned_by = before.get("assigned_by_uid")
                if assigned_by not in (None, "") and str(assigned_by) != account_id:
                    raise TodoistError("Cannot complete a task assigned by another user.")
            if action == "update" and "due_string" in payload and (before.get("due") or {}).get("is_recurring"):
                raise TodoistError("Cannot change the due date of a recurring task.")
            if action == 'restore_occurrence':
                due = before.get('due') or {}
                if (not due.get('is_recurring') or due.get('date') != payload['expected_due']
                        or due.get('timezone') is not None):
                    raise TodoistError('Restore requires the exact reviewed date-only recurring task.')
            elif action == "complete" and (before.get("due") or {}).get("is_recurring"):
                due = before["due"]
                occurrence = payload.get("expected_occurrence")
                count = before.get("completed_count")
                if (not occurrence or occurrence != due.get("date")
                        or not payload.get("expected_fingerprint")):
                    raise TodoistError("Recurring tasks require the reviewed fingerprint and exact expected_occurrence date.")
                try:
                    datetime.fromisoformat(occurrence.replace('Z', '+00:00'))
                except (TypeError, ValueError):
                    raise TodoistError("Invalid recurring occurrence date.") from None
                if type(count) is not int or count < 0:
                    raise TodoistError("Recurring task requires a valid completed_count for readback.")
            elif payload.get("expected_occurrence") is not None:
                raise TodoistError("expected_occurrence is only for recurring tasks.")
            if payload["expected_fingerprint"] is not None and task_fingerprint(before) != payload["expected_fingerprint"]:
                raise TodoistError("Task changed since review; get and review it again.")
            if action == "complete" and any(
                task.get("parent_id") == before["id"]
                for task in self.list_tasks(project_id=before.get("project_id"))
            ):
                raise TodoistError("Task has active subtasks; complete them explicitly before the parent.")
        receipt = {"schema_version": SCHEMA_VERSION, "action": action, "account_id": account_id,
                   "intent_digest": intent, "request_id": str(uuid4()), "payload": payload,
                   "before": before, "write_status": "not_attempted", "task_id": payload.get("task_id"),
                   "expected": None, "write_started_at": None, "write_finished_at": None}
        if action == "complete":
            started = datetime.now(timezone.utc)
            receipt["completion_window"] = {
                "since": (started - timedelta(minutes=5)).isoformat(),
                "until": (started + timedelta(minutes=5)).isoformat(),
                "project_id": before["project_id"],
            }

        def preview():
            return {**self._result(receipt), "preview": payload,
                    "expected_fingerprint": task_fingerprint(before) if before else None,
                    "next_step": "Review preview; use apply=True and a durable private receipt_path to write."}

        if apply and path is None:
            raise TodoistError("apply requires a durable receipt_path; never delete an unknown receipt to retry.")
        if strict:
            project = self._request("GET", f"/projects/{before['project_id']}")
            if (not isinstance(project, dict) or project.get("id") != before["project_id"]
                    or self._shared(project)):
                raise TodoistError("Update and label require a confirmed private project.")
        if action == "label":
            labels = before.get("labels")
            if not isinstance(labels, list) or any(not isinstance(name, str) for name in labels):
                raise TodoistError("Cannot confirm existing task labels.")
            if set(payload["remove"]).difference(labels):
                raise TodoistError("Cannot remove a label that is not on the task.")
            if payload["add"] and set(payload["add"]) - self._personal_label_names():
                raise TodoistError("Create all requested personal labels in Todoist before adding them.")

        def details(verified=False):
            project = before or receipt["expected"] or payload
            return dict(action=action, request_id=receipt["request_id"], task_id=receipt["task_id"],
                        project_id=project.get("project_id"), write_status=receipt["write_status"],
                        verified=verified)

        # Resolve credentials before the guard records an attempt or claims a Receipt.
        # Keep them local to this operation, outside the Receipt and audit details.
        try:
            write_access = self._access_token() if apply else None
        except TodoistAuthError as exc:
            raise type(exc)(f"No task POST was made. {exc}") from None

        def write():
            # Audit first so an unavailable log cannot strand an unattempted Receipt.
            receipt["write_status"] = "unknown"
            receipt["write_started_at"] = datetime.now(timezone.utc).isoformat()
            _save(path, receipt, exclusive=True)
            verified = False
            try:
                result = self._post_and_verify(path, receipt, write_access)
                verified = result["verified"]
                return result
            finally:
                write_audit("todoist", operation=operation, account=account_id, apply=True,
                            phase="result", ok=verified, count=int(verified), details=details(verified))

        try:
            result = GUARD.run_write(operation, account=account_id, apply=apply, preview=preview,
                                     write=write, readback=NO_READBACK, details=details(), record_result=False)
        except AuditError as exc:
            raise TodoistAuditError(f"{exc}. No POST was made.") from None
        except WriteOutcomeUnknown as exc:
            # Transport outcomes are handled in _post_and_verify. Preserve local I/O errors.
            raise exc.original from None
        if not self._expected_user_id:
            result["warnings"] = ["expected_user_id_not_set"]
        return result

    def _post_and_verify(self, path, receipt, write_access):
        def post(endpoint, body):
            return self._request("POST", endpoint, payload=body, request_id=receipt["request_id"],
                                 write_access=write_access)

        action, payload, before = receipt["action"], receipt["payload"], receipt["before"]
        try:
            if action in {"rename", "update", "label"}:
                if action == "label":
                    names = dict.fromkeys(before["labels"] + payload["add"])
                    changes = {"labels": [name for name in names if name not in payload["remove"]]}
                else:
                    changes = {key: payload[key] for key in ("content", "description", "priority", "due_string")
                               if key in payload}
                response = post(f"/tasks/{payload['task_id']}", changes)
                self._validate_task(response, payload["task_id"])
                receipt["expected"] = {**before, **{k: v for k, v in changes.items() if k != "due_string"}}
                if "due_string" in changes:
                    receipt["expected"]["due"] = response.get("due")
            elif action == 'restore_occurrence':
                expected = {**before, 'due': {**before['due'], 'date': payload['occurrence_date']}}
                response = post('/sync', {'commands': [{
                    'type': 'item_update', 'uuid': receipt['request_id'],
                    'args': {'id': payload['task_id'], 'due': expected['due']},
                }]})
                if (response.get('sync_status') or {}).get(receipt['request_id']) != 'ok':
                    raise TodoistError('Occurrence restore not acknowledged; inspect Receipt, do not repeat.')
                receipt['expected'] = expected
            else:
                response = post("/tasks" if action == "create" else f"/tasks/{payload['task_id']}/close",
                                payload if action == "create" else None)
            if action == "create":
                self._validate_task(response)
                receipt.update(task_id=response["id"], expected=response)
            elif action == 'complete':
                receipt["expected"] = {**before, "checked": True}
                receipt["completion_window"]["until"] = (
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).isoformat()
            receipt["write_status"] = "acknowledged"
            receipt["write_finished_at"] = datetime.now(timezone.utc).isoformat()
        except TodoistAuthError:
            raise
        except TodoistHTTPError as exc:
            if exc.status in {400, 401, 403, 404, 429}:
                receipt.update(write_status="rejected", rejection_http_status=exc.status,
                               write_finished_at=datetime.now(timezone.utc).isoformat())
                _save(path, receipt)
            return self._result(receipt)
        except Exception:
            # No exception text: HTTP bodies and transport errors can contain secrets.
            return self._result(receipt)
        _save(path, receipt)
        try:
            return self.verify_receipt(path)
        except TodoistRefreshNotSent:
            raise TodoistRefreshNotSent(
                "Todoist acknowledged the task write. No refresh request was sent during readback. "
                "Do not repeat the write. Run verify later with the existing Receipt. "
                "No reauthorization required."
            ) from None
        except TodoistAuthError:
            raise
        except TodoistError:
            return self._result(receipt, mismatches=["readback_failed"])

    @staticmethod
    def _result(receipt, *, verified=False, mismatches=None):
        status = receipt["write_status"]
        return {"schema_version": SCHEMA_VERSION, "action": receipt["action"],
                "account_id": receipt["account_id"], "request_id": receipt["request_id"],
                "task_id": receipt["task_id"], "task_url": (
                    f"https://app.todoist.com/app/task/{receipt['task_id']}" if receipt["task_id"] else ""),
                "ok": verified or status == "not_attempted", "verified": verified,
                "write_status": status, "mismatches": mismatches or [],
                "rejection_http_status": receipt.get("rejection_http_status"),
                "next_step": "No further write needed." if verified else (
                    "Write rejected. Correct input/authorization or wait for rate limits; review and use a new receipt to retry. Keep this receipt."
                    if status == "rejected" else
                    "Inspect Todoist and this receipt; do not automatically repeat the write.")}

    def _verify_completion(self, receipt: dict) -> dict:
        if (receipt["before"].get("due") or {}).get("is_recurring"):
            return self._verify_recurring_completion(receipt)
        # History records survive reopening; absence from active tasks is also required.
        try:
            current = self.get_task(receipt["task_id"])
        except TodoistHTTPError as exc:
            if exc.status != 404:
                raise
        else:
            if not current["checked"]:
                return self._result(receipt, mismatches=["task_still_active"])
        window = receipt["completion_window"]
        tasks = self._list_tasks("/tasks/completed/by_completion_date", "items", window.copy())
        matches = [task for task in tasks if task["id"] == receipt["task_id"]]
        if len(matches) != 1:
            return self._result(receipt, mismatches=["completion_record_missing_or_ambiguous"])
        observed, expected = matches[0], receipt["expected"]
        keys = ("content", "description", "project_id", "parent_id", "labels", "priority", "due")
        mismatches = [key for key in keys if observed.get(key) != expected.get(key)]
        try:
            completed_at = _timestamp(observed["completed_at"])
            if not _timestamp(window["since"]) <= completed_at < _timestamp(window["until"]):
                mismatches.append("completed_at_outside_window")
        except (KeyError, ValueError, TypeError, AttributeError):
            mismatches.append("completed_at_invalid")
        return self._result(receipt, verified=not mismatches, mismatches=mismatches)

    def _verify_recurring_completion(self, receipt: dict) -> dict:
        before = receipt["before"]
        occurrence = receipt["payload"].get("expected_occurrence")
        if not occurrence or occurrence != (before.get("due") or {}).get("date"):
            return self._result(receipt, mismatches=["occurrence_binding_missing"])
        current = self.get_task(receipt["task_id"])
        # A later title/label edit must not erase a completed occurrence. Identity,
        # recurrence, due progression and server completion count are the proof.
        mismatches = [key for key in ("project_id", "parent_id")
                      if current.get(key) != before.get(key)]
        due = current.get("due") or {}
        old_due = before["due"]
        if current["checked"] or not due.get("is_recurring"):
            mismatches.append("recurrence_not_active")
        if any(due.get(k) != old_due.get(k) for k in ("string", "timezone", "lang")):
            mismatches.append("recurrence_changed")
        try:
            # Date-only and timed recurrences must keep the same date representation.
            previous = datetime.fromisoformat(occurrence.replace('Z', '+00:00'))
            following = datetime.fromisoformat(due["date"].replace('Z', '+00:00'))
            if following <= previous:
                mismatches.append("occurrence_not_advanced")
        except (KeyError, TypeError, ValueError, AttributeError):
            mismatches.append("occurrence_date_invalid")
        old_count, new_count = before.get("completed_count"), current.get("completed_count")
        if (type(old_count) is not int or type(new_count) is not int
                or old_count < 0 or new_count <= old_count):
            mismatches.append("completion_count_not_advanced")
        # A due-date edit alone is not completion evidence. Both progression and
        # the server's cumulative occurrence completion count must advance.
        return self._result(receipt, verified=not mismatches, mismatches=mismatches)

    def verify_receipt(self, receipt_path: str | Path) -> dict:
        """Read back known IDs only; a 404 is never proof of completion. No POSTs."""
        path = Path(receipt_path).expanduser()
        receipt = _load_receipt(path)
        if self.account()["id"] != receipt["account_id"]:
            raise TodoistError("Receipt belongs to a different Todoist account.")
        if receipt.get("write_status") != "acknowledged" or not receipt.get("expected"):
            return self._result(receipt)
        try:
            if receipt["action"] == "complete":
                return self._record_verification(path, receipt, self._verify_completion(receipt))
            observed = self.get_task(receipt["task_id"])
        except TodoistAuthError:
            raise
        except TodoistError:
            return self._result(receipt, mismatches=["readback_failed"])
        expected = receipt["expected"]
        keys = ("content", "description", "project_id", "parent_id", "labels", "priority", "due", "checked")
        mismatches = []
        for key in keys:
            value = observed.get(key)
            if key == "due" and receipt["action"] == "update" and "due_string" in receipt["payload"]:
                due = expected.get(key)
                if (not isinstance(due, dict) or not due.get("date")
                        or due.get("is_recurring", False) is not False or value != due):
                    mismatches.append(key)
            elif key == "labels" and receipt["action"] == "label":
                if (not isinstance(value, list) or not all(isinstance(x, str) for x in value)
                        or sorted(value) != sorted(expected[key])):
                    mismatches.append(key)
            elif value != expected.get(key):
                mismatches.append(key)
        if (receipt['action'] in {'restore_occurrence', 'rename', 'update', 'label'}
                and observed.get('completed_count') != expected.get('completed_count')):
            mismatches.append('completed_count')
        if receipt["action"] == "create":
            for key, value in receipt["payload"].items():
                if key == "due_string":
                    if not observed.get("due"):
                        mismatches.append("due")
                elif key == "labels":
                    if set(value) != set(observed.get(key, [])):
                        mismatches.append(key)
                elif observed.get(key) != value:
                    mismatches.append(key)
            if observed["checked"]:
                mismatches.append("checked")
        return self._record_verification(path, receipt, self._result(
            receipt, verified=not mismatches, mismatches=sorted(set(mismatches))))

    @staticmethod
    def _record_verification(path: Path, receipt: dict, result: dict) -> dict:
        # Preserve proof that a transition was verified before later legitimate
        # edits or recurring completions changed its observed state.
        if result['verified'] and not receipt.get('verified_at'):
            receipt['verified_at'] = datetime.now(timezone.utc).isoformat()
            _save(path, receipt)
        return result
