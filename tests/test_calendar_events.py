import re
import pytest

from google_personal_fake import Fake, missing_scope
from megaton_lib import calendar_events as cli

PERIOD = ["--from", "2030-01-01T00:00:00Z", "--to", "2030-01-03T00:00:00Z"]
CREATE = [
    "--title",
    "private-title",
    "--start",
    "2030-01-01",
    "--end",
    "2030-01-02",
    "--description",
    "private-content",
    "--location",
    "private-place",
]
UPDATE = ["--event-id", "abc", "--expected-etag", '"1"', "--title", "private-title"]


class Calendar(Fake):
    def calendarList(self):
        return self.resource("calendarList", "get", "list")

    def events(self):
        return self.resource("events", "get", "list", "patch", "insert")

    def freebusy(self):
        return self.resource("freebusy", "query")

    def respond(self, action, p):
        if action == "calendarList.get":
            assert p["calendarId"] == "primary"
            return {"id": "owner"}
        if action.endswith(".list"):
            return {"items": [{}], "nextPageToken": None if p["pageToken"] else "next"}
        if action == "freebusy.query":
            return {"calendars": {"primary": {"busy": []}}}
        if action in ("events.patch", "events.insert"):
            body = p["body"].copy()
            if action == "events.patch":
                for key in ("start", "end"):
                    if key in body:
                        body[key] = {
                            field: value
                            for field, value in {**self.event.get(key, {}), **body[key]}.items()
                            if value is not None
                        }
            self.event.update(body, etag='"2"')
            self.event.update(self.corrupt)
        return self.event.copy()


@pytest.fixture
def api(monkeypatch, tmp_path, capsys):
    fake = Calendar(cli, monkeypatch, tmp_path, capsys)
    fake.event = dict(
        id="abc",
        etag='"1"',
        visibility="private",
        organizer={"self": True, "email": "owner"},
    )
    fake.corrupt = {}
    return fake


@pytest.mark.parametrize(
    "name,args,methods",
    [
        ("calendars", [], ["calendarList.list"] * 2),
        ("event", ["--event-id", "abc"], ["events.get"]),
        ("events", [*PERIOD, "--query", "word", "--limit", "2"], ["events.list"] * 2),
        ("freebusy", PERIOD, ["freebusy.query"]),
        ("create", CREATE, ["events.insert", "events.get"]),
        ("update", UPDATE, ["events.get", "events.patch", "events.get"]),
    ],
)
def test_contract(api, name, args, methods):
    write = name in ("create", "update")
    assert cli.GUARD.operation(name).effects == ((name,) if write else ())
    data = api.invoke(name, *args, *(["--apply"] if write else []))
    assert [c[0] for c in api.calls] == ["calendarList.get", *methods]
    if name == "events":
        p = api.calls[-1][1]
        assert (
            p["singleEvents"]
            and p["q"] == "word"
            and p["pageToken"] == "next"
            and p["maxResults"] == 2
        )
    if name == "freebusy":
        assert api.calls[-1][1]["body"]["items"] == [{"id": "primary"}]
    if write:
        _, p, h = api.calls[-2]
        assert p["sendUpdates"] == "none" and p["calendarId"] == "primary"
        assert set(p["body"]) <= {
            "visibility",
            "id",
            "summary",
            "description",
            "location",
            "start",
            "end",
        }
        if name == "update":
            assert "visibility" not in p["body"]
            assert h == {"If-Match": '"1"'} and p["eventId"] == "abc"
        else:
            assert p["body"]["visibility"] == "private"
            assert re.fullmatch("[a-v0-9]{32}", p["body"]["id"])
        assert data["verified"] and data["event"]["etag"] == '"2"'
        assert [r["phase"] for r in api.records()] == ["before_write", "result"]
        assert "private-" not in api.log.read_text()


@pytest.mark.parametrize("name,args", [("create", CREATE), ("update", UPDATE)])
@pytest.mark.parametrize("case", ["preview", "account", "audit", "timeout", "readback"])
def test_guard(api, name, args, case, monkeypatch):
    if case == "account":
        api.expected = "other"
    if case == "audit":
        monkeypatch.setenv("MEGATON_CALENDAR_AUDIT_LOG", " ")
    if case == "timeout":
        api.fail = True
    if case == "readback":
        api.corrupt = {"summary": "wrong"}
    data = api.invoke(
        name, *args, *([] if case == "preview" else ["--apply"]), ok=case == "preview"
    )
    if case in ("timeout", "readback"):
        assert len(api.writes) == 1 and not data["verified"] and data["event_id"]
        assert "不明" in data["next_action"] and api.records()[-1]["result"] == "error"
        assert "private-" not in api.log.read_text()
    else:
        assert not api.writes and not api.log.exists()


@pytest.mark.parametrize(
    "change",
    [
        {"etag": "stale"},
        {"organizer": {"self": False}},
        {"attendees": [{"email": "other"}]},
        {"attendeesOmitted": True},
        {"organizer": {}},
    ],
)
def test_reject(api, change):
    api.event.update(change)
    api.invoke("update", *UPDATE, "--apply", ok=False)
    assert not api.writes


@pytest.mark.parametrize(("previous", "new", "cleared"), [
    ("date", "dateTime", {"date": None}),
    ("dateTime", "date", {"dateTime": None, "timeZone": None}),
    ("dateTime", "dateTime", {}),
])
def test_patch_time_representation(api, previous, new, cleared):
    def times(field, day):
        return [
            f"2030-01-{date:02}" + ("T09:00:00+01:00" if field == "dateTime" else "")
            for date in (day, day + 1)
        ]

    previous_values = times(previous, 1)
    new_values = times(new, 3)
    zone = {"timeZone": "Europe/Paris"} if previous == "dateTime" else {}
    for key, value in zip(("start", "end"), previous_values, strict=True):
        api.event[key] = {previous: value, **zone}

    data = api.invoke("update", *UPDATE, "--start", new_values[0], "--end", new_values[1], "--apply")
    _, params, headers = next(call for call in api.calls if call[0] == "events.patch")
    assert headers == {"If-Match": '"1"'}
    assert params["sendUpdates"] == "none"
    for key, value in zip(("start", "end"), new_values, strict=True):
        assert params["body"][key] == {new: value, **cleared}
        assert data["event"][key] == ({new: value, **zone} if previous == new else {new: value})
    assert data["verified"]


def test_patch_rejects_readback_with_stale_time_representation(api):
    api.event["start"] = {"date": "2030-01-01"}
    api.event["end"] = {"date": "2030-01-02"}
    api.corrupt = {"start": {"date": "2030-01-01", "dateTime": "2030-01-03T09:00:00+01:00"}}
    data = api.invoke(
        "update", *UPDATE, "--start", "2030-01-03T09:00:00+01:00",
        "--end", "2030-01-03T10:00:00+01:00", "--apply", ok=False,
    )
    assert data["errors"] == ["ReadbackFailed"]
    assert api.writes == ["events.patch"]


def test_timed(api):
    api.corrupt = {"start": {"dateTime": "2030-01-01T00:00:00Z"}}
    api.invoke(
        "create",
        "--title",
        "Focus",
        "--start",
        "2030-01-01T01:00:00+01:00",
        "--end",
        "2030-01-01T02:00:00+01:00",
        "--apply",
    )


@pytest.mark.parametrize("home_mode", ["default", "environment", "explicit"])
def test_scopes(monkeypatch, tmp_path, capsys, home_mode):
    missing_scope(cli, monkeypatch, tmp_path, capsys, ["create", *CREATE, "--apply"], home_mode)


def test_minimal_grants(api):
    prefix = cli.common.PREFIX
    api.grants = {prefix + "calendar.events.owned"}
    data = api.invoke("create", *CREATE, "--apply", ok=False)
    assert not api.calls and "calendar.calendarlist.readonly" in data["next_action"]
    api.grants.add(prefix + "calendar.calendarlist.readonly")
    api.invoke("create", *CREATE, "--apply")
    api.grants = {prefix + "calendar.readonly"}
    api.invoke("freebusy", *PERIOD)
    api.invoke("event", "--event-id", "abc")
    api.invoke("update", *UPDATE, "--apply", ok=False)
    assert api.writes == ["events.insert"]


def test_unwritable_log(api):
    api.log.parent.mkdir(mode=0o700)
    api.log.mkdir()
    data = api.invoke("update", *UPDATE, "--apply", ok=False)
    assert data["errors"] == ["AuditError"] and not api.writes


@pytest.mark.parametrize(
    "field",
    ["--attendees", "--calendar-id", "--send-updates", "--conference-data", "--app"],
)
def test_no_unsafe_options(api, field):
    api.invoke("create", *CREATE, field, "value", ok=False)
    assert not api.calls


@pytest.mark.parametrize(
    "change",
    [{"attendees": [{"self": False}]}, {"organizer": {"self": True, "email": "other"}}],
)
def test_unsafe_readback(api, change):
    api.corrupt = change
    data = api.invoke("create", *CREATE, "--apply", ok=False)
    assert data["errors"] == ["ReadbackFailed"] and len(api.writes) == 1
