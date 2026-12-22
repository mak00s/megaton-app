"""Calendar exclusions and conditional update behaviour."""

import pytest
from googleapiclient.errors import HttpError
from httplib2 import Response

from test_calendar_events import CREATE, UPDATE, api as api


@pytest.mark.parametrize(
    "fields",
    [
        {"attendees": [{"self": True, "email": "owner"}]},
        {"recurrence": ["RRULE:FREQ=WEEKLY"]},
        {"recurringEventId": "series"},
    ],
)
def test_exclusions(api, fields):
    api.event.update(fields)
    api.invoke("update", *UPDATE, "--apply", ok=False)
    assert not api.writes and not api.log.exists()


def test_create_has_no_recurrence_option(api):
    api.invoke(
        "create", *CREATE, "--recurrence", "RRULE:FREQ=WEEKLY", "--apply", ok=False
    )
    assert not api.calls


def test_conditional_patch_rejected_after_get(api):
    respond = api.respond

    def concurrent_change(action, params):
        if action == "events.patch":
            api.event["etag"] = '"2"'
            if api.calls[-1][2]["If-Match"] != api.event["etag"]:
                raise HttpError(Response({"status": "412"}), b"")
        return respond(action, params)

    api.respond = concurrent_change
    data = api.invoke("update", *UPDATE, "--apply", ok=False)
    assert data["applied"] is False and "412" in data["next_action"]
    assert api.writes == ["events.patch"] and "summary" not in api.event
    assert api.records()[-1]["result"] == "error"
