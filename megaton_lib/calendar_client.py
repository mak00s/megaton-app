"""Google Calendar v3 operations for a single checked user."""

from datetime import date, datetime
from uuid import uuid4

from .google_personal import InputError, pages
from .service_guard import WriteOutcomeUnknown

_LIST = (
    "calendar.calendarlist.readonly",
    "calendar.readonly",
    "calendar.calendarlist",
    "calendar",
)
_WRITE = ("calendar.events.owned", "calendar.events", "calendar")
_READ = (
    "calendar.events.owned.readonly",
    "calendar.events.readonly",
    "calendar.readonly",
    *_WRITE,
)
SCOPES = {
    "calendars": (_LIST,),
    "events": (_LIST, _READ),
    "event": (_LIST, _READ),
    "freebusy": (
        _LIST,
        (
            "calendar.freebusy",
            "calendar.readonly",
            "calendar.events.freebusy",
            "calendar",
        ),
    ),
    "create": (_LIST, _WRITE),
    "update": (_LIST, _WRITE),
}


def identity(api):
    return api.calendarList().get(calendarId="primary", fields="id").execute().get("id")


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo and "T" in value:
            return parsed
    except ValueError:
        pass
    raise InputError("Use RFC 3339 timestamps with an offset.")


def _time(value):
    if len(value) == 10:
        return {"date": date.fromisoformat(value).isoformat()}
    return {"dateTime": timestamp(value).isoformat()}


def _value(field):
    return (
        date.fromisoformat(field["date"])
        if field.get("date") is not None
        else timestamp(field["dateTime"])
    )


def _solo(event, account):
    def mine(person):
        return (
            person.get("self") is True
            and person.get("email", "").casefold() == account.casefold()
        )

    return (
        mine(event.get("organizer", {}))
        and event.get("visibility") == "private"
        and not event.get("attendeesOmitted")
        and not event.get("attendees")
        and "recurrence" not in event
        and "recurringEventId" not in event
        and event.get("status") != "cancelled"
        and event.get("eventType", "default") == "default"
    )


def _matches(saved, body):
    for key, value in body.items():
        if key in ("start", "end"):
            observed = saved[key]
            if _value(observed) != _value(value):
                return False
            if any(v is None and observed.get(field) is not None for field, v in value.items()):
                return False
        elif saved.get(key, "") != value:
            return False
    return True


def run(api, args, result, guard):
    from .google_write import execute_once

    name = args.command
    if name == "calendars":
        return {
            "items": pages(
                api.calendarList().list,
                "items",
                fields="nextPageToken,items(id,summary,accessRole,primary)",
            )
        }
    if name == "event":
        return {
            "event": api.events()
            .get(calendarId=args.calendar_id, eventId=args.event_id)
            .execute()
        }
    if name in ("events", "freebusy"):
        if timestamp(args.start) >= timestamp(args.end):
            raise InputError("End must follow start.")
        period = dict(timeMin=args.start, timeMax=args.end)
        if name == "freebusy":
            data = (
                api.freebusy()
                .query(body={**period, "items": [{"id": args.calendar_id}]})
                .execute()
            )
            calendars = data["calendars"]
            key = args.calendar_id
            if key == "primary" and key not in calendars:
                key = result["account"]
            calendar = calendars[key]
            if calendar.get("errors"):
                raise InputError("Cannot determine availability.")
            return {"busy": calendar["busy"]}
        return {
            "items": pages(
                api.events().list,
                "items",
                args.limit,
                calendarId=args.calendar_id,
                singleEvents=True,
                orderBy="startTime",
                maxResults=min(args.limit, 2500),
                q=args.query,
                **period,
            )
        }

    if name not in ("create", "update"):
        raise InputError("Unsupported event operation.")
    account = result["account"]
    body = {
        k: v
        for k, v in dict(
            summary=args.title, description=args.description, location=args.location
        ).items()
        if v is not None
    }
    for key in ("start", "end"):
        if getattr(args, key) is not None:
            body[key] = _time(getattr(args, key))
    if not body or (args.title is not None and not args.title.strip()):
        raise InputError("Provide an event change and a nonblank title if specified.")
    creating = name == "create"
    event_id = uuid4().hex if creating else args.event_id
    result["event_id"] = event_id

    def get():
        return api.events().get(calendarId="primary", eventId=event_id).execute()

    current = {}
    if creating:
        body.update(id=event_id, visibility="private")
    else:
        current = get()
        if (
            not args.expected_etag
            or current.get("etag") != args.expected_etag
            or current.get("id") != event_id
        ):
            raise InputError("Event changed. Read event again.")
        if not _solo(current, account):
            raise InputError(
                "Only private, non-recurring events organized by this account with no attendees are supported."
            )
    if "start" in body or "end" in body:
        merged = {**current, **body}
        start, end = _value(merged["start"]), _value(merged["end"])
        if type(start) is not type(end) or start >= end:
            raise InputError("Use matching start/end types and an exclusive later end.")

    if not creating:
        for key in ("start", "end"):
            if key not in body:
                continue
            previous = current[key]
            old_type = "dateTime" if "date" in body[key] else "date"
            if previous.get(old_type) is not None:
                # Calendar PATCH merges object fields. Drop the old time representation.
                body[key][old_type] = None
                if previous.get("timeZone") is not None:
                    body[key]["timeZone"] = None

    def write():
        params = dict(calendarId="primary", body=body, sendUpdates="none")
        if creating:
            request = api.events().insert(**params)
        else:
            request = api.events().patch(eventId=event_id, **params)
            request.headers["If-Match"] = args.expected_etag
        return execute_once(request)

    def readback(response):
        saved = get()
        if (
            response.get("id") == saved.get("id") == event_id
            and _solo(saved, account)
            and _matches(saved, body)
        ):
            return {"event": saved}
        return None

    try:
        return guard.run_write(
            name,
            account=account,
            apply=args.apply,
            details={"event_id": event_id},
            preview=lambda: {"preview": body},
            write=write,
            readback=readback,
        )
    except WriteOutcomeUnknown as exc:
        from googleapiclient.errors import HttpError

        if (
            not creating
            and isinstance(exc.original, HttpError)
            and exc.original.resp.status == 412
        ):
            raise InputError(
                "If-Match failed (412). No update applied. Read event again."
            ) from None
        raise
