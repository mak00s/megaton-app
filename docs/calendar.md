# Google Calendar

Run `python -m megaton_lib.calendar_events COMMAND --account ALIAS`.
Use `COMMAND --help` for options. Treat the JSON response as private.

| Command | Inputs | Scope in addition to identity |
| --- | --- | --- |
| calendars | none | none |
| events | --from, --to, optional --query and --limit | calendar.events.owned.readonly |
| event | --event-id (returns etag) | calendar.events.owned.readonly |
| freebusy | --from, --to (returns busy intervals) | calendar.freebusy |
| create | --title, --start, --end, optional --description and --location | calendar.events.owned |
| update | --event-id, --expected-etag and changed fields | calendar.events.owned |

Keep a dedicated Calendar token separate from Drive. Prefer
`calendar.calendarlist.readonly`, `calendar.events.owned` and
`calendar.freebusy`. Add `calendar.events.readonly` only if you also
need to read invitations from others outside the owned scope.

All commands check the primary ID with calendarList.get. Use
`calendar.calendarlist.readonly` for identity. For all reads a single
`calendar.readonly` covers identity, events and availability. For writes
use `calendar.calendarlist.readonly` plus `calendar.events.owned`.
Existing `calendar.events.readonly` covers event reads and `calendar.events`
covers event reads and writes. Owned scopes limit access to owned calendars.
Events and availability default to primary and accept `--calendar-id`.
Times use RFC 3339 with an offset. All-day events use dates and an exclusive end.

When switching between an all-day and a timed event, provide both `--start`
and `--end`. The update clears the old time representation and any attached
time zone. Timed inputs carry their own offset. Edits that keep the same time
representation preserve the event's attached time zone.

Writes preview by default. Review before adding `--apply`. Each create run
generates its own ID. Keep the apply result or audit ID for an event lookup
if verification fails. Never replay an uncertain write. Preserve the quotes
inside the etag for update (If-Match). Only solo, self-organized events of
the default event type on primary are supported. Create always sets
`visibility=private`. Update requires an already private event and leaves
visibility unchanged. Both operations verify private visibility on readback.
Updates reject any attendee, even the
organizer alone, and both recurring series and individual occurrences.
Creation has no recurrence option. No invitations, responses, guest edits,
moves, deletion or ACL changes. Both insert and patch use sendUpdates=none.
This suppresses updates to other people. Personal reminders still use the
calendar defaults on creation. Updates leave existing reminders unchanged.
Private events can still reveal busy times. Check calendar sharing, delegate
access and organization policies separately.

Use `--home` on the operation or set `MEGATON_HOME` to select a dedicated credential store.
If a scope is missing, `next_action` includes `megaton auth --home <STORE> login …`
when the selected store differs from the default.
