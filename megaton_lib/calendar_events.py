"""Personal Google Calendar CLI."""

from . import calendar_client as client, google_personal as common
from .cli_help import build_parser
from .service_guard import Operation, ServiceGuard

OPERATIONS = (
    *(Operation(name, "read") for name in ("calendars", "events", "event", "freebusy")),
    Operation("create", "write", ("create",)),
    Operation("update", "write", ("update",)),
)
GUARD = ServiceGuard("calendar", OPERATIONS)


def create_parser():
    parser = build_parser(
        description="Read Calendar and manage private solo primary events.",
        examples=[
            "python -m megaton_lib.calendar_events calendars --account ALIAS",
            "python -m megaton_lib.calendar_events create --account ALIAS --title Focus --start 2030-01-01 --end 2030-01-02",
        ],
        notes=[
            "Preview by default. --apply writes once with no invitations or updates sent.",
            "Use offset timestamps or all-day dates with an exclusive end. Never retry an unknown result.",
        ],
    )
    for name, sub in common.commands(
        parser, GUARD, client.SCOPES, [op.name for op in OPERATIONS]
    ):
        if name in ("events", "event", "freebusy"):
            sub.add_argument("--calendar-id", default="primary")
        if name in ("events", "freebusy"):
            sub.add_argument("--from", dest="start", required=True)
            sub.add_argument("--to", dest="end", required=True)
        if name == "events":
            sub.add_argument("--query")
            sub.add_argument("--limit", type=common.positive, default=100)
        if name in ("event", "update"):
            sub.add_argument("--event-id", required=True)
        if name == "update":
            sub.add_argument("--expected-etag", required=True)
        if GUARD.is_write(name):
            for field in ("title", "start", "end", "description", "location"):
                sub.add_argument(
                    "--" + field,
                    required=name == "create" and field in ("title", "start", "end"),
                )
    return parser


def main(argv=None):
    return common.main(argv, create_parser(), GUARD, client)


if __name__ == "__main__":
    raise SystemExit(main())
