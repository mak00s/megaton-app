"""Personal Google Drive CLI."""

from . import drive_client as client, google_personal as common
from .cli_help import build_parser
from .service_guard import Operation, ServiceGuard

OPERATIONS = (
    *(Operation(name, "read") for name in ("search", "meta", "export", "permissions")),
    Operation("create", "write", ("create",)),
    Operation("update", "write", ("update",)),
)
GUARD = ServiceGuard("drive", OPERATIONS)


def create_parser():
    parser = build_parser(
        description="Read Drive and manage private My Drive files.",
        examples=[
            "python -m megaton_lib.drive_files search --account ALIAS --name-contains report",
            "python -m megaton_lib.drive_files create --account ALIAS --input report.csv",
        ],
        notes=[
            "Preview by default. --apply writes once. No sharing, moves or deletion.",
            "Uploads up to 5 MB. Export to a new private file only. Never retry an unknown result.",
        ],
    )
    for name, sub in common.commands(
        parser, GUARD, client.SCOPES, [op.name for op in OPERATIONS]
    ):
        if name == "search":
            for field in (
                "name-contains",
                "text-contains",
                "mime-type",
                "modified-after",
            ):
                sub.add_argument("--" + field)
            sub.add_argument("--limit", type=common.positive, default=100)
        if name in ("meta", "export", "permissions", "update"):
            sub.add_argument("--file-id", required=True)
        if name == "export":
            sub.add_argument("--format", choices=client.FORMATS, default="pdf")
            sub.add_argument("--output", required=True)
        if GUARD.is_write(name):
            sub.add_argument("--input", required=name == "create")
            sub.add_argument("--name")
        if name == "create":
            sub.add_argument("--parent-id")
            sub.add_argument("--convert", choices=client.CONVERSIONS)
        if name == "update":
            sub.add_argument("--expected-version", required=True)
            sub.add_argument(
                "--allow-unmarked",
                action="store_true",
                help="Allow a file without the creation marker. Ownership and permission checks still apply.",
            )
    return parser


def main(argv=None):
    return common.main(argv, create_parser(), GUARD, client)


if __name__ == "__main__":
    raise SystemExit(main())
