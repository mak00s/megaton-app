"""Reject known private identifiers and high-confidence secrets.

Default mode checks tracked and nonignored untracked files. ``--staged`` checks
the actual index blobs, not their working copies. ``--history`` also
checks objects reachable from any ref or an explicit ``--history-oid``: file
versions, paths, commit messages, author/committer identities and tags.
``--text-file`` checks the contents of explicit draft files. Findings
show their location by default. Use ``--summary-only`` for the outcome only.

Each denylist set stores HMAC-SHA256 values for one private key. A plain hash
of a short word could be recovered by brute force in well under a second.
The key comes from ``REPOSITORY_HYGIENE_KEY`` (CI secret), from the file named
by ``REPOSITORY_HYGIENE_KEY_FILE``, or from
``~/.config/megaton-app/repository-hygiene.key``. Without the key the
identifier checks cannot run; secret-pattern checks need no key.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Callable


KEY_ENV = "REPOSITORY_HYGIENE_KEY"
KEY_FILE_ENV = "REPOSITORY_HYGIENE_KEY_FILE"
EXPECT_SET_ENV = "REPOSITORY_HYGIENE_EXPECT_SET"
DEFAULT_KEY_FILE = Path.home() / ".config" / "megaton-app" / "repository-hygiene.key"
# Detects a wrong or truncated key, which would otherwise pass everything.
KEY_CHECK_TEXT = "megaton-app repository hygiene key check"
MAX_HISTORY_BLOB_BYTES = 5 * 1024 * 1024
OID_RE = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")

# HMAC-SHA256 values of the fixed key check and the casefolded identifiers.
# BEGIN HYGIENE DENYLIST DATA
DENYLISTS = {'ci': {'key_check': '686cb0b2a000554d6d4f0d550f97d4465cbcc86abbd51b4fd6485c6bd0ec8a93',
        'list_version': 'trial-2026-12-17.1',
        'retiring': False,
        'tokens': ['55b86e2ad79b6b272d957da2d49ad293e14dee7cc45b11cee88f135263c291fa',
                   '64b7949827351fcda5cb7b19e4abc40a6a017fb8caf707fa6f2ad7f8d9db18d4']},
 'legacy': {'key_check': '710186edca67cc8a71d72d9b22496e2300ec8f89810b945946f252216cbef530',
            'list_version': None,
            'retiring': True,
            'tokens': ['00d683982472ee75220d269c9b335bf5c001fc3c5e15571fe17aaed95d45e987',
                       '1528aa0e824fa768b195dcc734cd164faa3c32456de27c4dcb825a4878096a84',
                       '19b13b141b9edc9832efc1e0912dad383367227e7fb33f744dfc9d54bc682ba3',
                       '1ebf8127ef4680d2f27ca80c0fde7121bc41e6051d68f86f6bccbc029c19c644',
                       '2101e814485d3b3c1dbb4f4601391b42757a26c1d6cb7951ee3d1e777b10988f',
                       '3ab2d2a1a490114e2339dbe38b6b3704cf49bae8c8553ab0bd2300618b8a623f',
                       '3bb46605b859593c14f6c1c37fb7ad3db32e4591eef1def69d4130021faa7870',
                       '5420cec1ed3ef3b6e6f37a79cb0e09247e8f1cc4386c6f7367eb2b672581e998',
                       '589e5144d0ed96a2dedbe31dc51b2587686f21f5a1a9dac9a6a1643acc39090e',
                       '62150a034a779f2c70cc76dda251f7b04cbae96cdbb32fde70eae3c92206974a',
                       '6c440357dffda95efeeeee37d82b343f4198f22198c98b7e9d277985c43959f5',
                       '79fa4688e897f2e81ecb78bf206d72e49b395cb2ef2ac984ca758d1c72744ea8',
                       '865e5ab005880c48766220707df4f29418a91aeb827ec54d8f4aa4824222729f',
                       '8b744091617a4c046e948facc19d54546873160264c72d2aeb004b9475e36cc9',
                       '90281e39ac25d5a5677a713bab2b424a0c595624d646477205c4e079b9c76ef7',
                       '91eefd5f4a271f59d8604d6fcd1ef04a27d428fea1434935acc47dbda1c2c715',
                       'b4e33dda23edc7ee446c8edbc0bf2075dc6fcaff1e85cdd76882198a747ee7d2',
                       'b9da3bc8cd7e3c097bff96362199b5cf8c43befd9801e7b10ea4aebe2ba51b32',
                       'be5bf96ef518305eb8f982f9aecb2fb5cd221f91593f958c6949a04348d5a6be',
                       'c35c70fcf730603961909c4887823a7876c9250e4e7dd7d80e0e41785dff5d67',
                       'ca1d7a07ce1024a686ba27bd52495507f648c306999d0ca40368607a3f9145fc',
                       'd55ca91acf87c0505d7b9165d00193c95f43b84abefe988e42971335c1266cb5',
                       'd93153c8003b57d92966c71be519341282fcb1f0b23dad07db0e9fac4900ca48',
                       'da82f67d16b70bee1848a9700366c17c86c7717ea9e243dd82cc88d23b79835e',
                       'e494bbf0186952d348d31357324db8b81fa95009ccc45cc30952600dbc091942',
                       'e5714b410246a2583179812f3f4256a04ad55b1ad27a554de84892ffa91c9d2e',
                       'efd97f27326eca900b97ac246db8e06d62d02cd4505d215b243955e4ecedc031',
                       'f2bd9d1d446ba94b77e8e041119078d0ae9a2df58d25faaa081f458a969b2dff',
                       'f34c3acbc20cccb8b236d7d2b2ee8ddc31759f51fe2157a76cc31f5868057b93']}}
# END HYGIENE DENYLIST DATA

TOKEN_RE = re.compile(r"[\w@.-]+", re.UNICODE)
SEPARATOR_RE = re.compile(r"([._@-])")
SECRET_PATTERNS = {
    "Google API key": re.compile(r"AIza[0-9A-Za-z_-]{30,}"),
    "GitHub token": re.compile(r"(?:github_pat_|ghp_)[0-9A-Za-z_]{20,}"),
    "Slack token": re.compile(r"xox[baprs]-[0-9A-Za-z-]{10,}"),
    "OpenAI-style key": re.compile(r"sk-[0-9A-Za-z]{30,}"),
    "private key": re.compile(
        r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----[\s\S]{100,}?"
        r"-----END (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"
    ),
}

_TOKEN_CACHE: dict[str, bool] = {}
_KEY: bytes | None = None
_ACTIVE_TOKEN_MACS: frozenset[str] = frozenset()


def _normalize_identifier(identifier: str) -> str:
    return identifier.casefold()


def _identifier_candidates(text: str):
    return (match[0] for match in TOKEN_RE.finditer(text))


def _token_mac(token: str, key: bytes | None = None) -> str:
    key = _KEY if key is None else key
    if key is None:
        raise RuntimeError("hygiene key is not loaded")
    return hmac.new(key, _normalize_identifier(token).encode(), hashlib.sha256).hexdigest()


def _read_key_file(path: Path) -> bytes:
    return path.read_text(encoding="utf-8").strip().encode()


def load_key() -> bytes | None:
    """Return the key from the environment or a key file; None when absent."""
    value = os.environ.get(KEY_ENV, "").strip()
    if not value:
        path = Path(os.environ.get(KEY_FILE_ENV, "") or DEFAULT_KEY_FILE).expanduser()
        try:
            return _read_key_file(path) or None
        except OSError:
            return None
    return value.encode() if value else None


def _matches_forbidden(token: str, key: bytes, macs: frozenset[str]) -> bool:
    """Match the token or any contiguous run of its ``. _ @ -`` separated parts.

    A denylisted word must also be caught inside compounds such as
    ``<word>-analysis``, ``PR-<WORD>`` or ``.env.<word>``, and a denylisted
    domain inside a longer host name. Parts that are merely adjacent to other
    letters or digits (``elapsedMs``) are not split, which avoids false hits.
    """
    pieces = SEPARATOR_RE.split(token)
    words = range(0, len(pieces), 2)
    for start in words:
        if not pieces[start]:
            continue
        for end in words:
            if end < start or not pieces[end]:
                continue
            if _token_mac("".join(pieces[start:end + 1]), key) in macs:
                return True
    return False


def _is_forbidden(token: str) -> bool:
    if _KEY is None:
        return False
    if token not in _TOKEN_CACHE:
        _TOKEN_CACHE[token] = _matches_forbidden(token, _KEY, _ACTIVE_TOKEN_MACS)
    return _TOKEN_CACHE[token]


def _has_forbidden(text: str, *, match_token: Callable[[str], bool] | None = None) -> bool:
    if match_token is None:
        if _KEY is None:
            return False
        match_token = _is_forbidden
    return any(match_token(token) for token in _identifier_candidates(text))


def _identifier_round_trips(identifier: str, key: bytes, mac: str) -> bool:
    macs = frozenset({mac})

    def match_token(token: str) -> bool:
        return _matches_forbidden(token, key, macs)

    spellings = dict.fromkeys((identifier, identifier.casefold(), identifier.lower(), identifier.upper()))
    return all(
        _has_forbidden(text, match_token=match_token)
        for spelling in spellings
        for text in (spelling, f"before {spelling} after")
    )


def _git_env() -> dict[str, str]:
    env = {name: value for name, value in os.environ.items() if name not in (KEY_ENV, KEY_FILE_ENV)}
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    env["GIT_NO_LAZY_FETCH"] = "1"
    return env


def _git_output(*args: str) -> bytes:
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE, env=_git_env())


def _git(*args: str) -> str:
    return _git_output(*args).decode("utf-8", errors="replace")


def _check_text(path: str, text: str) -> list[str]:
    private_path = _has_forbidden(path)
    label = "<redacted path>" if private_path else path
    findings = [f"{label}: forbidden path"] if private_path else []
    findings.extend(_check_text_contents(label, text))
    return findings


def _check_text_contents(label: str, text: str) -> list[str]:
    findings: list[str] = []
    for line_number, line in enumerate(text.splitlines(), 1):
        if _has_forbidden(line):
            findings.append(f"{label}:{line_number}: forbidden private identifier")
    for name, pattern in SECRET_PATTERNS.items():
        if pattern.search(text):
            findings.append(f"{label}: possible {name}")
    return findings


def check_tracked_files(*, include_untracked: bool = False) -> list[str]:
    findings: list[str] = []
    args = ["ls-files", "--cached", "-z"]
    if include_untracked:
        args.extend(["--others", "--exclude-standard"])
    for value in dict.fromkeys(_git_output(*args).split(b"\0")):
        if not value:
            continue
        path = Path(value.decode())
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            findings.extend(_check_text(path.as_posix(), ""))
            continue
        findings.extend(_check_text(path.as_posix(), text))
    return findings


def check_index() -> list[str]:
    """Inspect every index entry, including staged additions hidden by clean copies."""
    findings = []
    for entry in _git_output("ls-files", "--stage", "-z").split(b"\0"):
        if not entry:
            continue
        metadata, raw_path = entry.split(b"\t", 1)
        mode, oid, stage = metadata.decode("ascii").split()
        if stage != "0":
            findings.append("Unmerged index entry; resolve before committing.")
            continue
        if mode == "160000":
            findings.extend(_check_text(raw_path.decode(), ""))
            continue
        blob = _git_output("cat-file", "blob", oid)
        findings.extend(_check_text(raw_path.decode(), blob.decode("utf-8", errors="replace")))
    return findings


class HistoryScanError(ValueError):
    """A reachable object could not be inspected."""


def _tree_has_private_path(data: bytes, oid_width: int) -> bool:
    # rev-list prints one path per object. Every tree entry matters even when
    # another path points to the same blob or subtree.
    offset = 0
    while offset < len(data):
        mode_end = data.index(b" ", offset)
        name_end = data.index(b"\0", mode_end + 1)
        if _has_forbidden(data[mode_end + 1:name_end].decode("utf-8", errors="replace")):
            return True
        offset = name_end + 1 + oid_width
    return False


def _check_history_objects(extra_oids: list[str], named_tags: set[str]) -> list[str]:
    objects = _git("rev-list", "--objects", "--all", *extra_oids, "--")
    findings: list[str] = []
    with subprocess.Popen(
        ["git", "cat-file", "--batch"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, env=_git_env(),
    ) as batch:
        assert batch.stdin is not None and batch.stdout is not None
        try:
            for entry in objects.split("\n"):
                if not entry:
                    continue
                oid, _, path = entry.partition(" ")
                if not OID_RE.fullmatch(oid):
                    raise HistoryScanError("invalid object ID in history")
                batch.stdin.write(f"{oid}\n".encode("ascii"))
                batch.stdin.flush()
                header = batch.stdout.readline().split()
                if len(header) != 3 or header[0] != oid.encode("ascii"):
                    raise HistoryScanError(f"cannot read history object {oid}")
                _, kind, size_field = header
                size = int(size_field)
                label = "<redacted path>" if _has_forbidden(path) else path or f"blob {oid}"
                if kind == b"blob" and size > MAX_HISTORY_BLOB_BYTES:
                    raise HistoryScanError(
                        f"{label}: cannot inspect history blob {oid} "
                        f"({size} bytes exceeds {MAX_HISTORY_BLOB_BYTES} byte limit)"
                    )
                data = batch.stdout.read(size)
                if len(data) != size or batch.stdout.read(1) != b"\n":
                    raise HistoryScanError(f"incomplete history object {oid}")
                if kind == b"blob":
                    text = data.decode("utf-8", errors="replace")
                    if _has_forbidden(text):
                        findings.append(f"{label}: forbidden private identifier in file history")
                    for name, pattern in SECRET_PATTERNS.items():
                        if pattern.search(text):
                            findings.append(f"{label}: possible {name} in a past file version")
                elif kind == b"tree" and _tree_has_private_path(data, len(oid) // 2):
                    findings.append(f"tree {oid[:12]}: <redacted path>: forbidden path in file history")
                elif kind == b"tag" and oid not in named_tags:
                    tag_details = data.decode("utf-8", errors="replace").partition("\ntag ")[2]
                    if _has_forbidden(tag_details):
                        findings.append(f"tag object {oid[:12]}: forbidden identifier in tag")
        except BaseException:
            batch.kill()
            raise
        batch.stdin.close()
        if batch.wait() != 0:
            raise HistoryScanError("cannot read history objects")
    return findings


def check_history(extra_oids: list[str]) -> list[str]:
    """Check objects reachable from refs and any explicitly supplied OIDs."""
    findings: list[str] = []
    marker = "\x1e"
    log = _git("log", "--all", "--no-patch", "--no-ext-diff", "--no-textconv",
               f"--format={marker}%H%n%an <%ae>%n%cn <%ce>%n%B", *extra_oids, "--")
    for entry in log.split(marker)[1:]:
        commit, author, committer, *message = entry.split("\n")
        if _has_forbidden(author) or _has_forbidden(committer):
            findings.append(f"{commit[:12]}: forbidden identifier in author/committer identity")
        if _has_forbidden("\n".join(message)):
            findings.append(f"{commit[:12]}: forbidden identifier in commit message")

    tags = _git("for-each-ref", "refs/tags",
                f"--format={marker}%(objectname)%00%(refname:short)%00%(taggername) %(taggeremail)%00%(contents)")
    named_tags: set[str] = set()
    for entry in tags.split(marker)[1:]:
        oid, name, tagger, contents = entry.split("\0", 3)
        named_tags.add(oid)
        if _has_forbidden(name) or _has_forbidden(tagger) or _has_forbidden(contents):
            label = "<redacted>" if _has_forbidden(name) else name
            findings.append(f"tag {label}: forbidden identifier in tag")

    findings.extend(_check_history_objects(extra_oids, named_tags))
    return findings


def _report_incomplete(reason: str, *, summary_only: bool) -> int:
    if summary_only:
        print("Repository hygiene check failed.")
    else:
        print(f"Repository hygiene check failed:\n- {reason}")
    return 1


def _run_checks(args: argparse.Namespace) -> int:
    global _KEY, _ACTIVE_TOKEN_MACS
    _TOKEN_CACHE.clear()
    _KEY = None
    _ACTIVE_TOKEN_MACS = frozenset()
    if not DENYLISTS:
        return _report_incomplete("no denylist sets configured", summary_only=args.summary_only)
    active_versions: set[str] = set()
    key_checks: set[str] = set()
    for name, denylist in DENYLISTS.items():
        if not denylist["tokens"]:
            return _report_incomplete(f"denylist set {name} is empty", summary_only=args.summary_only)
        version = denylist.get("list_version")
        if not (name == "legacy" and denylist.get("retiring") and version is None):
            if not isinstance(version, str) or not version:
                return _report_incomplete(f"denylist set {name} has no list version",
                                          summary_only=args.summary_only)
            if not denylist.get("retiring"):
                active_versions.add(version)
        if denylist["key_check"] in key_checks:
            return _report_incomplete("denylist sets have duplicate key-check MACs",
                                      summary_only=args.summary_only)
        key_checks.add(denylist["key_check"])
    if len(active_versions) > 1:
        return _report_incomplete("active denylist sets have different list versions",
                                  summary_only=args.summary_only)
    if args.list_denylist_sets:
        for name, denylist in sorted(DENYLISTS.items()):
            status = "retiring" if denylist.get("retiring") else "active"
            print(f"{name}: {len(denylist['tokens'])}; list version {denylist.get('list_version') or 'unversioned'}; {status}")
        return 0

    expected = args.expect_set
    if expected is None:
        expected = os.environ.get(EXPECT_SET_ENV) or None
    if args.summary_only and not expected:
        return _report_incomplete("--summary-only requires an expected denylist set", summary_only=True)

    key = load_key()
    coverage = "secrets only"
    if key is None:
        if expected is not None or not args.allow_missing_key:
            return _report_incomplete(
                f"denylist key not found; set {KEY_ENV} or {KEY_FILE_ENV}, "
                "or pass --allow-missing-key to run secret-pattern checks only",
                summary_only=args.summary_only,
            )
        if not args.summary_only:
            print("Denylist key unavailable: private-identifier checks SKIPPED; secret patterns only")
    else:
        key_check = _token_mac(KEY_CHECK_TEXT, key)
        matches = [
            name for name, denylist in DENYLISTS.items()
            if hmac.compare_digest(key_check, denylist["key_check"])
        ]
        name = matches[0] if matches else None
        if (name is None
                or (expected is not None and name != expected)
                or (DENYLISTS[name].get("retiring") and (expected is not None or not args.allow_retiring_set))):
            return _report_incomplete("denylist key does not match this repository's denylist",
                                      summary_only=args.summary_only)
        _KEY = key
        _ACTIVE_TOKEN_MACS = frozenset(DENYLISTS[name]["tokens"])
        version = DENYLISTS[name].get("list_version") or "unversioned"
        coverage = f"identifiers and secrets; denylist set {name}; list version {version}"
    history = []
    if args.history:
        if _git("rev-parse", "--is-shallow-repository").strip() == "true":
            return _report_incomplete("--history requires a full clone (fetch-depth: 0)",
                                      summary_only=args.summary_only)
        history = check_history(args.history_oid)
    if args.text_file:
        findings = []
        scope = "specified text files"
        for number, path in enumerate(args.text_file, 1):
            try:
                contents = Path(path).read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                return _report_incomplete(f"cannot read text file {number}", summary_only=args.summary_only)
            findings.extend(_check_text_contents(f"text file {number}", contents))
    else:
        scope = "index" if args.staged else "working tree (tracked and nonignored untracked files)"
        findings = check_index() if args.staged else check_tracked_files(include_untracked=True)
        findings.extend(history)
        if args.history:
            scope += " and full history"

    if findings:
        if args.summary_only:
            print("Repository hygiene check failed.")
        else:
            print("Repository hygiene check failed:")
            print("\n".join(f"- {finding}" for finding in findings))
        return 1
    if args.summary_only:
        print("Repository hygiene check passed.")
        return 0
    print(f"Repository hygiene check passed ({scope}; {coverage})")
    return 0


class _PublicArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.exit(2, "Invalid arguments. See --help.\n")


def main(argv: list[str] | None = None) -> int:
    parser = _PublicArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--staged", action="store_true", help="check actual index blobs before commit")
    parser.add_argument(
        "--text-file", action="append", metavar="PATH", help="check draft contents without scanning the repository",
    )
    parser.add_argument(
        "--history-oid", action="append", default=[], metavar="OID",
        help="include objects reachable from this full object ID in the history scan",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="also check all commits, identities, messages and tags (needs a full clone)",
    )
    parser.add_argument(
        "--expect-set", metavar="NAME",
        help=f"require this denylist set (overrides {EXPECT_SET_ENV})",
    )
    parser.add_argument(
        "--allow-retiring-set", action="store_true",
        help="allow a retiring set when no specific set is expected",
    )
    parser.add_argument(
        "--allow-missing-key",
        action="store_true",
        help="run only the secret-pattern checks when the denylist key is unavailable",
    )
    output_options = parser.add_mutually_exclusive_group()
    output_options.add_argument(
        "--summary-only",
        action="store_true",
        help="report only the scan outcome",
    )
    output_options.add_argument(
        "--list-denylist-sets",
        action="store_true",
        help="list set names, counts, versions and retirement status without loading a key",
    )
    args = parser.parse_args(argv)
    try:
        if args.text_file and (args.staged or args.history or args.list_denylist_sets):
            return _report_incomplete("--text-file cannot be combined with index, history or list scans",
                                      summary_only=args.summary_only)
        if args.history_oid and (
            not args.history or any(not OID_RE.fullmatch(oid) for oid in args.history_oid)
        ):
            return _report_incomplete("--history-oid requires --history and full object IDs",
                                      summary_only=args.summary_only)
        return _run_checks(args)
    except HistoryScanError as error:
        return _report_incomplete(str(error), summary_only=args.summary_only)
    except (Exception, KeyboardInterrupt) as error:
        if args.summary_only:
            return _report_incomplete("", summary_only=True)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            sys.stderr.write(error.stderr.decode("utf-8", errors="replace"))
        raise


if __name__ == "__main__":
    raise SystemExit(main())
