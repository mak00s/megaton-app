"""Small Gmail API helpers for message lookup and draft creation."""

from __future__ import annotations

import base64
import binascii
import codecs
import json
import hashlib
import os
import re
import tempfile
import warnings
from copy import deepcopy
from dataclasses import dataclass
from email import policy
from email.headerregistry import HeaderRegistry
from email.message import EmailMessage
from email.parser import BytesParser
from email.utils import getaddresses, formataddr
from html import escape, unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib.parse import unquote

from google.auth.exceptions import RefreshError
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

from .google_write import UnsupportedTransportError, execute_once
from .service_guard import AccountMismatchError, ServiceGuard

SCOPES_DETECT = ["https://www.googleapis.com/auth/gmail.readonly"]
SCOPES_DRAFT = ["https://www.googleapis.com/auth/gmail.compose"]
SCOPES_REPLY = [*SCOPES_DETECT, *SCOPES_DRAFT]
SCOPES_MODIFY = ["https://www.googleapis.com/auth/gmail.modify"]
SCOPES_METADATA = ["https://www.googleapis.com/auth/gmail.metadata"]


class GmailValidationError(ValueError):
    """Public validation error with no API response or message content."""


def parse_email_list(value: str | Sequence[str] | None) -> list[str]:
    """Parse RFC address lists/groups, with legacy semicolon/newline separators.

    Empty groups contain no recipients. Null or malformed mailboxes still fail.
    Parse RFC syntax first so group terminators and quoted punctuation survive.
    """
    if value is None:
        return []
    parts = [value] if isinstance(value, str) else list(value)

    def parse(part):
        try:
            header = HeaderRegistry()("To", part)
        except (ValueError, IndexError) as exc:
            raise GmailValidationError("Invalid email address") from exc
        if header.defects or any(not a.username or not a.domain for a in header.addresses):
            raise GmailValidationError("Invalid email address")
        return [formataddr((a.display_name, a.addr_spec)) for a in header.addresses]

    result = []
    for part in parts:
        if not part.strip():
            continue
        try:
            addresses = parse(part)
        except ValueError:
            # Only accept the legacy form if every separate fragment is valid.
            fragments = [s for s in re.split(r"[;\r\n]+", part) if s.strip()]
            if len(fragments) < 2:
                raise
            addresses = [address for fragment in fragments for address in parse(fragment)]
        result.extend(addresses)
    return result


def refresh_credentials(creds: Credentials) -> Credentials:
    """Return valid credentials, refreshing an existing refresh token if needed."""
    if creds.valid:
        return creds
    if creds.refresh_token:
        creds.refresh(Request())
        if creds.valid:
            return creds
    raise RuntimeError("Gmail credentials are invalid and cannot be refreshed.")


def credentials_from_authorized_user_info(
    token_info: dict[str, Any] | str,
    scopes: list[str], *, draft_read=False,
) -> Credentials:
    """Load and refresh OAuth user credentials from token JSON data."""
    if isinstance(token_info, str):
        token_info = json.loads(token_info)
    if token_info.get("type") == "service_account" or "private_key" in token_info:
        raise GmailValidationError("Gmail requires a user OAuth token, not a service account.")
    # Requested scopes describe the operation, not a new OAuth grant. Refresh
    # with the token's original grant; substituting narrower scope names can
    # produce invalid_scope even when gmail.modify covers the operation.
    token_scopes = token_info.get("scopes")
    if token_scopes is None and set(scopes).intersection(SCOPES_MODIFY):
        _require_gmail_scopes([], scopes)
    if token_scopes is not None:
        if isinstance(token_scopes, str):
            token_scopes = token_scopes.split()
        if not isinstance(token_scopes, list) or not all(
            isinstance(scope, str) for scope in token_scopes
        ):
            raise GmailValidationError("Invalid OAuth token scopes")
        _require_gmail_scopes(token_scopes, scopes, draft_read=draft_read)
    creds = refresh_credentials(Credentials.from_authorized_user_info(
        token_info, scopes if token_scopes is None else token_scopes
    ))
    if creds.granted_scopes is not None:
        _require_gmail_scopes(creds.granted_scopes, scopes, draft_read=draft_read)
    return creds


class GmailScopeError(ValueError):
    """Existing grant cannot perform the caller's requested Gmail operation."""


def _require_gmail_scopes(granted: Sequence[str], required: Sequence[str], *, draft_read=False) -> None:
    """Check only documented Gmail equivalents; never expand an OAuth grant."""
    available = set(granted)
    prefix = "https://www.googleapis.com/auth/gmail."
    mail_operations = {prefix + name for name in
                       ("readonly", "compose", "modify", "metadata", "send", "insert", "labels")}
    if "https://mail.google.com/" in available:
        available.update(mail_operations)
    if prefix + "modify" in available:
        available.update(mail_operations - {prefix + "modify"})
    if prefix + "compose" in available:
        available.add(prefix + "send")
    if prefix + "readonly" in available:
        available.add(prefix + "metadata")
    missing = set(required) - available
    if draft_read and list(required) in (SCOPES_DETECT, SCOPES_DRAFT):
        # Both drafts.list and drafts.get accept either grant.
        if available.intersection(SCOPES_REPLY):
            return
        missing_text = " or ".join(SCOPES_REPLY)
    elif missing:
        missing_text = ", ".join(sorted(missing))
    else:
        return
    raise GmailScopeError(f"OAuth token lacks required Gmail scopes: {missing_text}; no automatic reauthorization")


def credentials_from_authorized_user_file(token_path: str | Path, scopes: list[str], *, draft_read=False) -> Credentials:
    """Load and refresh OAuth user credentials from a token JSON file."""
    return credentials_from_authorized_user_info(Path(token_path).read_text(), scopes, draft_read=draft_read)


def load_draft_credentials_from_env(*, env_prefix: str = "", scopes=None, draft_read=False) -> Credentials:
    """Load only an explicitly configured user token; never use ADC/service accounts."""
    prefix = env_prefix.strip().upper()

    def value(key):
        return (os.getenv(f"{prefix}_GMAIL_DRAFT_{key}", "") if prefix else "").strip() or os.getenv(
            f"GMAIL_DRAFT_{key}", ""
        ).strip()

    scopes = SCOPES_DRAFT if scopes is None else scopes
    options = {"draft_read": True} if draft_read else {}
    if value("TOKEN_JSON"):
        return credentials_from_authorized_user_info(value("TOKEN_JSON"), scopes, **options)
    if value("TOKEN_PATH"):
        return credentials_from_authorized_user_file(value("TOKEN_PATH"), scopes, **options)
    raise GmailValidationError("Set GMAIL_DRAFT_TOKEN_PATH or GMAIL_DRAFT_TOKEN_JSON to a user OAuth token")


def _saved_token_scopes(token_path: Path) -> list[str]:
    """Scopes recorded in an existing token file; empty when unreadable."""
    try:
        recorded = json.loads(token_path.read_text()).get("scopes") or []
    except (OSError, ValueError, AttributeError):
        return []
    if isinstance(recorded, str):
        recorded = recorded.split()
    return [scope for scope in recorded if isinstance(scope, str) and scope.startswith("https://")]


def authorize(
    client_secrets_path: Path,
    token_path: Path,
    scopes: list[str],
    expected_email: str | None = None,
) -> Credentials:
    """Run a desktop OAuth flow once, then reuse/refresh the saved token."""
    consent_scopes = list(scopes)
    if token_path.exists():
        try:
            creds = credentials_from_authorized_user_file(token_path, scopes)
        except (RuntimeError, GmailScopeError, RefreshError):
            # A revoked or expired grant (invalid_grant) needs a fresh consent;
            # the saved token is replaced only after the new flow succeeds. Keep
            # the scopes it already held so a shared token is never narrowed.
            consent_scopes = list(dict.fromkeys([*_saved_token_scopes(token_path), *scopes]))
        else:
            if expected_email:
                GmailClient(creds).assert_account(expected_email)
            return creds

    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
    except ImportError as exc:
        raise RuntimeError(
            "google-auth-oauthlib is required for interactive Gmail authorization."
        ) from exc

    flow = InstalledAppFlow.from_client_secrets_file(str(client_secrets_path), consent_scopes)
    creds = flow.run_local_server(
        port=0,
        open_browser=True,
        authorization_prompt_message=(
            f"ブラウザで {expected_email or '対象アカウント'} にログインして認可してください..."
        ),
        success_message="認可完了。ブラウザを閉じて OK です。",
    )
    if expected_email:
        GmailClient(creds).assert_account(expected_email)

    token_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=token_path.parent,
                                         prefix=".gmail-token-", delete=False) as token_file:
            temporary = Path(token_file.name)
            token_file.write(creds.to_json())
        os.replace(temporary, token_path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return creds


@dataclass
class GmailAttachment:
    message_id: str
    filename: str
    mime_type: str
    data: bytes


@dataclass
class GmailMessage:
    id: str
    thread_id: str
    date: str
    subject: str
    from_: str
    to: str
    snippet: str
    body_text: str
    attachments: list[GmailAttachment]


def _addresses(values: Sequence[str]) -> list[str]:
    return [address.casefold() for _, address in getaddresses(parse_email_list(values))]


def _recipients(to, cc, bcc, *, exclude=()):
    seen = set(exclude)
    groups = []
    for group in (to, cc, bcc):
        out = []
        for value in parse_email_list(group):
            key = _addresses([value])[0]
            if key not in seen:
                seen.add(key)
                out.append(value)
        groups.append(out)
    return groups


def _attach(message: EmailMessage, attachments):
    for filename, data, mime_type in attachments or []:
        if not filename or any(c in filename for c in "\r\n"):
            raise GmailValidationError("Attachment requires a safe filename")
        maintype, separator, subtype = (mime_type or "application/octet-stream").partition("/")
        if not separator or not maintype or not subtype:
            raise GmailValidationError("Invalid attachment MIME type")
        message.add_attachment(data, maintype=maintype, subtype=subtype, filename=filename)


def _new_message(sender, to, subject, body_text, cc=None, bcc=None, attachments=None,
                 *, body_html=None, history=None):
    if (body_text is None) == (body_html is None):
        raise GmailValidationError("Specify one plain or HTML body")
    message = EmailMessage(policy=policy.SMTP)
    message["From"] = sender
    for name, values in zip(("To", "Cc", "Bcc"), _recipients(to, cc, bcc)):
        if values:
            message[name] = ", ".join(values)
    message["Subject"] = subject
    plain = _html_plain_text(body_html) if body_html is not None else body_text
    if history:
        old_text, old_html = history
        authored = body_html if body_html is not None else _plain_html(plain)
        body_html = (f"<div>{authored}</div><br>" if authored else "") + old_html
        plain = (plain.rstrip() + "\n\n" if plain else "") + old_text
    message.set_content(plain)
    if body_html is not None:
        message.add_alternative(body_html, subtype="html")
    _attach(message, attachments)
    return message


def _encode_message(message: EmailMessage) -> str:
    return base64.urlsafe_b64encode(message.as_bytes(policy=policy.SMTP)).decode("ascii")


def _decode_raw(raw: str) -> bytes:
    return base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))


def _parse_message(raw: str) -> EmailMessage:
    message = BytesParser(policy=policy.SMTP).parsebytes(_decode_raw(raw))
    if any(part.defects for part in message.walk()):
        raise GmailValidationError("Malformed MIME; refusing unsafe draft operation")
    return message


def _html_plain_text(body_html: str) -> str:
    from bs4 import BeautifulSoup, MarkupResemblesLocatorWarning, XMLParsedAsHTMLWarning

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", MarkupResemblesLocatorWarning)
        warnings.simplefilter("ignore", XMLParsedAsHTMLWarning)
        soup = BeautifulSoup(body_html, "html.parser")
    for tag in soup(["script", "style", "head"]):
        tag.decompose()
    for link in soup.find_all("a", href=True):
        if not link["href"].startswith("#"):
            link.append(f" ({link['href']})")
    for image in soup.find_all("img"):
        image.replace_with(image.get("alt", ""))
    for tag in soup.find_all(["br", "p", "div", "li", "blockquote", "tr", "h1", "h2", "h3", "h4", "h5", "h6"]):
        tag.insert_before("\n")
        tag.insert_after("\n")
    for cell in soup.find_all(["td", "th"]):
        cell.insert_after("\t")
    text = re.sub(r"[ \t\r\f\v]+", " ", soup.get_text())
    text = re.sub(r" *\n *", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def _plain_html(text):
    return "<br>".join(escape(line) for line in text.splitlines())


def _part_kind(mime, filename, disposition):
    """Classify both parsed MIME and Gmail payloads before descending into parts."""
    if filename or (disposition or "").strip().lower() not in ("", "inline"):
        return "attachment"
    if mime.startswith("multipart/"):
        return "multipart"
    if mime in ("text/plain", "text/html"):
        return mime[5:]
    return "attachment"


def _related_root(mime, start, children, content_id):
    """Only the selected direct child of multipart/related can supply a body."""
    if mime != "multipart/related" or not children:
        return None
    if start:
        wanted = start.strip().strip("<>")
        for child in children:
            cid = content_id(child)
            if cid and cid.strip().strip("<>") == wanted:
                return child
    return children[0]


def _mime_children(message):
    children = list(message.iter_parts())
    root = _related_root(message.get_content_type(), message.get_param("start"), children,
                         lambda child: child.get("Content-ID"))
    for child in children:
        yield child, root is not None and child is not root


def _mime_parts(message):
    kind = _part_kind(message.get_content_type(), message.get_filename(), message.get_content_disposition())
    if kind == "multipart":
        for child, related_file in _mime_children(message):
            if related_file:
                yield "attachment", child
            else:
                yield from _mime_parts(child)
    else:
        yield kind, message


def mime_body(message, preference):
    parts = list(_mime_parts(message))
    return next((part for wanted in preference for kind, part in parts if kind == wanted), None)


class _QuotedHTML(HTMLParser):
    """Rebuild quoted fragments using a small set of inert HTML elements."""
    # The head end tag is optional. Ignore the wrapper and suppress only
    # individual metadata elements, so the first body text is never swallowed.
    metadata = {"title", "script", "style", "template"}
    blocked = metadata | {"iframe", "object", "form", "svg", "math"}
    ignored = {"head", "embed", "link", "meta", "base", "input"}
    allowed = {
        "a", "b", "blockquote", "br", "code", "del", "div", "em", "h1", "h2", "h3", "h4",
        "h5", "h6", "hr", "i", "img", "li", "ol", "p", "pre", "s", "span", "strong",
        "sub", "sup", "table", "tbody", "td", "tfoot", "th", "thead", "tr", "u", "ul",
    }
    attributes = {"alt", "title", "dir", "lang", "width", "height", "colspan", "rowspan"}

    def __init__(self):
        super().__init__()
        self.output = []
        self.skip = []
        self.open_tags = []
        self.has_source_text = False
        self.has_quoted_text = False

    def handle_starttag(self, tag, attrs):
        if tag in self.blocked:
            self.skip.append(tag)
        if self.skip or tag in self.ignored or tag not in self.allowed:
            return
        safe = {}
        for key, value in attrs:
            if not value or key.startswith("on"):
                continue
            if key in self.attributes:
                safe[key] = value
            elif tag == "a" and key == "href" and re.match(r"^(?:https?://|mailto:|tel:|#)", value, re.I):
                safe[key] = value
            elif tag == "img" and key == "src" and re.match(r"^https?://", value, re.I):
                safe[key] = value
        if tag == "img" and "src" not in safe:
            self.output.append(escape(safe.get("alt", "")))
            return
        attributes = "".join(f' {k}="{escape(v)}"' for k, v in safe.items())
        self.output.append(f"<{tag}{attributes}>")
        if tag not in ("br", "hr", "img"):
            self.open_tags.append(tag)

    def handle_endtag(self, tag):
        if self.skip:
            if tag == self.skip[-1]:
                self.skip.pop()
        elif tag in self.open_tags:
            while self.open_tags:
                current = self.open_tags.pop()
                self.output.append(f"</{current}>")
                if current == tag:
                    break

    def handle_data(self, data):
        if data.strip() and not self.metadata.intersection(self.skip):
            self.has_source_text = True
            if not self.skip:
                self.has_quoted_text = True
        if not self.skip:
            self.output.append(escape(data, quote=False))

    def fragment(self):
        self.close()
        return "".join(self.output) + "".join(f"</{tag}>" for tag in reversed(self.open_tags))


def _body_sections(message):
    """Return ordered sections, each with at most one plain and one HTML part."""
    mime = message.get_content_type()
    kind = _part_kind(mime, message.get_filename(), message.get_content_disposition())
    if kind == "attachment":
        return []
    if kind != "multipart":
        return [{kind: message}]

    sections = []
    alternatives = {}
    for child, related_file in _mime_children(message):
        if related_file:
            continue
        child_sections = _body_sections(child)
        if mime != "multipart/alternative":
            sections.extend(child_sections)
            continue
        if child_sections:
            if len(child_sections) != 1 or alternatives.keys() & child_sections[0].keys():
                raise GmailValidationError("Ambiguous MIME alternatives; cannot quote safely")
            alternatives.update(child_sections[0])

    if mime == "multipart/alternative":
        return [alternatives] if alternatives else []
    if mime not in ("multipart/mixed", "multipart/related") and len(sections) > 1:
        raise GmailValidationError("Unsupported MIME body layout; cannot quote safely")
    return sections


def _render_body_section(section):
    text = section.get("plain")
    html = section.get("html")
    plain = text.get_content().rstrip("\r\n") if text else ""
    if html is None:
        return plain, _plain_html(plain)
    parser = _QuotedHTML()
    parser.feed(html.get_content())
    fragment = parser.fragment()
    if parser.has_source_text and not parser.has_quoted_text:
        if not plain.strip():
            raise GmailValidationError("No visible text survived HTML filtering and no plain body is available")
        return plain, _plain_html(plain)
    return plain or _html_plain_text(fragment), fragment


def _source_bodies(message):
    plain_sections, html_sections = [], []
    for section in _body_sections(message):
        plain, html = _render_body_section(section)
        plain_sections.append(plain)
        html_sections.append(html)
    return "\n\n".join(plain_sections), "<br><br>".join(html_sections)


def _history(message, *, forward=False, locale="ja"):
    plain, html = _source_bodies(message)
    sender = str(message.get("From", ""))
    date = message.get("Date")
    if forward:
        lines = ["---------- Forwarded message ---------"]
        lines.extend(f"{name}: {message[name]}" for name in ("From", "Date", "Subject", "To", "Cc")
                     if message.get(name))
        header = "\n".join(lines)
        return (header + "\n\n" + plain,
                f'<div class="gmail_quote"><div class="gmail_attr">{_plain_html(header)}</div><br>{html}</div>')
    when = str(date or "")
    if locale == "ja":
        dt = getattr(date, "datetime", None)
        if dt:
            weekday = "月火水木金土日"[dt.weekday()]
            when = f"{dt.year}年{dt.month}月{dt.day}日({weekday}) {dt:%H:%M}"
        heading = f"{when} {sender}:".lstrip()
    else:
        heading = f"On {when}, {sender} wrote:" if when else f"{sender} wrote:"
    quoted = "\n".join("> " + line for line in plain.splitlines())
    return (heading + "\n" + quoted,
            f'<div class="gmail_quote"><div class="gmail_attr">{escape(heading)}</div>'
            f'<blockquote class="gmail_quote">{html}</blockquote></div>')


def _forward_files(message):
    """Copy file bytes, without copying source message headers or CID links."""
    for kind, part in _mime_parts(message):
        if kind != "attachment":
            continue
        data = part.get_payload(decode=True)
        if data is None:
            raise GmailValidationError("Unsupported multipart attachment; review before forwarding")
        yield part.get_filename() or "attachment", data, part.get_content_type()


def signature_missing(message, signatures):
    """Look only at the last five nonempty lines before quoted history."""
    html = mime_body(message, ("html",))
    if html:
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(html.get_content(), "html.parser")
        for quote in soup.select(".gmail_quote, blockquote"):
            quote.decompose()
        text = _html_plain_text(str(soup))
    else:
        plain = mime_body(message, ("plain",))
        text = plain.get_content() if plain else ""
    lines = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith((">", "---------- Forwarded message")) or re.match(
                r"^(On .* wrote:|\d+年\d+月\d+日.*:)$", line):
            break
        if line:
            lines.append(line)
    tail = "\n".join(lines[-5:])
    return not any(signature in tail for signature in signatures)


def _set_body_content(part: EmailMessage, text: str, subtype: str) -> None:
    # set_content clears Content-* headers, including related-root identifiers.
    retained = [(name, value) for name, value in part.raw_items()
                if name.lower().startswith("content-") and name.lower() not in {
                    "content-type", "content-transfer-encoding", "content-length", "content-md5"}]
    part.set_content(text, subtype=subtype, charset="utf-8")
    for name, value in retained:
        part[name] = value


def _update_html_body(message: EmailMessage, body_html: str) -> None:
    bodies = {"text/plain": [], "text/html": []}

    def visit(part, ancestors=()):
        if part.get_filename() or part.get_content_disposition() == "attachment":
            return
        if part.is_multipart():
            for child, related_file in _mime_children(part):
                if not related_file:
                    visit(child, (*ancestors, part))
        elif part.get_content_type() in bodies:
            bodies[part.get_content_type()].append((part, ancestors))

    visit(message)
    if len(bodies["text/html"]) != 1 or len(bodies["text/plain"]) > 1:
        raise GmailValidationError("HTML update requires one unambiguous existing HTML body and at most one plain body")
    html, ancestors = bodies["text/html"][0]
    def cid_references(value):
        return {unquote(cid) for cid in re.findall(r"\bcid:([^\s<>\"')]+)", unescape(value), flags=re.I)}

    existing_cids = {str(p["Content-ID"]).strip().strip("<>") for p in message.walk()
                     if p.get("Content-ID") and p is not html}
    old_refs = cid_references(html.get_content())
    new_refs = cid_references(body_html)
    if (old_refs & existing_cids) - new_refs or new_refs - existing_cids:
        raise GmailValidationError("HTML must retain existing embedded CID image references and not introduce unresolved CIDs")
    if bodies["text/plain"]:
        plain, plain_ancestors = bodies["text/plain"][0]
        common = [a for a, b in zip(ancestors, plain_ancestors) if a is b]
        if not common or common[-1].get_content_type() != "multipart/alternative":
            raise GmailValidationError("Plain and HTML bodies must belong to the same multipart/alternative")
    else:
        plain = EmailMessage(policy=policy.SMTP)
        alternative = next((p for p in reversed(ancestors)
                            if p.get_content_type() == "multipart/alternative"), None)
        if alternative is None:
            alternative = next((p for p in ancestors if p.get_content_type() == "multipart/related"), html)
            alternative.make_alternative()
        alternative.set_payload([plain, *alternative.iter_parts()])
    # Conversion never fetches resources or executes HTML; the caller supplies the full body.
    _set_body_content(plain, _html_plain_text(body_html), "plain")
    # make_alternative moves a single HTML leaf into a child.
    if html.is_multipart():
        html = html.get_body(preferencelist=("html",))
    _set_body_content(html, body_html, "html")


# Body-part keys added after 0.44.0; saved summaries without them still compare.
_OPTIONAL_BODY_KEYS = ("content_id", "content_location")


def _comparable(key: str, actual: Any, expected: Any) -> Any:
    if key != "body_parts" or not isinstance(actual, list) or not isinstance(expected, list):
        return actual
    if len(actual) != len(expected):
        return actual
    return [{k: v for k, v in part.items() if k not in _OPTIONAL_BODY_KEYS or k in saved}
            if isinstance(part, dict) and isinstance(saved, dict) else part
            for part, saved in zip(actual, expected)]


@dataclass
class GmailDraftContent:
    """Prepared MIME and thread metadata; never contains an implied send action."""

    message: EmailMessage
    thread_id: str = ""

    @classmethod
    def new(cls, *, sender: str, to: list[str], subject: str, body_text: str | None = None,
            body_html=None, cc=None, bcc=None, attachments=None) -> GmailDraftContent:
        return cls(_new_message(sender, to, subject, body_text, cc, bcc, attachments, body_html=body_html))

    def summary(self) -> dict[str, Any]:
        message = self.message
        for name in ("From", "To", "Cc", "Bcc", "Subject", "In-Reply-To", "References"):
            if len(message.get_all(name, [])) > 1:
                raise GmailValidationError(f"Duplicate MIME header: {name}")
        attachments, bodies = [], []
        for part in message.walk():
            if part.is_multipart():
                continue
            data = part.get_payload(decode=True) or b""
            if part.get_filename() or part.get_content_disposition() == "attachment":
                attachments.append({"filename": part.get_filename() or "",
                                    "mime_type": part.get_content_type(), "size": len(data),
                                    "content_id": str(part.get("Content-ID", "")),
                                    "disposition": part.get_content_disposition(),
                                    "sha256": hashlib.sha256(data).hexdigest()})
            else:
                # MIME transfer encodings/newline conventions may change in Gmail.
                if part.get_content_maintype() == "text":
                    data = part.get_content().replace("\r\n", "\n").encode("utf-8")
                body = {"mime_type": part.get_content_type(),
                        "sha256": hashlib.sha256(data).hexdigest()}
                for name, key in (("Content-ID", "content_id"), ("Content-Location", "content_location")):
                    if part.get(name):
                        body[key] = str(part[name])
                bodies.append(body)
        return {"thread_id": self.thread_id,
                "sender": _addresses(message.get_all("From", [])),
                "to": _addresses(message.get_all("To", [])),
                "cc": _addresses(message.get_all("Cc", [])),
                "bcc": _addresses(message.get_all("Bcc", [])),
                "subject": str(message.get("Subject", "")),
                "in_reply_to": " ".join(str(message.get("In-Reply-To", "")).split()),
                "references": " ".join(str(message.get("References", "")).split()),
                "attachments": attachments, "body_parts": bodies}

    def updated(self, *, body_text=None, body_html=None, to=None, cc=None, bcc=None,
                subject=None, attachments=None) -> GmailDraftContent:
        """None preserves a field; [] clears attachments/CC/BCC.

        body_html replaces an existing HTML body and regenerates plain text.
        body_text remains plain-only; supplying both is rejected. Other edits
        retain HTML/inline parts. Signed/encrypted/embedded MIME is rejected.
        """
        if body_text is not None and body_html is not None:
            raise GmailValidationError("Pass only one of body_text or body_html")
        if body_html is not None and not isinstance(body_html, str):
            raise GmailValidationError("body_html must be a string")
        message = deepcopy(self.message)
        if message.get_filename() or message.get_content_disposition() == "attachment":
            raise GmailValidationError("Attachment-only root MIME cannot be safely edited")
        allowed = {"multipart/mixed", "multipart/alternative", "multipart/related"}
        for part in message.walk():
            if (part.is_multipart() and part.get_content_type() not in allowed
                    or part.get_content_type() in {"application/pkcs7-mime", "application/pkcs7-signature"}):
                raise GmailValidationError("Unsupported signed/encrypted/embedded MIME; draft left unchanged")
        if subject is not None and self.thread_id and subject != str(message.get("Subject", "")):
            raise GmailValidationError("Threaded draft subject must remain unchanged")
        groups = _recipients(
            to if to is not None else message.get_all("To", []),
            cc if cc is not None else message.get_all("Cc", []),
            bcc if bcc is not None else message.get_all("Bcc", []),
        )
        if any(value is not None for value in (to, cc, bcc)):
            for key, values in zip(("To", "Cc", "Bcc"), groups):
                del message[key]
                if values:
                    message[key] = ", ".join(values)
        if subject is not None:
            del message["Subject"]
            message["Subject"] = subject
        if body_text is not None:
            leaves = [p for p in message.walk() if not p.is_multipart()
                      and not p.get_filename() and p.get_content_disposition() != "attachment"]
            if len(leaves) != 1 or leaves[0].get_content_type() != "text/plain":
                raise GmailValidationError("Body replacement requires a plain-text draft; HTML/inline content preserved")
            leaves[0].set_content(body_text)
        if body_html is not None:
            _update_html_body(message, body_html)
        if attachments is not None:
            for part in message.walk():
                if part.is_multipart():
                    part.set_payload([p for p in part.iter_parts()
                                      if str(p.get("Content-ID", "")).strip().strip("<>").strip() or not (
                                          p.get_filename() or p.get_content_disposition() == "attachment")])
            _attach(message, attachments)
        return GmailDraftContent(message, self.thread_id)


class GmailDraftStateError(ValueError):
    """The returned message is not confirmed to be an active draft."""

    def __init__(self, draft_id: str, message_id: str | None, label_ids: list[str]):
        self.draft_id = draft_id
        self.message_id = message_id
        self.label_ids = label_ids
        super().__init__(
            "The returned message is not an active draft. Inspect its labels and Gmail; "
            "do not automatically update or recreate it."
        )

    def result(self) -> dict[str, Any]:
        return {"schema_version": "gmail-draft/v1", "ok": False, "exit_code": 1,
                "draft_id": self.draft_id, "message_id": self.message_id,
                "label_ids": self.label_ids, "verified": False,
                "errors": ["draft_not_active"], "next_action": str(self)}


@dataclass
class GmailDraft:
    id: str
    message_id: str
    content: GmailDraftContent
    fingerprint: str

    def summary(self) -> dict[str, Any]:
        return {"draft_id": self.id, "message_id": self.message_id,
                "fingerprint": self.fingerprint, **self.content.summary()}


def _draft_result(draft: GmailDraft, *, errors=(), verified=False) -> dict[str, Any]:
    return {"schema_version": "gmail-draft/v1", "ok": not errors,
            "exit_code": 1 if errors else 0, "action": "verify", "applied": False,
            "verified": verified, "errors": list(errors), **draft.summary()}


def _headers(part):
    return {h["name"].lower(): h["value"] for h in part.get("headers", [])}


def _part_metadata(part):
    headers = _headers(part)
    meta = EmailMessage(policy=policy.default)
    for key in ("content-type", "content-disposition"):
        if key in headers:
            meta[key] = re.sub(r"\r?\n[ \t]+", " ", headers[key])
    return meta


def _japanese_variant_size(text: str, declared: str) -> int | None:
    """Estimate the size of the two-byte Windows extensions, not the wire bytes."""
    try:
        if declared == "shift_jis":
            return len(text.encode("cp932"))
        if declared not in {"iso2022_jp", "euc_jp"}:
            return None
        normalized = []
        for char in text:
            try:
                char.encode(declared)
            except UnicodeEncodeError:
                if len(char.encode("cp932")) != 2:
                    return None
                char = "〓"
            normalized.append(char)
        return len("".join(normalized).encode(declared))
    except UnicodeEncodeError:
        return None


def _part_size_check(part, data: bytes, *, inline_body=False) -> str:
    """Gmail can return inline UTF-8 text with its original encoded size."""
    body = part["body"]
    size = body.get("size", len(data))
    if len(data) == size:
        return "exact"
    if not inline_body or body.get("attachmentId"):
        raise GmailValidationError("Gmail part size mismatch")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise GmailValidationError("Gmail part size mismatch") from None
    charset = _part_metadata(part).get_content_charset()
    if charset:
        try:
            declared = codecs.lookup(charset).name
        except LookupError:
            return "unverified"
        try:
            if len(text.encode(declared)) == size:
                return "declared_charset"
        except (LookupError, ValueError):
            pass
        variant_size = _japanese_variant_size(text, declared)
        if variant_size is not None and variant_size == size:
            return "charset_variant"
    return "unverified"


def _parts(part, *, related_file=False):
    """Keep attached messages intact and out of the parent body."""
    meta = _part_metadata(part)
    mime = (part.get("mimeType") or "").lower()
    if not mime and part.get("parts"):
        mime = "multipart/mixed"
    if not part.get("filename") and meta.get_filename():
        part = {**part, "filename": meta.get_filename()}
    kind = "attachment" if related_file else _part_kind(mime, part.get("filename"), meta.get_content_disposition())
    if kind == "multipart":
        children = part.get("parts", [])
        root = _related_root(mime, meta.get_param("start"), children,
                             lambda child: _headers(child).get("content-id"))
        for child in children:
            yield from _parts(child, related_file=root is not None and child is not root)
    elif mime or part.get("body", {}).get("attachmentId"):
        yield kind, part


def _part_info(part):
    body = part.get("body", {})
    return {"part_id": part.get("partId"), "filename": part.get("filename", ""),
            "mime_type": part.get("mimeType", ""),
            "size": body.get("size", 0), "attachment_id": body.get("attachmentId")}


@dataclass
class MailView:
    """Full Gmail message. Only the explicit summary is suitable for CLI output."""
    message: dict[str, Any]

    def parts(self, kind):
        return [p for k, p in _parts(self.message.get("payload", {})) if k == kind]

    def body_parts(self, body_format=None):
        for kind in ((body_format,) if body_format else ("plain", "html")):
            if kind in ("plain", "html"):
                parts = self.parts(kind)
                if parts:
                    return kind, parts
        raise GmailValidationError("No exportable text body")

    def _attachment_entries(self):
        for index, part in enumerate(self.parts("attachment")):
            yield part, {**_part_info(part), "index": index}

    def summary(self):
        msg = self.message
        headers = _headers(msg.get("payload", {}))
        bodies = [{"mime_type": p["mimeType"], "size": _part_info(p)["size"]}
                  for kind, p in _parts(msg.get("payload", {})) if kind != "attachment"]
        return {"message_id": msg["id"], "thread_id": msg["threadId"],
                **{key: headers.get(key, "") for key in ("from", "to", "cc", "date", "subject")},
                "rfc_message_id": headers.get("message-id", ""), "labels": msg.get("labelIds", []),
                "attachments": [info for _, info in self._attachment_entries()],
                "has_body": bool(bodies), "body_length": sum(p["size"] for p in bodies),
                "body_parts": bodies}

    def select_attachment(self, *, part_id=None, index=None, attachment_id=None, filename=None):
        selectors = {"part_id": part_id, "index": index, "attachment_id": attachment_id, "filename": filename}
        selected = [(key, value) for key, value in selectors.items() if value is not None]
        if len(selected) != 1:
            raise GmailValidationError("Specify exactly one of --part-id, --index, --attachment-id or --filename")
        key, value = selected[0]
        matches = [part for part, info in self._attachment_entries() if info[key] == value]
        if len(matches) != 1 or (key == "part_id" and value == ""):
            raise AttachmentSelectionError(self.summary(), stale_id=attachment_id is not None and not matches)
        return matches[0]


class AttachmentSelectionError(GmailValidationError):
    def __init__(self, summary, *, stale_id=False):
        missing_part_id = any(not item["part_id"] for item in summary["attachments"])
        selector = "--index" if missing_part_id else "--part-id"
        if stale_id:
            message = f"attachment_id は呼び出しごとに変わることがあります。{selector} か --filename を使ってください。"
        elif missing_part_id:
            message = "Expected one matching attachment; check the attachment list and use --index or --filename"
        else:
            message = "Expected one matching attachment; check the attachment list"
        super().__init__(message)
        self.summary = summary


def _page(resource, query, limit, page_token):
    if not 1 <= limit <= 100:
        raise GmailValidationError("--max must be between 1 and 100")
    params = {"userId": "me", "maxResults": limit}
    if query:
        params["q"] = query
    if page_token:
        params["pageToken"] = page_token
    return resource.list(**params).execute()


_EDITABLE_SYSTEM = {"STARRED", "UNREAD", "IMPORTANT"}


def _label_changes(labels, add, remove, archive, unarchive):
    def resolve(value):
        if not value or value.upper() in {"INBOX", "SPAM", "TRASH", "DRAFT", "SENT"}:
            raise GmailValidationError("Restricted label; INBOX requires --archive or --unarchive")
        if value in _EDITABLE_SYSTEM:
            return value
        matches = [row for row in labels if value in (row["name"], row["id"])]
        if len(matches) != 1:
            raise GmailValidationError("Unknown or ambiguous label; check labels")
        row = matches[0]
        identifier = row["id"]
        if identifier in _EDITABLE_SYSTEM:
            return identifier
        if row.get("type") != "user" or identifier.upper() in {"INBOX", "SPAM", "TRASH", "DRAFT", "SENT"}:
            raise GmailValidationError("Cannot modify this system label")
        return identifier

    added = {resolve(value) for value in add}
    removed = {resolve(value) for value in remove}
    if archive:
        removed.add("INBOX")
    if unarchive:
        added.add("INBOX")
    if not added and not removed:
        raise GmailValidationError("Specify a label change")
    if added & removed:
        raise GmailValidationError("Conflicting label changes")
    return sorted(added), sorted(removed)


_CREATE_UNKNOWN = "作成結果が不明です。作成された可能性があります。drafts で確認してからやり直してください。"


def _execute_write(request):
    try:
        return execute_once(request)
    except UnsupportedTransportError as exc:
        raise GmailValidationError("Unsupported Gmail write transport") from exc


class GmailClient:
    def __init__(self, creds: Credentials):
        if not isinstance(creds, Credentials):
            raise GmailValidationError("Gmail requires authorized-user OAuth credentials.")
        self._service = build("gmail", "v1", credentials=creds, cache_discovery=False)

    def assert_account(self, expected_email: str) -> str:
        """Check the real OAuth mailbox; a sender string is not identity proof."""
        expected = _addresses([expected_email])
        if len(expected) != 1:
            raise GmailValidationError("Exactly one expected Gmail account is required")
        actual = self._service.users().getProfile(userId="me").execute()["emailAddress"]
        try:
            return ServiceGuard.check_account(expected[0], actual)
        except AccountMismatchError as exc:
            raise GmailValidationError("Gmail OAuth account does not match expected_email") from exc

    def list_labels(self):
        response = self._service.users().labels().list(userId="me").execute()
        return [{"id": row["id"], "name": row["name"], "type": row.get("type")}
                for row in response.get("labels", [])]

    def change_labels(self, *, expected_email, message_id=None, thread_id=None, add=(), remove=(),
                      archive=False, unarchive=False, apply=False, before_write=None):
        """Modify one selected resource once. Keep per-message state for exact undo."""
        if bool(message_id) == bool(thread_id):
            raise GmailValidationError("Select one message or thread")
        self.assert_account(expected_email)
        labels = self.list_labels()
        added, removed = _label_changes(labels, add, remove, archive, unarchive)
        users = self._service.users()
        resource = users.messages() if message_id else users.threads()
        target = {"userId": "me", "id": message_id or thread_id}

        def snapshot():
            data = resource.get(**target, format="minimal").execute()
            if data["id"] != target["id"]:
                raise GmailValidationError("Unexpected label target")
            messages = [data] if message_id else data["messages"]
            if not messages:
                raise GmailValidationError("No messages in thread")
            return {m["id"]: sorted(m.get("labelIds", [])) for m in messages}

        before = snapshot()
        changes = {mid: {"add": sorted(set(added) - set(ids)), "remove": sorted(set(removed) & set(ids))}
                   for mid, ids in before.items()}
        result = {"message_id": message_id, "thread_id": thread_id, "before": before, "changes": changes,
                  "add": added, "remove": removed, "applied": False, "verified": False}
        if not apply:
            return result
        if before_write:
            before_write(result)
        try:
            _execute_write(resource.modify(**target, body={"addLabelIds": added, "removeLabelIds": removed}))
            result["applied"] = True
            after = snapshot()
        except Exception as exc:
            reason = "readback_failed" if result["applied"] else "write_outcome_unknown"
            return {**result, "ok": False, "exit_code": 1, "applied": result["applied"] or None,
                    "errors": [f"{reason}:{type(exc).__name__}"],
                    "next_action": "ラベルの変更結果が不明です。再操作の前に現在のラベルを確認してください。"}
        result["after"] = after
        names = {row["id"]: row["name"] for row in labels}
        differences = {}
        requested = set(added) | set(removed)
        mismatch = before.keys() != after.keys()
        for mid in before.keys() & after.keys():
            expected = (set(before[mid]) | set(added)) - set(removed)
            actual = set(after[mid])
            if actual != expected:
                mismatch = True
            extra = actual - expected - requested
            lost = expected - actual - requested
            if extra or lost:
                differences[mid] = {
                    "added": sorted(names.get(key, key) for key in extra),
                    "removed": sorted(names.get(key, key) for key in lost),
                }
        if mismatch:
            result["label_differences"] = differences
            return {**result, "ok": False, "exit_code": 1, "errors": ["mismatch:labels"],
                    "next_action": "Inspect current labels; do not automatically reapply."}
        result["verified"] = True
        return result

    def search_messages(self, query: str, max_results: int = 50) -> list[dict[str, str]]:
        """Search Gmail with q syntax and return message references."""
        out: list[dict[str, str]] = []
        page_token: str | None = None
        fetched = 0
        while True:
            req: dict[str, Any] = {
                "userId": "me",
                "q": query,
                "maxResults": min(100, max_results - fetched),
            }
            if page_token:
                req["pageToken"] = page_token
            resp = self._service.users().messages().list(**req).execute()
            msgs = resp.get("messages", []) or []
            out.extend(msgs)
            fetched += len(msgs)
            page_token = resp.get("nextPageToken")
            if not page_token or fetched >= max_results:
                break
        return out

    def message_view(self, message_id: str) -> MailView:
        resource = self._service.users().messages()
        return MailView(resource.get(userId="me", id=message_id, format="full").execute())

    def thread_views(self, thread_id: str) -> list[MailView]:
        resource = self._service.users().threads()
        thread = resource.get(userId="me", id=thread_id, format="full").execute()
        return [MailView(msg) for msg in thread["messages"]]

    def search_page(self, query, *, by="message", limit=20, page_token=None, snippet=False):
        users = self._service.users()
        if by not in ("thread", "message"):
            raise GmailValidationError("Unknown search mode")
        threads = by == "thread"
        page = _page(users.threads() if threads else users.messages(), query, limit, page_token)
        rows = []
        for ref in page.get(by + "s", []):
            views = self.thread_views(ref["id"]) if threads else [self.message_view(ref["id"])]
            latest = views[-1]
            summary = latest.summary()
            row = {key: summary[key] for key in ("thread_id", "date", "from", "to", "subject")}
            row.update(id=ref["id"], message_id=summary["message_id"],
                       labels=sorted({label for v in views for label in v.message.get("labelIds", [])}),
                       has_attachments=any(v.parts("attachment") for v in views))
            if snippet:
                row["snippet"] = latest.message.get("snippet", "")
            rows.append(row)
        return {"items": rows, "next_page_token": page.get("nextPageToken")}

    def drafts_page(self, query=None, *, limit=20, page_token=None):
        resource = self._service.users().drafts()
        page = _page(resource, query, limit, page_token)
        rows = []
        for ref in page.get("drafts", []):
            draft = resource.get(userId="me", id=ref["id"], format="full").execute()
            msg = draft["message"]
            self._check_draft_state(ref["id"], msg)
            headers = _headers(msg.get("payload", {}))
            rows.append({"draft_id": draft["id"], "message_id": msg["id"],
                         "thread_id": msg.get("threadId", ""), "updated_at": msg.get("internalDate"),
                         **{key: headers.get(key, "") for key in ("subject", "to", "cc")}})
        return {"items": rows, "next_page_token": page.get("nextPageToken")}

    def part_bytes(self, view: MailView, part, *, inline_body=False, body_warnings=None) -> bytes:
        body = part["body"]
        if body.get("attachmentId"):
            resource = self._service.users().messages().attachments()
            body = resource.get(userId="me", messageId=view.message["id"],
                                id=body["attachmentId"]).execute()
        data = body["data"]
        decoded = base64.b64decode(data + "=" * (-len(data) % 4), altchars=b"-_", validate=True)
        check = _part_size_check(part, decoded, inline_body=inline_body)
        if check == "unverified" and body_warnings is not None and "body_size_unverified" not in body_warnings:
            body_warnings.append("body_size_unverified")
        return decoded

    def export_body(self, view: MailView, body_format=None, *, body_warnings=None):
        kind, parts = view.body_parts(body_format)
        return kind, b"\n".join(self.part_bytes(view, part, inline_body=True, body_warnings=body_warnings)
                               for part in parts)

    def get_message(self, message_id: str, *, with_attachments: bool = False) -> GmailMessage:
        full = (
            self._service.users()
            .messages()
            .get(userId="me", id=message_id, format="full")
            .execute()
        )
        headers = {h["name"].lower(): h["value"] for h in full.get("payload", {}).get("headers", [])}
        body_text = _extract_plain_text(full.get("payload", {}))
        attachments: list[GmailAttachment] = []
        if with_attachments:
            attachments = list(self._walk_attachments(full.get("payload", {}), message_id))
        return GmailMessage(
            id=full["id"],
            thread_id=full["threadId"],
            date=headers.get("date", ""),
            subject=headers.get("subject", ""),
            from_=headers.get("from", ""),
            to=headers.get("to", ""),
            snippet=full.get("snippet", ""),
            body_text=body_text,
            attachments=attachments,
        )

    def create_draft(
        self,
        *,
        sender: str,
        to: list[str],
        subject: str,
        body_text: str,
        attachments: list[tuple[str, bytes, str]] | None = None,
        cc: list[str] | None = None,
        bcc: list[str] | None = None,
    ) -> dict[str, Any]:
        """Create a Gmail draft.

        attachments: [(filename, data, mime_type), ...]
        Bcc recipients are stored in the draft MIME until Gmail sends it.
        From must match the OAuth mailbox. This compatibility API returns the
        raw Gmail response; prefer save_draft() for structured readback verification.
        """
        self.assert_account(sender)
        msg = _new_message(sender, to, subject, body_text, cc, bcc, attachments)
        raw = _encode_message(msg)
        request = self._service.users().drafts().create(userId="me", body={"message": {"raw": raw}})
        try:
            return _execute_write(request)
        except Exception:
            raise RuntimeError(_CREATE_UNKNOWN) from None

    def prepare_forward(self, message_id, *, expected_email, to, body_text=None, body_html=None,
                        attachments=None, include_attachments=True):
        account = self.assert_account(expected_email)
        source = self._service.users().messages().get(userId="me", id=message_id, format="raw").execute()
        msg = _parse_message(source["raw"])
        if not _addresses(to):
            raise GmailValidationError("Forward requires an explicit recipient")
        subject = str(msg.get("Subject", ""))
        if not re.match(r"^\s*fwd:", subject, re.I):
            subject = "Fwd: " + subject
        if body_text is None and body_html is None:
            body_text = ""
        files = list(_forward_files(msg)) if include_attachments else []
        files.extend(attachments or [])
        return GmailDraftContent(_new_message(account, to, subject, body_text, attachments=files,
                                               body_html=body_html, history=_history(msg, forward=True)))

    def prepare_reply(
        self, message_id: str, *, expected_email: str, body_text: str | None = None,
        body_html: str | None = None, quote=False, quote_locale="ja",
        reply_all: bool = True, self_aliases: Sequence[str] = (),
        attachments: list[tuple[str, bytes, str]] | None = None,
    ) -> GmailDraftContent:
        """Read a source message and prepare a reply without creating a draft.

        Replies include original To/CC by default, excluding self and duplicates.
        Pass reply_all=False to reply only to Reply-To (or From).
        Bcc and original attachments are never inherited. Self-originated sources
        are rejected: use a received message or an explicit new draft instead.
        """
        account = self.assert_account(expected_email)
        source = self._service.users().messages().get(
            userId="me", id=message_id, format="raw",
        ).execute()
        msg = _parse_message(source["raw"])
        for key in ("From", "Reply-To", "Message-ID", "Subject", "References"):
            if len(msg.get_all(key, [])) > 1:
                raise GmailValidationError(f"Ambiguous source header: {key}")
        parent = str(msg.get("Message-ID", "")).strip()
        if not re.fullmatch(r"<[^<>\s]+@[^<>\s]+>", parent):
            raise GmailValidationError("Source has no valid RFC Message-ID; cannot safely thread reply")
        own = {v.casefold() for v in _addresses([account, *self_aliases])}
        if own.intersection(v.casefold() for v in _addresses(msg.get_all("From", []))):
            raise GmailValidationError("Reply source is self-originated; select a received message")
        to = parse_email_list(msg.get_all("Reply-To", []) or msg.get_all("From", []))
        cc = []
        if reply_all:
            to += parse_email_list(msg.get_all("To", []))
            cc = parse_email_list(msg.get_all("Cc", []))
        to, cc, _ = _recipients(to, cc, [], exclude=own)
        if not to:
            raise GmailValidationError("Reply has no external To recipient")
        subject = str(msg.get("Subject", ""))
        if not re.match(r"^re[:：]", subject, re.I):
            subject = "Re: " + subject
        reply = _new_message(account, to, subject, body_text, cc, [], attachments,
                             body_html=body_html, history=_history(msg, locale=quote_locale) if quote else None)
        refs = str(msg.get("References", "")).split()
        if any(not re.fullmatch(r"<[^<>\s]+@[^<>\s]+>", ref) for ref in refs):
            raise GmailValidationError("Invalid References header")
        reply["In-Reply-To"] = parent
        reply["References"] = " ".join(dict.fromkeys([*refs, parent]))
        return GmailDraftContent(reply, source["threadId"])

    def create_reply_draft(self, message_id: str, *, expected_email: str, **kwargs) -> dict[str, Any]:
        content = self.prepare_reply(message_id, expected_email=expected_email, **kwargs)
        return self.save_draft(content, expected_email=expected_email)

    @staticmethod
    def _check_draft_state(draft_id, message):
        labels = message.get("labelIds")
        labels = labels if isinstance(labels, list) and all(isinstance(x, str) for x in labels) else []
        if "DRAFT" not in labels or {"SENT", "TRASH"}.intersection(labels):
            raise GmailDraftStateError(draft_id, message.get("id"), labels)

    def get_draft(self, draft_id: str) -> GmailDraft:
        """Fetch an active draft, requiring DRAFT and rejecting SENT/TRASH labels.

        A successful drafts.get alone is not proof: an old ID can return a sent
        message. Missing labels also raise GmailDraftStateError, before parsing MIME.
        This is a point-in-time check, not a lock against concurrent sending.
        """
        draft = self._service.users().drafts().get(userId="me", id=draft_id, format="raw").execute()
        message = draft["message"]
        self._check_draft_state(draft_id, message)
        raw = _decode_raw(message["raw"])
        content = GmailDraftContent(_parse_message(message["raw"]), message.get("threadId", ""))
        fingerprint = hashlib.sha256(message.get("threadId", "").encode() + b"\0" + raw).hexdigest()
        return GmailDraft(draft["id"], message["id"], content, fingerprint)

    def verify_draft(self, draft_id: str, *, expected: GmailDraftContent) -> dict[str, Any]:
        observed = self.get_draft(draft_id)
        wanted = expected.summary()
        actual = observed.content.summary()
        fields = [key for key in wanted if key != "thread_id" or expected.thread_id]
        errors = [f"mismatch:{key}" for key in fields if wanted[key] != actual[key]]
        return _draft_result(observed, errors=errors, verified=not errors)

    def verify_draft_summary(self, draft: GmailDraft, *, expected: dict[str, Any]) -> dict[str, Any]:
        """Compare a fetched snapshot with saved JSON; does not recheck live state."""
        actual = draft.content.summary()
        if expected.get("schema_version") != "gmail-draft/v1" or any(k not in expected for k in actual):
            raise GmailValidationError("Expected JSON must contain a complete gmail-draft/v1 content summary")
        errors = [f"mismatch:{key}" for key in actual
                  if (key != "thread_id" or expected[key])
                  and _comparable(key, actual[key], expected[key]) != expected[key]]
        if expected.get("draft_id") and expected["draft_id"] != draft.id:
            errors.append("mismatch:draft_id")
        return _draft_result(draft, errors=errors, verified=not errors)

    def save_draft(
        self, content: GmailDraftContent, *, expected_email: str,
        draft_id: str | None = None, expected_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Create/update once, then read back. Never retry an ambiguous write.

        A fingerprint detects prior edits, but is not an atomic lock against
        concurrent Gmail UI edits. Coordinate ownership outside this client.
        """
        account = self.assert_account(expected_email)
        if _addresses(content.message.get_all("From", [])) != [account.casefold()]:
            raise GmailValidationError("Draft From must match the OAuth mailbox")
        content.summary()  # Validate MIME before writing.
        if not any(_addresses(content.message.get_all(name, [])) for name in ("To", "Cc", "Bcc")):
            raise GmailValidationError("At least one To, Cc or Bcc recipient is required")
        if draft_id:
            if not expected_fingerprint:
                raise GmailValidationError("Updates require expected_fingerprint")
            if self.get_draft(draft_id).fingerprint != expected_fingerprint:
                raise GmailValidationError("Draft changed since read; get and review it again")
        body: dict[str, Any] = {"message": {"raw": _encode_message(content.message)}}
        if content.thread_id:
            body["message"]["threadId"] = content.thread_id
        resource = self._service.users().drafts()
        try:
            response = _execute_write(
                resource.update(userId="me", id=draft_id, body=body) if draft_id
                else resource.create(userId="me", body=body)
            )
        except Exception as exc:
            # Do not expose API response bodies containing private MIME in JSON.
            return {"schema_version": "gmail-draft/v1", "ok": False, "exit_code": 1,
                    "action": "update" if draft_id else "create", "applied": None,
                    "verified": False, "account": account, "draft_id": draft_id,
                    "errors": [f"write_outcome_unknown:{type(exc).__name__}"],
                    "next_action": ("更新結果が不明です。get で下書きを確認してからやり直してください。" if draft_id else
                                    _CREATE_UNKNOWN)}
        saved_id = response.get("id") if isinstance(response, dict) else None
        if not saved_id:
            return {"schema_version": "gmail-draft/v1", "ok": False, "exit_code": 1,
                    "action": "update" if draft_id else "create", "applied": True,
                    "account": account, "draft_id": draft_id, "verified": False,
                    "errors": ["write_response_missing_draft_id"],
                    "next_action": "更新結果が不明です。get で下書きを確認してください。" if draft_id else _CREATE_UNKNOWN}
        try:
            result = self.verify_draft(saved_id, expected=content)
        except GmailDraftStateError as exc:
            result = exc.result()
        except Exception as exc:
            result = {"schema_version": "gmail-draft/v1", "ok": False, "exit_code": 1,
                      "draft_id": saved_id, "verified": False,
                      "errors": [f"readback_failed:{type(exc).__name__}"],
                      "next_action": "Verify this draft ID; do not recreate it."}
        result.update(applied=True, account=account, action="update" if draft_id else "create")
        return result

    def update_draft(
        self, draft_id: str, *, expected_email: str, expected_fingerprint: str, **changes,
    ) -> dict[str, Any]:
        draft = self.get_draft(draft_id)
        if draft.fingerprint != expected_fingerprint:
            raise GmailValidationError("Draft changed since read; get and review it again")
        return self.save_draft(draft.content.updated(**changes), expected_email=expected_email,
                               draft_id=draft_id, expected_fingerprint=expected_fingerprint)

    def _walk_attachments(self, payload: dict[str, Any], message_id: str) -> Iterable[GmailAttachment]:
        parts = [payload]
        while parts:
            part = parts.pop()
            parts.extend(reversed(part.get("parts") or []))
            filename = part.get("filename") or ""
            if not filename:
                continue
            body = part.get("body") or {}
            att_id = body.get("attachmentId")
            if not att_id:
                data = body.get("data") or ""
                if not data:
                    continue
                raw = base64.urlsafe_b64decode(data)
            else:
                resp = (
                    self._service.users()
                    .messages()
                    .attachments()
                    .get(userId="me", messageId=message_id, id=att_id)
                    .execute()
                )
                raw = base64.urlsafe_b64decode(resp.get("data") or "")
            yield GmailAttachment(
                message_id=message_id,
                filename=filename,
                mime_type=part.get("mimeType") or "",
                data=raw,
            )


def _extract_plain_text(payload: dict[str, Any]) -> str:
    out_plain: list[str] = []
    out_html: list[str] = []
    for kind, part in _parts(payload):
        if kind == "attachment":
            continue
        mime = (part.get("mimeType") or "").lower()
        body = part.get("body") or {}
        data = body.get("data") or ""
        if not data:
            continue
        try:
            decoded = _decode_raw(data).decode("utf-8", errors="replace")
        except (binascii.Error, TypeError, UnicodeError):
            continue
        if mime == "text/plain":
            out_plain.append(decoded)
        elif mime == "text/html":
            out_html.append(decoded)
    return "\n".join(out_plain or out_html)
