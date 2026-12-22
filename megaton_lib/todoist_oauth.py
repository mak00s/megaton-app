"""Private Todoist credentials and single-use refresh rotation."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import stat

import requests

from .todoist_client import TodoistAuthError, TodoistClient, TodoistRefreshNotSent, _save, _timestamp

TOKEN_URL = "https://api.todoist.com/oauth/access_token"
VERSION = "todoist-oauth/v1"
REAUTHORIZE = "Reauthorization may be required. Check status and use todoist_auth init."
INTERRUPTED = "Unresolved Todoist refresh. Reauthorization required via todoist_auth init."
_FILE_ERROR = "Cannot safely access Todoist credentials. Check ownership, permissions and file format."
_ISSUED_RECOVERY = (
    "Do not reuse the authorization code. Check the token file with todoist_auth status. "
    "If the new credentials were not saved, run todoist_auth init again with a new code."
)


def _utcnow():
    return datetime.now(timezone.utc)


def _private_fd(path, flags):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600):
            raise PermissionError
        return fd
    except BaseException:
        os.close(fd)
        raise


def _nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def _connection_not_established(exc):
    if type(exc) is getattr(requests.exceptions, "ConnectTimeout", None):
        return True
    # SSL and proxy errors also inherit ConnectionError. Only unwrap known
    # adapter shapes, never arbitrary nested causes or exception messages.
    if type(exc) is not getattr(requests.exceptions, "ConnectionError", None):
        return False
    try:
        from urllib3.exceptions import MaxRetryError, NewConnectionError
    except ImportError:
        return False
    reason = exc.__cause__
    if reason is None and exc.args and isinstance(exc.args[0], BaseException):
        reason = exc.args[0]
    if reason is None and not exc.__suppress_context__:
        reason = exc.__context__
    if isinstance(reason, MaxRetryError):
        reason = getattr(reason, "reason", None)
    return isinstance(reason, NewConnectionError)


def _exchange(timeout, form, now):
    """Submit a code or a rotating credential once. Never report response text."""
    try:
        # A fresh requests session has zero retries and no caller-installed adapters.
        with requests.Session() as session:
            try:
                response = session.request("POST", TOKEN_URL, data=form, timeout=timeout, allow_redirects=False)
            except requests.RequestException as exc:
                if form.get("grant_type") == "refresh_token" and _connection_not_established(exc):
                    raise TodoistRefreshNotSent(
                        "Temporary connection failure. No refresh request was sent. "
                        "Try again later. No reauthorization required."
                    ) from None
                raise
            data = response.json()
    except TodoistRefreshNotSent:
        raise
    except (requests.RequestException, ValueError):
        raise TodoistAuthError(f"Todoist OAuth exchange failed. {REAUTHORIZE}") from None
    if not isinstance(data, dict) or response.status_code != 200 or "error" in data:
        error = data.get("error") if isinstance(data, dict) else None
        reason = error if error in ("invalid_grant", "invalid_client") else "request failed"
        raise TodoistAuthError(f"Todoist OAuth {reason}. {REAUTHORIZE}")
    seconds = data.get("expires_in")
    refresh = data.get("refresh_token")
    if (not _nonempty(data.get("access_token")) or type(seconds) is not int or seconds <= 0
            or ("refresh_token" in data and not _nonempty(refresh))
            or (refresh and refresh == form.get("refresh_token"))):
        raise TodoistAuthError(f"Invalid Todoist OAuth response. {REAUTHORIZE}")
    try:
        expires = now + timedelta(seconds=seconds)
    except OverflowError:
        raise TodoistAuthError(f"Invalid Todoist OAuth expiry. {REAUTHORIZE}") from None
    return data["access_token"], refresh, expires.isoformat(), data.get("scope")


class TokenFile:
    """Lock a stable sibling across reads, refresh and atomic replacement."""

    def __init__(self, path, *, clock=None, refresh_margin=timedelta(minutes=5)):
        if not path or refresh_margin < timedelta(0):
            raise TodoistAuthError("Invalid Todoist token path or refresh margin.")
        self.path = Path(path).expanduser().absolute()
        self.clock = clock or _utcnow
        self.margin = refresh_margin

    @contextmanager
    def _locked(self, *, create=False):
        try:
            if create:
                self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            parent = self.path.parent.lstat()
            if (not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.getuid()
                    or stat.S_IMODE(parent.st_mode) != 0o700):
                raise TodoistAuthError("Use a token directory you own and set its permissions to 0700.")
            lock = self.path.with_name(self.path.name + ".lock")
            fd = _private_fd(lock, os.O_RDWR | os.O_CREAT)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                yield
            finally:
                os.close(fd)
        except OSError:
            raise TodoistAuthError(_FILE_ERROR) from None

    def _read(self):
        try:
            with os.fdopen(_private_fd(self.path, os.O_RDONLY), encoding="utf-8") as stream:
                record = json.load(stream)
            if (not isinstance(record, dict) or record.get("schema_version") != VERSION
                    or not all(_nonempty(record.get(k)) for k in ("access_token", "client_id", "client_secret", "scope"))
                    or (record.get("refresh_token") is not None and not _nonempty(record["refresh_token"]))):
                raise ValueError
            _timestamp(record["expires_at"])
            return record
        except (KeyError, TypeError, AttributeError, ValueError):
            raise TodoistAuthError(_FILE_ERROR) from None

    def load_access(self):
        with self._locked():
            record = self._read()
            if "refresh_started_at" in record and _timestamp(record["expires_at"]) <= self.clock():
                raise TodoistAuthError(INTERRUPTED)
            return record["access_token"]

    def status(self):
        with self._locked():
            record = self._read()
            return dict(expires_at=record["expires_at"], scope=record["scope"],
                        has_refresh_token=bool(record.get("refresh_token")),
                        refresh_started="refresh_started_at" in record)

    def _clear_unsent_marker(self, marked):
        """Roll back under the same lock, only after a proven pre-send failure."""
        restored = marked.copy()
        del restored["refresh_started_at"]
        try:
            _save(self.path, restored)
        except OSError:
            # Directory fsync can fail after replace. Restore the marked copy
            # if the unmarked file was published, and never advertise a safe retry.
            try:
                if "refresh_started_at" not in self._read():
                    _save(self.path, marked)
            except (OSError, TodoistAuthError):
                pass
            raise TodoistAuthError(f"Could not clear the refresh marker safely. {REAUTHORIZE}") from None

    def access(self, timeout, *, rejected=None):
        with self._locked():
            record = self._read()
            now = self.clock()
            current = record["access_token"]
            expires = _timestamp(record["expires_at"])
            if rejected is not None and current != rejected and expires > now:
                return current
            if "refresh_started_at" in record:
                if rejected is None and expires > now:
                    return current
                raise TodoistAuthError(INTERRUPTED)
            if not record.get("refresh_token"):
                # Legacy applications have no refresh grant.
                return current if rejected is None else None
            if rejected is None and expires - now > self.margin:
                return current

            # A crash from here on must never permit reuse of the old refresh token.
            record["refresh_started_at"] = now.isoformat()
            _save(self.path, record)
            form = {k: record[k] for k in ("client_id", "client_secret", "refresh_token")}
            form["grant_type"] = "refresh_token"
            try:
                access, refresh, expiry, scope = _exchange(timeout, form, now)
            except TodoistRefreshNotSent:
                self._clear_unsent_marker(record)
                raise
            record.update(access_token=access, expires_at=expiry)
            if _nonempty(scope):
                record["scope"] = scope
            if refresh:
                record["refresh_token"] = refresh
                del record["refresh_started_at"]
            else:
                # Grace response: keep the stop marker even after removing the spent token.
                del record["refresh_token"]
            try:
                _save(self.path, record)
            except OSError:
                raise TodoistAuthError(f"Could not save rotated credentials. {REAUTHORIZE}") from None
            return access

    def _check_destination(self, replace):
        try:
            fd = _private_fd(self.path, os.O_RDONLY)
        except FileNotFoundError:
            return
        os.close(fd)
        if not replace:
            raise TodoistAuthError("Token file exists. Use --replace only after review.")

    def check_destination(self, replace):
        """Reject an unsafe destination before asking the user to authorize."""
        with self._locked(create=True):
            self._check_destination(replace)

    def initialize(self, *, client_id, client_secret, code, scope, expected_user_id,
                   redirect_uri=None, replace=False, session=None, timeout=15.0):
        if not all(map(_nonempty, (client_id, client_secret, code, scope, expected_user_id))):
            raise TodoistAuthError("Missing authorization input.")
        with self._locked(create=True):
            self._check_destination(replace)
            form = dict(client_id=client_id, client_secret=client_secret, code=code)
            if redirect_uri:
                form["redirect_uri"] = redirect_uri
            access, refresh, expiry, granted = _exchange(timeout, form, self.clock())
            try:
                account = TodoistClient(access, session=session, timeout=timeout).account()
            except (Exception, KeyboardInterrupt):
                raise TodoistAuthError(
                    f"Credentials issued but not saved. Account verification failed. {_ISSUED_RECOVERY}"
                ) from None
            if account["id"] != expected_user_id:
                raise TodoistAuthError(
                    "Credentials issued but not saved. Account mismatch. "
                    "You can disconnect the app in Todoist settings. " + _ISSUED_RECOVERY
                )
            record = dict(schema_version=VERSION, client_id=client_id, client_secret=client_secret,
                          access_token=access, expires_at=expiry, scope=granted if _nonempty(granted) else scope)
            if refresh:
                record["refresh_token"] = refresh
            try:
                _save(self.path, record, exclusive=not replace)
            except (Exception, KeyboardInterrupt):
                raise TodoistAuthError(
                    f"Credentials issued. Save outcome uncertain. {_ISSUED_RECOVERY}"
                ) from None
            return dict(token_file=str(self.path), expires_at=expiry, scope=record["scope"],
                        has_refresh_token=bool(refresh), account_id=account["id"])
