"""One-shot execution for Google API writes using the existing OAuth transport."""

from copy import copy

from googleapiclient.http import HttpRequest


class UnsupportedTransportError(ValueError):
    """The transport does not support one-shot execution."""


def execute_once(request):
    """Keep OAuth preflight and transport settings, never replay a Google API write."""
    if not isinstance(request, HttpRequest):
        return request.execute(num_retries=0)

    import httplib2
    from google_auth_httplib2 import AuthorizedHttp

    auth = request.http
    if not isinstance(auth, AuthorizedHttp) or not isinstance(auth.http, httplib2.Http):
        raise UnsupportedTransportError("Unsupported Google write transport")
    # Do not change process-wide RETRIES or share a connection with reads.
    http = copy(auth.http)
    http.connections = {}
    http.follow_redirects = False
    authorized = copy(auth)
    authorized.http = http
    authorized._max_refresh_attempts = 0
    attempted = False

    def send_once(conn, request_uri, method, body, headers):
        nonlocal attempted
        if attempted:
            raise RuntimeError("Google write replay blocked")
        attempted = True
        # httplib2._conn_request retries BadStatusLine even with RETRIES=1.
        headers["accept-encoding"] = "identity"
        if conn.sock is None:
            conn.connect()
        conn.request(method, request_uri, body, headers)
        response = conn.getresponse()
        content = response.read()
        return httplib2.Response(response), content

    http._conn_request = send_once
    try:
        return request.execute(http=authorized, num_retries=0)
    finally:
        # Http.close() would also clear the original's shared credential stores.
        for conn in http.connections.values():
            conn.close()
