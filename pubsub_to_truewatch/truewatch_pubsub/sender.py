"""POST line-protocol batches to TrueWatch DataWay with retry, 413 splitting and failure reporting.

  2xx                      delivered
  408, 429, 5xx, network   retried with exponential backoff and jitter; a Retry-After header
                           (seconds or HTTP date) is honoured, capped at max_backoff_s
  413                      the batch is split in half and each half is sent again; a single
                           line that still gets 413 fails
  3xx                      fails (redirects are not followed: the token is in the query string)
  other 4xx                fails at once (bad token, bad request)

Failures are returned, not raised, so the pipeline can route each failed line to the dead-letter
topic. The token is sent only as the `token` query parameter and never appears in a reason.
"""
import email.utils
import gzip
import http.client
import random
import ssl
import time
import urllib.parse

from . import USER_AGENT
from .batching import split_in_half

WRITE_PATH = "/v1/write/logging"
RETRYABLE_4XX = (408, 429)
MAX_RESPONSE_READ = 4096


class SendOutcome:
    __slots__ = ("delivered", "failures", "requests", "retries", "splits", "bodies", "bytes_raw",
                 "bytes_gzip")

    def __init__(self):
        self.delivered = 0          # lines accepted with 2xx
        self.failures = []          # [(lines, reason)]
        self.requests = 0
        self.retries = 0
        self.splits = 0
        self.bodies = 0             # request bodies built: one per batch or 413 half, not per retry
        self.bytes_raw = 0          # line-protocol bytes in those bodies before compression
        self.bytes_gzip = 0         # the same bodies after gzip; 0 when gzip is off

    @property
    def failed(self):
        return sum(len(lines) for lines, _ in self.failures)


class HttpTransport:
    """One kept-alive connection. post() returns (status, headers{lower-case name: value})."""

    def __init__(self, scheme, host, port, timeout_s=15.0):
        self.scheme, self.host, self.port, self.timeout_s = scheme, host, port, timeout_s
        self.conn = None

    def _connect(self):
        if self.scheme == "https":
            return http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout_s,
                                               context=ssl.create_default_context())
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001 - closing never masks the outcome
                pass
        self.conn = None

    def post(self, target, body, headers):
        reused = self.conn is not None
        for attempt in (0, 1):
            if self.conn is None:
                self.conn = self._connect()
            try:
                self.conn.request("POST", target, body=body, headers=headers)
                r = self.conn.getresponse()
                try:
                    r.read(MAX_RESPONSE_READ)   # drained for reuse; never logged
                finally:
                    r.close()
                hdrs = {k.lower(): v for k, v in r.getheaders()}
                if r.will_close:
                    self.close()
                return r.status, hdrs
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError):
                self.close()
                if attempt == 0 and reused:
                    continue                    # stale kept-alive connection: one fresh retry
                raise
            except Exception:
                self.close()
                raise
        raise ConnectionError("unreachable")


def parse_retry_after(value, now=None):
    """Retry-After header -> seconds (float >= 0) or None."""
    if value is None:
        return None
    value = value.strip()
    if value.isdigit():
        return float(int(value))
    try:
        dt = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    now = time.time() if now is None else now
    return max(0.0, dt.timestamp() - now)


class DataWaySender:
    def __init__(self, base_url, token, to_headless=True, use_gzip=True, max_attempts=5,
                 base_backoff_s=1.0, max_backoff_s=60.0, timeout_s=15.0, transport=None,
                 sleep=time.sleep, rand=random.random, clock=time.time):
        u = urllib.parse.urlsplit(base_url)
        if u.scheme not in ("https", "http") or not u.hostname:
            raise ValueError("base_url must be http(s)://host[:port]")
        if not token:
            raise ValueError("token is empty")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        query = {"token": token}
        if to_headless:
            query["to_headless"] = "true"
        self.target = WRITE_PATH + "?" + urllib.parse.urlencode(query)
        self._token = token
        self.use_gzip = use_gzip
        self.max_attempts = max_attempts
        self.base_backoff_s, self.max_backoff_s = base_backoff_s, max_backoff_s
        self.transport = transport or HttpTransport(
            u.scheme, u.hostname, u.port or (443 if u.scheme == "https" else 80), timeout_s)
        self.sleep, self.rand, self.clock = sleep, rand, clock

    def _headers_and_body(self, lines, out):
        body = b"\n".join(lines)
        headers = {"Content-Type": "text/plain; charset=utf-8", "User-Agent": USER_AGENT}
        out.bodies += 1
        out.bytes_raw += len(body)
        if self.use_gzip:
            body = gzip.compress(body, compresslevel=6)
            headers["Content-Encoding"] = "gzip"
            out.bytes_gzip += len(body)
        headers["Content-Length"] = str(len(body))
        return headers, body

    def _delay(self, attempt, retry_after):
        if retry_after is not None:
            return min(retry_after, self.max_backoff_s)
        exp = min(self.base_backoff_s * (2 ** (attempt - 1)), self.max_backoff_s)
        return exp * (0.5 + self.rand() / 2)      # jitter in [exp/2, exp)

    def _redact(self, text):
        return text.replace(self._token, "<redacted>") if self._token else text

    def _post_with_retry(self, lines, out):
        """-> ("ok", None) | ("too_large", None) | ("fail", reason)."""
        headers, body = self._headers_and_body(lines, out)
        reason = None
        for attempt in range(1, self.max_attempts + 1):
            out.requests += 1
            retry_after = None
            try:
                status, resp_headers = self.transport.post(self.target, body, headers)
            except Exception as e:  # noqa: BLE001 - every transport error is retryable
                reason = self._redact("dataway_connection_error_" + type(e).__name__)
            else:
                if 200 <= status < 300:
                    return "ok", None
                if status == 413:
                    return "too_large", None
                if 300 <= status < 400:
                    return "fail", "dataway_redirect_refused_%d" % status
                if status in RETRYABLE_4XX or 500 <= status < 600:
                    reason = "dataway_status_%d" % status
                    retry_after = parse_retry_after(resp_headers.get("retry-after"), self.clock())
                else:
                    return "fail", "dataway_status_%d" % status
            if attempt < self.max_attempts:
                out.retries += 1
                self.sleep(self._delay(attempt, retry_after))
        return "fail", "%s_after_%d_attempts" % (reason, self.max_attempts)

    def send(self, lines):
        """Send one batch (list of bytes lines). Returns SendOutcome; never raises for HTTP."""
        out = SendOutcome()
        stack = [list(lines)] if lines else []
        while stack:
            batch = stack.pop()
            result, reason = self._post_with_retry(batch, out)
            if result == "ok":
                out.delivered += len(batch)
            elif result == "too_large":
                if len(batch) == 1:
                    out.failures.append((batch, "dataway_status_413_single_line"))
                else:
                    out.splits += 1
                    first, second = split_in_half(batch)
                    stack.append(second)
                    stack.append(first)             # first half is sent first
            else:
                out.failures.append((batch, reason))
        return out

    def close(self):
        close = getattr(self.transport, "close", None)
        if close:
            close()
