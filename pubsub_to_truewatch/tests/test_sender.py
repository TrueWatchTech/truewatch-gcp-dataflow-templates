"""DataWaySender against a fake DataWay on 127.0.0.1 (real HTTP, real gzip)."""
import gzip
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from truewatch_pubsub import USER_AGENT
from truewatch_pubsub.sender import DataWaySender, parse_retry_after

TOKEN = "fake_client_token_0123456789"


class FakeDataWay:
    """responder(lines, n) -> (status, headers). Records every request."""

    def __init__(self, responder):
        self.responder, self.requests = responder, []
        fake = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                raw = gzip.decompress(body) if self.headers.get("Content-Encoding") == "gzip" else body
                lines = raw.split(b"\n")
                req = {"path": self.path, "headers": dict(self.headers), "lines": lines,
                       "body_len": len(body), "raw_len": len(raw)}
                fake.requests.append(req)
                status, headers = fake.responder(lines, len(fake.requests))
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def make():
    made = []

    def _make(responder, **kw):
        fake = FakeDataWay(responder)
        sleeps = []
        kw.setdefault("rand", lambda: 0.0)
        sender = DataWaySender(fake.url, TOKEN, sleep=sleeps.append, **kw)
        made.append((fake, sender))
        return fake, sender, sleeps

    yield _make
    for fake, sender in made:
        sender.close()
        fake.close()


LINES = [b"gcp_lb,a=1 f=%di %d" % (i, i) for i in range(10)]


def test_200_sends_gzip_line_protocol_with_token(make):
    fake, sender, sleeps = make(lambda lines, n: (200, {}))
    out = sender.send(LINES)
    assert (out.delivered, out.failed, out.requests, sleeps) == (10, 0, 1, [])
    req = fake.requests[0]
    u = urllib.parse.urlsplit(req["path"])
    assert u.path == "/v1/write/logging"
    assert urllib.parse.parse_qs(u.query) == {"token": [TOKEN], "to_headless": ["true"]}
    assert req["headers"]["Content-Encoding"] == "gzip"
    assert req["headers"]["User-Agent"] == USER_AGENT
    assert req["lines"] == LINES


def test_no_gzip_no_headless(make):
    fake, sender, _ = make(lambda lines, n: (204, {}), use_gzip=False, to_headless=False)
    assert sender.send(LINES).delivered == 10
    assert "Content-Encoding" not in fake.requests[0]["headers"]
    assert "to_headless" not in fake.requests[0]["path"]


def test_413_splits_until_accepted(make):
    # Accept at most 3 lines per request.
    fake, sender, sleeps = make(lambda lines, n: (413, {}) if len(lines) > 3 else (200, {}))
    out = sender.send(LINES)
    assert out.delivered == 10 and out.failures == []
    assert out.splits >= 2 and sleeps == []
    delivered = [l for r in fake.requests if len(r["lines"]) <= 3 for l in r["lines"]]
    assert delivered == LINES                       # order kept, nothing duplicated


def test_byte_counters_gzip(make):
    fake, sender, _ = make(lambda lines, n: (200, {}))
    out = sender.send(LINES)
    req = fake.requests[0]
    assert (out.bodies, out.bytes_raw, out.bytes_gzip) == \
        (1, len(b"\n".join(LINES)), req["body_len"])
    assert out.bytes_raw == req["raw_len"] and 0 < out.bytes_gzip < out.bytes_raw


def test_byte_counters_without_gzip(make):
    fake, sender, _ = make(lambda lines, n: (200, {}), use_gzip=False)
    out = sender.send(LINES)
    assert (out.bodies, out.bytes_raw, out.bytes_gzip) == (1, fake.requests[0]["body_len"], 0)


def test_byte_counters_count_each_body_once_across_retries(make):
    fake, sender, _ = make(lambda lines, n: (502, {}) if n < 3 else (200, {}))
    out = sender.send(LINES)
    assert (out.requests, out.bodies) == (3, 1)
    assert out.bytes_gzip == fake.requests[-1]["body_len"]


def test_byte_counters_count_413_halves(make):
    fake, sender, _ = make(lambda lines, n: (413, {}) if len(lines) > 3 else (200, {}))
    out = sender.send(LINES)
    assert out.bodies == out.requests == len(fake.requests)
    assert out.bytes_gzip == sum(r["body_len"] for r in fake.requests)
    assert out.bytes_raw == sum(r["raw_len"] for r in fake.requests)


def test_413_single_line_fails(make):
    fake, sender, _ = make(lambda lines, n: (413, {}))
    out = sender.send([b"x f=1i 1"])
    assert out.failures == [([b"x f=1i 1"], "dataway_status_413_single_line")]


def test_429_honours_retry_after_then_succeeds(make):
    fake, sender, sleeps = make(lambda lines, n: (429, {"Retry-After": "7"}) if n == 1 else (200, {}))
    out = sender.send(LINES)
    assert out.delivered == 10 and out.retries == 1
    assert sleeps == [7.0]


def test_retry_after_capped(make):
    fake, sender, sleeps = make(lambda lines, n: (503, {"Retry-After": "3600"}) if n == 1 else (200, {}),
                                max_backoff_s=30.0)
    sender.send(LINES)
    assert sleeps == [30.0]


@pytest.mark.parametrize("status", [500, 502, 503, 504, 408])
def test_retryable_exhausts_then_fails(make, status):
    fake, sender, sleeps = make(lambda lines, n: (status, {}), max_attempts=5, base_backoff_s=1.0)
    out = sender.send(LINES)
    assert out.delivered == 0 and len(fake.requests) == 5
    assert out.failures == [(LINES, "dataway_status_%d_after_5_attempts" % status)]
    assert sleeps == [0.5, 1.0, 2.0, 4.0]           # exponential, rand()=0 -> half of base*2^k


def test_5xx_then_recovers(make):
    fake, sender, sleeps = make(lambda lines, n: (502, {}) if n < 3 else (200, {}))
    out = sender.send(LINES)
    assert out.delivered == 10 and out.retries == 2 and len(sleeps) == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_other_4xx_fails_without_retry(make, status):
    fake, sender, sleeps = make(lambda lines, n: (status, {}))
    out = sender.send(LINES)
    assert len(fake.requests) == 1 and sleeps == []
    assert out.failures == [(LINES, "dataway_status_%d" % status)]


def test_redirect_not_followed(make):
    fake, sender, _ = make(lambda lines, n: (302, {"Location": "http://evil.example/"}))
    out = sender.send(LINES)
    assert len(fake.requests) == 1
    assert out.failures[0][1] == "dataway_redirect_refused_302"


def test_connection_refused_retried_and_token_not_in_reason():
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()                                       # nothing listens on this port now
    sleeps = []
    sender = DataWaySender("http://127.0.0.1:%d" % port, TOKEN, max_attempts=3,
                           sleep=sleeps.append, rand=lambda: 0.0, timeout_s=2)
    out = sender.send(LINES)
    assert out.failed == 10 and len(sleeps) == 2
    assert out.failures[0][1].startswith("dataway_connection_error_")
    assert TOKEN not in out.failures[0][1]


def test_413_then_5xx_on_one_half(make):
    # First request 413; first half then 200, second half 500 forever.
    def responder(lines, n):
        if n == 1:
            return 413, {}
        return (200, {}) if lines[0] == LINES[0] else (500, {})
    fake, sender, _ = make(responder, max_attempts=2)
    out = sender.send(LINES)
    assert out.delivered == 5
    assert out.failures == [(LINES[5:], "dataway_status_500_after_2_attempts")]


def test_empty_batch_sends_nothing(make):
    fake, sender, _ = make(lambda lines, n: (200, {}))
    out = sender.send([])
    assert out.requests == 0 and fake.requests == []


def test_parse_retry_after():
    assert parse_retry_after("5") == 5.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("soon") is None
    assert parse_retry_after("Thu, 01 Jan 1970 00:00:10 GMT", now=4.0) == 6.0
    assert parse_retry_after("Thu, 01 Jan 1970 00:00:10 GMT", now=20.0) == 0.0


def test_constructor_rejects_bad_input():
    with pytest.raises(ValueError):
        DataWaySender("ftp://x", TOKEN)
    with pytest.raises(ValueError):
        DataWaySender("https://x.example.com", "")
