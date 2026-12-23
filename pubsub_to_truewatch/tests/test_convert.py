import datetime
import json
import pathlib

import pytest

from truewatch_pubsub import convert
from truewatch_pubsub.convert import ConversionError, message_to_line

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
SAMPLES = ["lb_backend_200", "lb_regional_503", "lb_armor_deny_403"]


def load(name):
    return (FIXTURES / (name + ".json")).read_bytes()


def entry(name):
    return json.loads(load(name))


@pytest.mark.parametrize("name", SAMPLES)
def test_golden(name):
    expected = (FIXTURES / (name + ".lp")).read_bytes().rstrip(b"\n")
    assert message_to_line(load(name), {}, "gcp_lb") == expected


@pytest.mark.parametrize("name", SAMPLES)
def test_one_line_and_timestamp_exact(name):
    line = message_to_line(load(name), {}, "gcp_lb")
    assert b"\n" not in line
    e = entry(name)
    ts = int(line.rsplit(b" ", 1)[1])
    dt = datetime.datetime.fromisoformat(e["timestamp"].replace("Z", "+00:00"))
    frac = e["timestamp"].split(".")[1].rstrip("Z").ljust(9, "0")
    assert ts == int(dt.replace(microsecond=0).timestamp()) * 1_000_000_000 + int(frac)


def test_backend_200_mapping():
    rec = convert.record_from_logentry(entry("lb_backend_200"), "gcp_lb")
    t, f = rec["tags"], rec["fields"]
    assert t["project"] == "example-lb-project"
    assert t["log_name"] == "requests"
    assert t["resource_type"] == "http_load_balancer"
    assert t["resource_backend_service_name"] == "web-backend"
    assert t["google_insert_id"] == "1a2b3c4d5e6f7g"
    assert f["status"] == "info"
    assert f["http_status"] == 200 and isinstance(f["http_status"], int)
    assert f["http_request_size"] == 1012
    assert f["http_cache_lookup"] is True and f["http_cache_hit"] is False
    assert f["http_latency_ms"] == pytest.approx(6.023)
    assert f["statusDetails"] == "response_sent_by_backend"
    assert f["securityPolicyRequestData_remoteIpInfo_regionCode"] == "TW"
    assert "cacheDecision" not in f                      # lists stay in message only
    assert not any(k.startswith("@") for k in f)
    assert json.loads(f["message"])["cacheDecision"] == ["RESPONSE_HAS_CONTENT_TYPE",
                                                         "CACHE_MODE_USE_ORIGIN_HEADERS"]


def test_regional_503_mapping():
    line = message_to_line(load("lb_regional_503"), {}, "gcp_lb")
    rec = convert.record_from_logentry(entry("lb_regional_503"), "gcp_lb")
    assert "resource_backend_name" not in line.decode()  # empty label omitted
    assert rec["fields"]["enforcedSecurityPolicy_rateLimitAction_outcome"] == \
        "RATE_LIMIT_THRESHOLD_CONFORM"
    assert rec["fields"]["status"] == "warning"
    # quotes and backslash inside string fields are escaped
    assert b'http_url="http://api.example.com/v1/items?filter=name=\\"x y\\"&path=C:\\\\tmp"' in line
    assert b'proxyStatus="error=\\"destination_unavailable\\"; ' in line


def test_armor_deny_mapping():
    rec = convert.record_from_logentry(entry("lb_armor_deny_403"), "gcp_lb")
    assert rec["fields"]["statusDetails"] == "denied_by_security_policy"
    assert rec["fields"]["enforcedSecurityPolicy_outcome"] == "DENY"
    assert rec["fields"]["enforcedSecurityPolicy_priority"] == 1000
    assert rec["fields"]["http_status"] == 403


def test_expand_off_matches_forwarder_field_set():
    rec = convert.record_from_logentry(entry("lb_backend_200"), "gcp_lb", expand_json_payload=False)
    assert set(rec["fields"]) == {
        "message", "status", "log_timestamp", "receive_timestamp", "http_method", "http_url",
        "http_request_size", "http_status", "http_response_size", "http_user_agent",
        "http_remote_ip", "http_server_ip", "http_latency", "http_latency_ms", "http_protocol",
        "http_cache_lookup", "http_cache_hit"}


def test_expanded_key_never_replaces_mapped_field():
    e = entry("lb_backend_200")
    e["jsonPayload"]["status"] = "from-payload"
    e["jsonPayload"]["message"] = "from-payload"
    rec = convert.record_from_logentry(e, "gcp_lb")
    assert rec["fields"]["status"] == "info"
    assert rec["fields"]["message"].startswith("{")


def test_resource_label_never_replaces_builtin_tag():
    e = entry("lb_backend_200")
    e["resource"]["labels"]["type"] = "x"        # would be resource_type
    rec = convert.record_from_logentry(e, "gcp_lb")
    assert rec["tags"]["resource_type"] == "http_load_balancer"


def test_text_payload():
    e = {"insertId": "abc", "logName": "projects/example-lb-project/logs/syslog",
         "timestamp": "2026-11-20T00:00:00Z", "textPayload": "line one\nline \"two\"",
         "severity": "ERROR"}
    line = message_to_line(json.dumps(e).encode(), None, "gcp_text")
    assert line.startswith(b"gcp_text,")
    assert b'message="line one\\nline \\"two\\""' in line
    assert b'status="error"' in line
    assert b"resource_type=unknown" in line


def test_log_name_is_url_decoded():
    e = entry("lb_armor_deny_403")
    e["logName"] = "projects/example-lb-project/logs/cloudaudit.googleapis.com%2Factivity"
    rec = convert.record_from_logentry(e, "gcp_lb")
    assert rec["tags"]["log_name"] == "cloudaudit.googleapis.com/activity"


# ------------------------------------------------------------------ escaping
def test_escape_key_and_measurement():
    assert convert.esc_key("a b,c=d") == "a\\ b\\,c\\=d"


def test_escape_tag_value():
    assert convert.esc_tag_value("a b,c=d") == "a\\ b\\,c\\=d"
    assert convert.esc_tag_value("C:\\x\ny\r") == "C:%5Cx%0Ay%0D"


def test_escape_string_field():
    assert convert.esc_str_field('say "hi"\\ok\r\n') == 'say \\"hi\\"\\\\ok\\r\\n'


def test_field_value_types():
    assert convert.field_value(True) == "true"
    assert convert.field_value(False) == "false"
    assert convert.field_value(7) == "7i"
    assert convert.field_value(1.5) == "1.5"
    assert convert.field_value("x") == '"x"'
    with pytest.raises(ConversionError):
        convert.field_value(float("nan"))


def test_to_line_escapes_everything():
    rec = {"measurement": "m,1", "time": 5,
           "tags": {"k 1": "v=1", "empty": ""},
           "fields": {"f,1": 'a"b', "n": 3}}
    assert convert.to_line(rec) == b'm\\,1,k\\ 1=v\\=1 f\\,1="a\\"b",n=3i 5'


def test_unicode_kept_as_utf8():
    e = entry("lb_armor_deny_403")
    e["httpRequest"]["userAgent"] = "瀏覽器"
    line = message_to_line(json.dumps(e).encode(), {}, "gcp_lb")
    assert 'http_user_agent="瀏覽器"'.encode() in line


# ------------------------------------------------------------------ rejects
@pytest.mark.parametrize("mutate,reason", [
    (lambda e: e.pop("insertId"), "insert_id_missing_or_invalid"),
    (lambda e: e.update(logName="User1"), "log_name_missing_or_invalid"),
    (lambda e: e.update(timestamp="yesterday"), "timestamp_not_rfc3339"),
    (lambda e: e.update(timestamp="2026-02-30T00:00:00Z"), "timestamp_invalid_calendar_value"),
    (lambda e: e.update(severity="LOUD"), "severity_invalid"),
    (lambda e: e["httpRequest"].update(status="two hundred"), "http_request_status_not_integer"),
    (lambda e: e["httpRequest"].update(latency="5ms"), "http_request_latency_not_duration"),
    (lambda e: e["httpRequest"].update(cacheHit="yes"), "http_request_cacheHit_not_boolean"),
    (lambda e: (e.pop("jsonPayload"), e.update(protoPayload={})), "proto_payload_not_supported"),
    (lambda e: e.pop("jsonPayload"), "no_json_or_text_payload"),
    (lambda e: e.update(resource="lb"), "resource_malformed"),
])
def test_rejects(mutate, reason):
    e = entry("lb_backend_200")
    mutate(e)
    with pytest.raises(ConversionError) as ei:
        message_to_line(json.dumps(e).encode(), {}, "gcp_lb")
    assert str(ei.value) == reason


def test_rejects_non_json_and_nan():
    with pytest.raises(ConversionError, match="message_not_json"):
        message_to_line(b"not json", {}, "gcp_lb")
    with pytest.raises(ConversionError, match="payload_non_finite_number"):
        message_to_line(b'{"jsonPayload": {"x": NaN}}', {}, "gcp_lb")
    with pytest.raises(ConversionError, match="message_empty"):
        message_to_line(b"", {}, "gcp_lb")


def test_rejects_too_large_line():
    e = entry("lb_backend_200")
    e["httpRequest"]["requestUrl"] = "https://x.example.com/" + "a" * convert.MAX_LINE_BYTES
    with pytest.raises(ConversionError, match="line_too_large"):
        message_to_line(json.dumps(e).encode(), {}, "gcp_lb")


def test_timezone_offset():
    assert convert.rfc3339_ns("2026-11-20T08:00:00+08:00", "t") == \
        convert.rfc3339_ns("2026-11-20T00:00:00Z", "t")
    assert convert.rfc3339_ns("1970-01-01T00:00:00.000000001Z", "t") == 1


# ------------------------------------------------------------------ replay of line protocol
def test_replayed_line_passes_through():
    line = message_to_line(load("lb_backend_200"), {}, "gcp_lb")
    attrs = {convert.FORMAT_ATTRIBUTE: convert.FORMAT_LINE_PROTOCOL}
    assert message_to_line(line, attrs, "other_source") == line


@pytest.mark.parametrize("data,reason", [
    (b"", "line_empty"), (b"a b=1i 1\nc d=1i 2", "line_contains_newline"),
    (b"\xff\xfe", "line_not_utf8")])
def test_replayed_line_rejects(data, reason):
    attrs = {convert.FORMAT_ATTRIBUTE: convert.FORMAT_LINE_PROTOCOL}
    with pytest.raises(ConversionError, match=reason):
        message_to_line(data, attrs, "gcp_lb")
