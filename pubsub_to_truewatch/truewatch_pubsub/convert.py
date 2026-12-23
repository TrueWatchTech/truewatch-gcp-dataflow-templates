"""Cloud Logging LogEntry JSON -> one TrueWatch line-protocol line.

The record mapping follows TrueWatchTech/google-cloud-log-forwarder (DataWay edition), so one
TrueWatch pipeline and dashboard serve logs from either path:

  measurement          the `source` parameter (default gcp_lb)
  timestamp            LogEntry.timestamp as integer Unix nanoseconds (exact, no float arithmetic)
  tag project          project id taken from LogEntry.logName
  tag log_name         log id after /logs/, URL-decoded
  tag resource_type    LogEntry.resource.type, "unknown" if absent
  tag severity         LogEntry.severity (default "DEFAULT")
  tag google_insert_id LogEntry.insertId
  tag resource_<key>   LogEntry.resource.labels string values; built-in tags are never overwritten
  field message        jsonPayload as compact JSON with sorted keys, or textPayload
  field status         severity mapped to a TrueWatch log status
  field log_timestamp  original RFC 3339 timestamp string
  field receive_timestamp  LogEntry.receiveTimestamp when present
  field http_*         LogEntry.httpRequest, plus http_latency_ms from the Duration string

Addition over the forwarder (expand_json_payload=True): scalar jsonPayload values become fields
named after their key path joined with "_", for example statusDetails, proxyStatus,
enforcedSecurityPolicy_outcome. Keys starting with "@" and lists are left only in `message`.
An expanded key never replaces a field above.

Line-protocol escaping (TrueWatch / DataKit line protocol):
  measurement, tag key, field key   "," "=" and space escaped with a backslash
  tag value                          backslash, CR and LF percent-encoded first (%5C %0D %0A),
                                     then "," "=" and space escaped; an empty tag is omitted
  string field                       backslash and double quote escaped; CR/LF written as \\r \\n
  integer field                      suffix i;  boolean field  true/false
"""
import calendar
import json
import math
import re
import urllib.parse

MAX_LINE_BYTES = 524_288          # one encoded line; larger entries go to the dead-letter topic
MAX_EXPANDED_FIELDS = 64
MAX_EXPAND_DEPTH = 3

MEASUREMENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
LOG_NAME_RE = re.compile(r"^projects/([a-z][a-z0-9\-]{4,28}[a-z0-9])/logs/([A-Za-z0-9._%/\-]{1,512})$")
INSERT_ID_RE = re.compile(r"^[\x21-\x7e]{1,256}$")
RESOURCE_TYPE_RE = re.compile(r"^[a-z][a-z0-9_.\-]{0,62}$")
LABEL_KEY_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
JSON_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
RFC3339_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?"
                        r"(?:([Zz])|([+-])(\d{2}):(\d{2}))$")
LATENCY_RE = re.compile(r"^(\d{1,9})(?:\.(\d{1,9}))?s$")
INT_STRING_RE = re.compile(r"^[0-9]{1,19}$")
MAX_LABEL_VALUE = 1024

HTTP_REQUEST_FIELDS = {"requestMethod": "http_method", "requestUrl": "http_url",
                       "requestSize": "http_request_size", "status": "http_status",
                       "responseSize": "http_response_size", "userAgent": "http_user_agent",
                       "remoteIp": "http_remote_ip", "serverIp": "http_server_ip",
                       "referer": "http_referer", "latency": "http_latency",
                       "protocol": "http_protocol", "cacheLookup": "http_cache_lookup",
                       "cacheHit": "http_cache_hit",
                       "cacheValidatedWithOriginServer": "http_cache_validated",
                       "cacheFillBytes": "http_cache_fill_bytes"}
HTTP_INT_FIELDS = ("requestSize", "status", "responseSize", "cacheFillBytes")
HTTP_BOOL_FIELDS = ("cacheLookup", "cacheHit", "cacheValidatedWithOriginServer")

SEVERITY_STATUS = {"DEFAULT": "info", "DEBUG": "debug", "INFO": "info", "NOTICE": "notice",
                   "WARNING": "warning", "ERROR": "error", "CRITICAL": "critical",
                   "ALERT": "alert", "EMERGENCY": "emerg"}

# Pub/Sub attribute that marks a message whose data is already one line-protocol line. The
# pipeline writes it on lines that failed delivery, so the dead-letter topic can be replayed into
# the input subscription without converting twice.
FORMAT_ATTRIBUTE = "truewatch_format"
FORMAT_LINE_PROTOCOL = "line_protocol"
FORMAT_LOGENTRY = "logentry"


class ConversionError(Exception):
    """The message cannot become a line. The reason is short, stable and contains no payload."""


def _no_nonfinite(_const):
    raise ConversionError("payload_non_finite_number")


def _check_finite(obj):
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ConversionError("payload_non_finite_number")
    elif isinstance(obj, dict):
        for v in obj.values():
            _check_finite(v)
    elif isinstance(obj, list):
        for v in obj:
            _check_finite(v)


def rfc3339_ns(s, what):
    """RFC 3339 string -> integer Unix nanoseconds, exactly."""
    m = RFC3339_RE.match(s) if isinstance(s, str) else None
    if not m:
        raise ConversionError(what + "_not_rfc3339")
    y, mo, d, h, mi, sec = (int(m.group(i)) for i in range(1, 7))
    frac = (m.group(7) or "").ljust(9, "0")
    if not (1 <= mo <= 12 and 1 <= d <= calendar.monthrange(y, mo)[1] and h <= 23 and mi <= 59
            and sec <= 59):
        raise ConversionError(what + "_invalid_calendar_value")
    off = 0
    if m.group(9):
        oh, om = int(m.group(10)), int(m.group(11))
        if oh > 23 or om > 59:
            raise ConversionError(what + "_invalid_utc_offset")
        off = (oh * 3600 + om * 60) * (1 if m.group(9) == "+" else -1)
    ns = (calendar.timegm((y, mo, d, h, mi, sec, 0, 0, 0)) - off) * 1_000_000_000 + int(frac)
    if not 0 <= ns < 1 << 63:
        raise ConversionError(what + "_out_of_range")
    return ns


def resource_label_tags(resource):
    labels = resource.get("labels") if isinstance(resource, dict) else None
    if labels is None:
        return {}
    if not isinstance(labels, dict):
        raise ConversionError("resource_labels_malformed")
    tags = {}
    for key, value in labels.items():
        if isinstance(value, str) and LABEL_KEY_RE.match(key) and len(value) <= MAX_LABEL_VALUE:
            tags["resource_" + key] = value
    return tags


def http_request_fields(http_request):
    if http_request is None:
        return {}
    if not isinstance(http_request, dict):
        raise ConversionError("http_request_malformed")
    fields = {}
    for key, name in HTTP_REQUEST_FIELDS.items():
        value = http_request.get(key)
        if value is None:
            continue
        if key in HTTP_INT_FIELDS:
            if isinstance(value, bool) or not isinstance(value, (int, str)) \
                    or not INT_STRING_RE.match(str(value)):
                raise ConversionError("http_request_%s_not_integer" % key)
            fields[name] = int(value)
        elif key in HTTP_BOOL_FIELDS:
            if not isinstance(value, bool):
                raise ConversionError("http_request_%s_not_boolean" % key)
            fields[name] = value
        elif isinstance(value, str):
            fields[name] = value
        else:
            raise ConversionError("http_request_%s_not_string" % key)
    if "http_latency" in fields:
        m = LATENCY_RE.match(fields["http_latency"])
        if not m:
            raise ConversionError("http_request_latency_not_duration")
        nanos = int(m.group(1)) * 1_000_000_000 + int((m.group(2) or "").ljust(9, "0"))
        fields["http_latency_ms"] = nanos / 1_000_000
    return fields


def json_payload_fields(payload):
    """Scalar jsonPayload values -> {key_path: value}, depth and count bounded, lists skipped."""
    out = {}

    def walk(obj, prefix, depth):
        for key in sorted(obj):
            if len(out) >= MAX_EXPANDED_FIELDS:
                return
            if not isinstance(key, str) or not JSON_KEY_RE.match(key):
                continue                      # "@type", odd keys: kept in message only
            name = prefix + "_" + key if prefix else key
            value = obj[key]
            if isinstance(value, dict):
                if depth < MAX_EXPAND_DEPTH:
                    walk(value, name, depth + 1)
            elif isinstance(value, (str, bool, int, float)):
                out[name] = value

    walk(payload, "", 1)
    return out


def record_from_logentry(entry, source, expand_json_payload=True):
    """Validated LogEntry dict -> record {measurement, time, tags, fields}."""
    if not isinstance(entry, dict):
        raise ConversionError("logentry_not_object")
    insert_id = entry.get("insertId")
    if not isinstance(insert_id, str) or not INSERT_ID_RE.match(insert_id):
        raise ConversionError("insert_id_missing_or_invalid")
    log_name_raw = entry.get("logName")
    m = LOG_NAME_RE.match(log_name_raw) if isinstance(log_name_raw, str) else None
    if not m:
        raise ConversionError("log_name_missing_or_invalid")
    project, log_name = m.group(1), urllib.parse.unquote(m.group(2))

    payload_json, payload_text = entry.get("jsonPayload"), entry.get("textPayload")
    if isinstance(payload_json, dict):
        _check_finite(payload_json)
        message = json.dumps(payload_json, separators=(",", ":"), sort_keys=True,
                             ensure_ascii=False, allow_nan=False)
    elif isinstance(payload_text, str):
        message = payload_text
    elif entry.get("protoPayload") is not None:
        raise ConversionError("proto_payload_not_supported")
    else:
        raise ConversionError("no_json_or_text_payload")

    severity = entry.get("severity", "DEFAULT")
    if severity not in SEVERITY_STATUS:
        raise ConversionError("severity_invalid")

    resource = entry.get("resource")
    if resource is None or (isinstance(resource, dict) and resource.get("type") is None):
        resource_type = "unknown"
    elif isinstance(resource, dict) and isinstance(resource.get("type"), str) \
            and RESOURCE_TYPE_RE.match(resource["type"]):
        resource_type = resource["type"]
    else:
        raise ConversionError("resource_malformed")

    t_ns = rfc3339_ns(entry.get("timestamp"), "timestamp")

    tags = {"project": project, "resource_type": resource_type, "severity": severity,
            "log_name": log_name, "google_insert_id": insert_id}
    fields = {"message": message, "status": SEVERITY_STATUS[severity],
              "log_timestamp": entry["timestamp"]}
    if isinstance(entry.get("receiveTimestamp"), str):
        rfc3339_ns(entry["receiveTimestamp"], "receive_timestamp")
        fields["receive_timestamp"] = entry["receiveTimestamp"]
    for key, value in resource_label_tags(resource).items():
        tags.setdefault(key, value)
    fields.update(http_request_fields(entry.get("httpRequest")))
    if expand_json_payload and isinstance(payload_json, dict):
        for key, value in json_payload_fields(payload_json).items():
            fields.setdefault(key, value)
    return {"measurement": source, "time": t_ns, "tags": tags, "fields": fields}


# ------------------------------------------------------------------ line protocol
def esc_key(s):
    """Measurement, tag key, field key."""
    return s.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def esc_tag_value(s):
    s = s.replace("\\", "%5C").replace("\r", "%0D").replace("\n", "%0A")
    return esc_key(s)


def esc_str_field(s):
    return s.replace("\\", "\\\\").replace('"', '\\"').replace("\r", "\\r").replace("\n", "\\n")


def field_value(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return "%di" % v
    if isinstance(v, float):
        if not math.isfinite(v):
            raise ConversionError("field_non_finite_number")
        return repr(v)
    return '"%s"' % esc_str_field(str(v))


def to_line(record):
    """Record -> one line-protocol line as UTF-8 bytes (no trailing newline)."""
    tag_part = "".join(",%s=%s" % (esc_key(k), esc_tag_value(v))
                       for k, v in sorted(record["tags"].items()) if isinstance(v, str) and v)
    field_part = ",".join("%s=%s" % (esc_key(k), field_value(v))
                          for k, v in sorted(record["fields"].items()))
    line = ("%s%s %s %d" % (esc_key(record["measurement"]), tag_part, field_part,
                            record["time"])).encode("utf-8")
    if len(line) > MAX_LINE_BYTES:
        raise ConversionError("line_too_large")
    return line


def validate_line(data):
    """A replayed line-protocol message: one non-empty line within the size bound."""
    if not isinstance(data, (bytes, bytearray)) or not data:
        raise ConversionError("line_empty")
    if b"\n" in data or b"\r" in data:
        raise ConversionError("line_contains_newline")
    if len(data) > MAX_LINE_BYTES:
        raise ConversionError("line_too_large")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        raise ConversionError("line_not_utf8")
    return bytes(data)


def message_to_line(data, attributes, source, expand_json_payload=True):
    """Pub/Sub message data (+ attributes) -> one line. Raises ConversionError."""
    if (attributes or {}).get(FORMAT_ATTRIBUTE) == FORMAT_LINE_PROTOCOL:
        return validate_line(data)
    if not data:
        raise ConversionError("message_empty")
    try:
        entry = json.loads(data.decode("utf-8"), parse_constant=_no_nonfinite)
    except ConversionError:
        raise
    except (UnicodeDecodeError, ValueError):
        raise ConversionError("message_not_json")
    return to_line(record_from_logentry(entry, source, expand_json_payload))
