"""Beam wiring on the DirectRunner (batch mode, no Pub/Sub, no network). Skipped without Beam."""
import pathlib

import pytest

beam = pytest.importorskip("apache_beam")
from apache_beam.io.gcp.pubsub import PubsubMessage  # noqa: E402
from apache_beam.options.pipeline_options import PipelineOptions  # noqa: E402
from apache_beam.testing.test_pipeline import TestPipeline  # noqa: E402
from apache_beam.testing.util import assert_that, equal_to  # noqa: E402

from truewatch_pubsub import pipeline as pl  # noqa: E402
from truewatch_pubsub.convert import FORMAT_ATTRIBUTE, FORMAT_LINE_PROTOCOL  # noqa: E402
from truewatch_pubsub.sender import SendOutcome  # noqa: E402

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
SENT = []


class FakeSender:
    """Accepts lines whose text contains no 'reject'; records every chunk it was given."""

    def send(self, lines):
        SENT.append(list(lines))
        out = SendOutcome()
        bad = [l for l in lines if b"reject" in l]
        out.delivered = len(lines) - len(bad)
        out.requests = out.bodies = 1
        out.bytes_raw, out.bytes_gzip = 10 * len(lines), len(lines)
        if bad:
            out.failures.append((bad, "dataway_status_400"))
        return out

    def close(self):
        pass


class FakeSendFn(pl.SendFn):
    def make_sender(self):
        return FakeSender()


def opts(**extra):
    args = ["--inputSubscription=projects/p/subscriptions/sub", "--deadLetterTopic=projects/p/topics/dlq",
            "--site=id1", "--batchSize=3", "--numShards=2"]
    args += ["--%s=%s" % kv for kv in extra.items()]
    return PipelineOptions(args).view_as(pl.TrueWatchOptions)


def test_validate_defaults_and_bounds():
    o = opts()
    assert pl.validate(o) == "https://id1-openway.truewatch.com"
    assert (o.source, o.batchMaxBytes, o.batchMaxDelaySeconds, o.gzip, o.toHeadless) == \
        ("gcp_lb", 1_048_576, 2.0, True, True)
    with pytest.raises(ValueError):
        pl.validate(opts(batchMaxBytes=10))


def test_convert_routes_bad_messages_to_dead_letter():
    good = (FIXTURES / "lb_backend_200.json").read_bytes()
    golden = (FIXTURES / "lb_backend_200.lp").read_bytes().rstrip(b"\n")
    with TestPipeline() as p:
        res = (p | beam.Create([PubsubMessage(good, {}), PubsubMessage(b"oops", {"k": "v"})])
               | beam.ParDo(pl.ConvertFn("gcp_lb", True)).with_outputs(pl.DEAD, main="lines"))
        assert_that(res.lines, equal_to([golden]), label="lines")
        assert_that(res[pl.DEAD] | beam.Map(lambda m: (m.data, sorted(m.attributes.items()))),
                    equal_to([(b"oops", [("k", "v"), ("truewatch_error", "message_not_json"),
                                         ("truewatch_format", "logentry"),
                                         ("truewatch_stage", "convert")])]),
                    label="dead")


def test_deliver_batches_and_dead_letters_failed_lines():
    SENT.clear()
    o = opts()
    lines = [b"m f=%di %d" % (i, i) for i in range(7)] + [b"m reject=1i 1"]
    send_fn = FakeSendFn(pl.validate(o), None, True, True, o.batchMaxBytes, o.batchSize,
                         o.maxAttempts)
    # The legacy in-process DirectRunner trips an assertion on GroupIntoBatches' state/timers in
    # batch mode; Prism (Beam's portable local runner) runs it.
    with TestPipeline(runner="PrismRunner") as p:
        dead = pl.deliver(p | beam.Create(lines), o, None, send_fn=send_fn)
        assert_that(dead | beam.Map(lambda m: (m.data, m.attributes)),
                    equal_to([(b"m reject=1i 1", {"truewatch_error": "dataway_status_400",
                                                  "truewatch_stage": "send",
                                                  FORMAT_ATTRIBUTE: FORMAT_LINE_PROTOCOL})]))
    sent = [l for chunk in SENT for l in chunk]
    assert sorted(sent) == sorted(lines)                  # every line offered exactly once
    assert all(len(chunk) <= 3 for chunk in SENT)         # batchSize respected


def test_send_counters_reported_as_beam_metrics():
    from apache_beam.metrics.metric import MetricsFilter
    SENT.clear()
    o = opts()
    lines = [b"m f=%di %d" % (i, i) for i in range(7)]
    send_fn = FakeSendFn(pl.validate(o), None, True, True, o.batchMaxBytes, o.batchSize,
                         o.maxAttempts)
    p = TestPipeline(runner="PrismRunner")
    pl.deliver(p | beam.Create(lines), o, None, send_fn=send_fn)
    result = p.run()
    result.wait_until_finish()

    def total(name):
        res = result.metrics().query(MetricsFilter().with_namespace(pl.NS).with_name(name))
        return sum(c.committed for c in res["counters"])
    assert total("batches") == total("requests") == len(SENT)
    assert (total("bytes_raw"), total("bytes_gzip"), total("lines_delivered")) == (70, 7, 7)


def test_metadata_matches_options():
    import argparse
    import json
    import re
    meta = json.loads((pathlib.Path(__file__).parent.parent / "metadata.json").read_text())
    parser = argparse.ArgumentParser()
    pl.TrueWatchOptions._add_argparse_args(parser)
    option_names = {a.dest for a in parser._actions if a.dest != "help"}
    assert {p["name"] for p in meta["parameters"]} == option_names
    defaults = vars(parser.parse_args([]))
    for p in meta["parameters"]:
        d = defaults[p["name"]]
        if d is not None:
            value = str(d).lower() if isinstance(d, bool) else str(d)
            assert any(re.match(r, value) for r in p["regexes"]), p["name"]
