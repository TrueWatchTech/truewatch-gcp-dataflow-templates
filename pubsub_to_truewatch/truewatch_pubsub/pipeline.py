"""Beam streaming pipeline: Pub/Sub -> line protocol -> batched gzip POST to DataWay.

  ReadFromPubSub(subscription, with_attributes=True)
    -> Convert            main: line bytes        dead: original message + error attributes
    -> key by random shard, GroupIntoBatches.WithShardedKey(batchSize, batchMaxDelaySeconds)
    -> Send               cut each group to <= batchMaxBytes, POST, retry/split; failed lines
                          go out as one dead-letter message per line (truewatch_format=line_protocol)
  dead letters -> WriteToPubSub(deadLetterTopic, with_attributes=True)

Dataflow retries a failing bundle forever, so nothing here raises for bad data or a bad response:
every failure becomes a dead-letter message. Replaying the dead-letter topic into the input
subscription works for both kinds: original LogEntry messages are converted again, line-protocol
messages are passed through.
"""
import logging
import random
import re
from typing import Tuple

import apache_beam as beam
from apache_beam.io.gcp.pubsub import PubsubMessage
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from . import config
from .batching import chunk_lines
from .convert import (FORMAT_ATTRIBUTE, FORMAT_LINE_PROTOCOL, FORMAT_LOGENTRY, ConversionError,
                      message_to_line)
from .sender import DataWaySender

DEAD = "dead"
SUBSCRIPTION_RE = re.compile(r"^projects/[^/\s]+/subscriptions/[A-Za-z][A-Za-z0-9._~%+\-]{2,254}$")
TOPIC_RE = re.compile(r"^projects/[^/\s]+/topics/[A-Za-z][A-Za-z0-9._~%+\-]{2,254}$")
NS = "truewatch"


def _bool(s):
    v = str(s).strip().lower()
    if v in ("true", "1", "yes"):
        return True
    if v in ("false", "0", "no"):
        return False
    raise ValueError("expected true or false, got %r" % s)


class TrueWatchOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--inputSubscription", default=None,
                            help="projects/<p>/subscriptions/<s> (pull subscription)")
        parser.add_argument("--deadLetterTopic", default=None,
                            help="projects/<p>/topics/<t> for messages that could not be delivered")
        parser.add_argument("--site", default=None, help="TrueWatch site id, e.g. id1, ap1, us1")
        parser.add_argument("--url", default=None,
                            help="DataWay base URL instead of site, e.g. https://<host>")
        parser.add_argument("--tokenSecretId", default=None,
                            help="projects/<p>/secrets/<name>[/versions/<v>] holding a Client Token")
        parser.add_argument("--source", default="gcp_lb", help="TrueWatch log source")
        parser.add_argument("--batchSize", type=int, default=500)
        parser.add_argument("--batchMaxBytes", type=int, default=1_048_576)
        parser.add_argument("--batchMaxDelaySeconds", type=float, default=2.0)
        parser.add_argument("--numShards", type=int, default=16)
        parser.add_argument("--maxAttempts", type=int, default=5)
        parser.add_argument("--toHeadless", type=_bool, default=True)
        parser.add_argument("--gzip", type=_bool, default=True)
        parser.add_argument("--expandJsonPayload", type=_bool, default=True)


def dead_letter(data, error, stage, fmt, attributes=None):
    attrs = dict(attributes or {})
    attrs.update({"truewatch_error": error[:256], "truewatch_stage": stage, FORMAT_ATTRIBUTE: fmt})
    return PubsubMessage(data=data, attributes=attrs)


class ConvertFn(beam.DoFn):
    def __init__(self, source, expand_json_payload):
        self.source, self.expand = source, expand_json_payload
        self.ok = Metrics.counter(NS, "converted")
        self.bad = Metrics.counter(NS, "conversion_failed")

    def process(self, msg):
        attrs = msg.attributes or {}
        try:
            line = message_to_line(msg.data, attrs, self.source, self.expand)
        except ConversionError as e:
            self.bad.inc()
            fmt = attrs.get(FORMAT_ATTRIBUTE, FORMAT_LOGENTRY)
            yield beam.pvalue.TaggedOutput(DEAD, dead_letter(msg.data or b"", str(e), "convert", fmt,
                                                             attrs))
            return
        self.ok.inc()
        yield line


class SendFn(beam.DoFn):
    def __init__(self, base_url, token_secret_id, to_headless, use_gzip, max_bytes, max_count,
                 max_attempts):
        self.base_url, self.token_secret_id = base_url, token_secret_id
        self.to_headless, self.use_gzip = to_headless, use_gzip
        self.max_bytes, self.max_count, self.max_attempts = max_bytes, max_count, max_attempts
        self.sender = None
        self.delivered = Metrics.counter(NS, "lines_delivered")
        self.failed = Metrics.counter(NS, "lines_failed")
        self.requests = Metrics.counter(NS, "requests")
        self.retries = Metrics.counter(NS, "retries")
        self.splits = Metrics.counter(NS, "splits_413")
        # Compression ratio = bytes_raw / bytes_gzip over the same bodies; retries are not counted
        # again, so these measure the data, not the wire.
        self.bodies = Metrics.counter(NS, "batches")
        self.bytes_raw = Metrics.counter(NS, "bytes_raw")
        self.bytes_gzip = Metrics.counter(NS, "bytes_gzip")

    def make_sender(self):
        token = config.load_token(self.token_secret_id)
        return DataWaySender(self.base_url, token, to_headless=self.to_headless,
                             use_gzip=self.use_gzip, max_attempts=self.max_attempts)

    def setup(self):
        self.sender = self.make_sender()

    def teardown(self):
        if self.sender is not None:
            self.sender.close()

    def process(self, keyed_batch):
        _, lines = keyed_batch
        for chunk in chunk_lines(list(lines), self.max_bytes, self.max_count):
            out = self.sender.send(chunk)
            self.delivered.inc(out.delivered)
            self.requests.inc(out.requests)
            self.retries.inc(out.retries)
            self.splits.inc(out.splits)
            self.bodies.inc(out.bodies)
            self.bytes_raw.inc(out.bytes_raw)
            self.bytes_gzip.inc(out.bytes_gzip)
            for failed_lines, reason in out.failures:
                self.failed.inc(len(failed_lines))
                logging.warning("truewatch: %d lines to dead letter: %s", len(failed_lines), reason)
                for line in failed_lines:
                    yield dead_letter(line, reason, "send", FORMAT_LINE_PROTOCOL)


def validate(opts):
    # Checked here rather than with argparse required=True: Beam registers every PipelineOptions
    # subclass globally, so a required flag would break unrelated option parsing in-process.
    if not SUBSCRIPTION_RE.match(opts.inputSubscription or ""):
        raise config.ConfigError("inputSubscription must be projects/<p>/subscriptions/<s>")
    if not TOPIC_RE.match(opts.deadLetterTopic or ""):
        raise config.ConfigError("deadLetterTopic must be projects/<p>/topics/<t>")
    base_url = config.resolve_base_url(opts.site, opts.url)
    config.validate_source(opts.source)
    if opts.tokenSecretId:
        config.normalise_secret_id(opts.tokenSecretId)
    if not 1 <= opts.batchSize <= 10_000:
        raise config.ConfigError("batchSize must be 1..10000")
    if not 65_536 <= opts.batchMaxBytes <= 8_388_608:
        raise config.ConfigError("batchMaxBytes must be 65536..8388608")
    if not 0 < opts.batchMaxDelaySeconds <= 60:
        raise config.ConfigError("batchMaxDelaySeconds must be in (0, 60]")
    if not 1 <= opts.numShards <= 1024:
        raise config.ConfigError("numShards must be 1..1024")
    if not 1 <= opts.maxAttempts <= 20:
        raise config.ConfigError("maxAttempts must be 1..20")
    return base_url


def deliver(lines, opts, base_url, send_fn=None):
    """lines PCollection -> dead-letter PCollection (shared by run() and tests)."""
    shards = opts.numShards
    send_fn = send_fn or SendFn(base_url, opts.tokenSecretId, opts.toHeadless, opts.gzip,
                                opts.batchMaxBytes, opts.batchSize, opts.maxAttempts)
    return (lines
            | "KeyByShard" >> beam.Map(lambda line: (random.randrange(shards), line))
            .with_output_types(Tuple[int, bytes])
            | "Batch" >> beam.GroupIntoBatches.WithShardedKey(
                opts.batchSize, max_buffering_duration_secs=opts.batchMaxDelaySeconds)
            | "Send" >> beam.ParDo(send_fn))


def run(argv=None):
    options = PipelineOptions(argv)
    options.view_as(StandardOptions).streaming = True
    opts = options.view_as(TrueWatchOptions)
    base_url = validate(opts)
    with beam.Pipeline(options=options) as p:
        converted = (p
                     | "Read" >> beam.io.ReadFromPubSub(subscription=opts.inputSubscription,
                                                        with_attributes=True)
                     | "Convert" >> beam.ParDo(ConvertFn(opts.source, opts.expandJsonPayload))
                     .with_outputs(DEAD, main="lines"))
        send_dead = deliver(converted.lines, opts, base_url)
        ((converted[DEAD], send_dead)
         | "DeadLetters" >> beam.Flatten()
         | "WriteDeadLetters" >> beam.io.WriteToPubSub(opts.deadLetterTopic, with_attributes=True))
