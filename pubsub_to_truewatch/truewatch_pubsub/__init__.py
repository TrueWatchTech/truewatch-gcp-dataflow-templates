"""Pub/Sub (Cloud Logging LogEntry) to TrueWatch DataWay, as a Dataflow Flex template.

The modules convert, batching, sender and config are plain Python and do not import Apache Beam,
so they can be tested without a runner. pipeline wires them into a Beam streaming pipeline.
"""

VERSION = "0.1.0"
USER_AGENT = "truewatch-dataflow-templates/pubsub_to_truewatch/" + VERSION
