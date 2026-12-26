# Changelog

All notable changes to this repository are listed here. Versions follow [Semantic Versioning](https://semver.org/).

## 0.1.0 (pre-release)

Initial release.

- Pub/Sub to TrueWatch Python Flex template: reads Cloud Logging `LogEntry` messages from a Pub/Sub pull
  subscription, converts them to TrueWatch line protocol and sends them in gzip batches to TrueWatch DataWay.
- Dead-letter Pub/Sub topic with the failure stage, format and reason as message attributes; replay of
  converted lines without converting again.
- Client Token read from Secret Manager; workspace tokens are refused.
- Console walkthrough with screenshots, and setup, build and run instructions.
- Hosted copy, readable by anyone: spec `gs://truewatch-dataflow-templates/0.1.0/flex/PubSub_to_TrueWatch.json`,
  image `asia-docker.pkg.dev/truewatch-saas-public/dataflow-templates/pubsub-to-truewatch:0.1.0`
  (`sha256:9821fb752868a34e3347401ec8965332ad03b56f040a823f1cd1b9699b1b7835`). README section
  "Use the hosted template" gives the run command and the six worker roles; the worker needs no role in the
  hosting project.
