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
