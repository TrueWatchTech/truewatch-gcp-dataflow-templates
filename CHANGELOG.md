# Changelog

All notable changes to this repository are listed here. Versions follow [Semantic Versioning](https://semver.org/).

## 0.1.1 (pre-release, unreleased)

Dependency release; the template's behaviour, parameters and output do not change.

- Beam SDK base image `apache/beam_python3.12_sdk:2.78.0`
  (`sha256:bf536d721f825259329a396a20947b81ce8d0bbe08472b26f3f149c9957c1e56`), Python 3.12.16, was 2.77.0.
  `apache-beam[gcp]==2.78.0`.
- Pillow 13.0.0 (was 12.3.0, from the base image), now also pinned in `requirements.txt` so the image cannot
  fall back to 12.x. Beam 2.78.0 rather than 2.79.0 because pins must be at least 14 days old; 2.79.0
  (2026-12-23) qualifies from 2027-01-06.
- `requirements-lock.txt` now lists every package in the image (183), taken from the base image's layers.
  The 0.1.0 lock had been resolved separately on macOS and differed from the 0.1.0 image in 137 entries
  (for example it said orjson 3.13.0; the image has 3.12.0), so dependency alerts read the wrong versions.
- New `check_lock.py`, run by the image build after `pip check`: the build fails, before anything is pushed,
  when the image's packages differ from the lock. `tests/test_lock_check.py` proves the check fails on planted
  drift and keeps `requirements.txt`, `requirements-dev.txt` and the Dockerfile's SDK tag in step with the lock.
- `pytest==9.1.1` in `requirements-dev.txt`, the version the base image ships (was 9.2.0).
- Still open, no fixed version exists yet: the Pillow advisory affecting `<=13.0.0`, and the orjson
  advisories affecting `<=3.13.0` (orjson 3.12.0 comes from the Beam base image; the template's code path
  never calls orjson).
- Hosted copy: added after the image is built (spec `gs://truewatch-dataflow-templates/0.1.1/flex/PubSub_to_TrueWatch.json`,
  image tag `0.1.1` and its digest).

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
