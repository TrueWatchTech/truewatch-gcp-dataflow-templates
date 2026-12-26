# TrueWatch Dataflow Templates

Google Cloud Dataflow templates that send data to [TrueWatch](https://www.truewatch.com).

| Template | What it does |
|---|---|
| [Pub/Sub to TrueWatch](#pubsub-to-truewatch) (`pubsub_to_truewatch/`) | Streams Cloud Logging entries, such as HTTP(S) load balancer logs, from a Pub/Sub subscription to TrueWatch. Python Flex template. |

Status: **pre-release (0.1.0).** You can run the copy TrueWatch hosts (see [Use the hosted template](#use-the-hosted-template)) or build your
own (see [Build your own copy](#build-your-own-copy)). Changes are listed in [CHANGELOG.md](CHANGELOG.md).

Step-by-step console walkthrough with screenshots: [docs/run-from-the-console.md](docs/run-from-the-console.md).

Questions and problems: open an issue in this repository, or contact TrueWatch support through your usual
TrueWatch channel. Security issues: see [SECURITY.md](SECURITY.md).

---

## Pub/Sub to TrueWatch

The template reads Cloud Logging `LogEntry` messages from a Pub/Sub pull subscription, turns each one into a
TrueWatch log record, and sends them to TrueWatch in compressed batches. A message it cannot convert or deliver
is written to a dead-letter Pub/Sub topic with the reason attached, so nothing is dropped silently.

```text
Cloud Logging sink -> Pub/Sub topic -> pull subscription
  -> Dataflow job: parse LogEntry -> line protocol -> batch (count, bytes, time) -> gzip POST to
     https://<site>-openway.truewatch.com/v1/write/logging
  -> anything that cannot be converted or delivered -> dead-letter Pub/Sub topic
```

Supported entries: `jsonPayload` and `textPayload`. Audit logs (`protoPayload`) are not supported and go to the
dead-letter topic. There is no user-defined function (UDF) hook; choose which logs to send with the log sink's
filter.

### Terms

| Term | Meaning |
|---|---|
| Site | The TrueWatch region your workspace lives in, written as a short ID such as `id1`, `ap1` or `us1`. If you do not know yours, ask TrueWatch support. |
| DataWay | TrueWatch's data intake service. Each site has a public one at `https://<site>-openway.truewatch.com`; some customers run a private DataWay with their own host name. |
| Client Token | A write-only TrueWatch credential that lets a client send data to the public DataWay. A workspace Admin or Owner creates it in the TrueWatch console under **Management > Client Token Management** ([TrueWatch docs](https://docs.truewatch.com/management/client-token/)). The template only accepts a Client Token; a workspace token (`tkn_...`) is refused at start. |
| Line protocol | The text format DataWay accepts: one record per line, with a source name, tags, fields and a timestamp. The template writes it for you. |
| `to_headless` | A flag on the write URL that a Client Token needs. The template adds it by default (`toHeadless=true`). |

### Before you start

You need, in the project that runs the job:

- These APIs enabled: Dataflow, Compute Engine, Pub/Sub, Cloud Logging, Secret Manager and Artifact Registry,
  and Cloud Build to build the template yourself. The commands below enable them.
- Load balancer request logging turned on for the backend services you want to send. It is off by default for
  new backend services.
- A Pub/Sub topic that a Log Router sink writes to, and a **pull** subscription on it.
- A second Pub/Sub topic for dead letters, with its own pull subscription so you can read and replay them.
- A TrueWatch Client Token (see [Terms](#terms)) stored in Secret Manager.
- A Cloud Storage bucket for the template spec and for Dataflow staging and temporary files.
- A worker service account with the roles below.
- Outbound HTTPS from the workers to `<site>-openway.truewatch.com` (or your DataWay host). Workers without
  external IP addresses need Cloud NAT for that, and Private Google Access on their subnetwork to reach Pub/Sub,
  Secret Manager and Artifact Registry.

Worker service account roles:

| Role | Granted on |
|---|---|
| Dataflow Worker (`roles/dataflow.worker`) | project |
| Logs Writer (`roles/logging.logWriter`) | project |
| Storage Object Admin (`roles/storage.objectAdmin`) | the staging and temp bucket |
| Artifact Registry Reader (`roles/artifactregistry.reader`) | the repository holding the template image (only when you build your own copy) |
| Pub/Sub Subscriber (`roles/pubsub.subscriber`) | the input subscription |
| Pub/Sub Publisher (`roles/pubsub.publisher`) | the dead-letter topic |
| Secret Manager Secret Accessor (`roles/secretmanager.secretAccessor`) | the token secret |

The person who launches the job needs permission to create Dataflow jobs (for example Dataflow Developer,
`roles/dataflow.developer`) and Service Account User (`roles/iam.serviceAccountUser`) on the worker account.

### Set up the Google Cloud resources

Run these from a shell with the Google Cloud CLI, signed in as someone who can enable APIs, create resources
and grant roles in the project. Set the variables once; every later command on this page uses them.

```bash
PROJECT=<project-id>          # project that runs the job
REGION=<region>               # for example asia-east1; the job, repository and bucket all use it
BUCKET=<bucket-name>          # new bucket for the template spec, staging and temp files
REPO=<artifact-registry-repo> # new Docker repository for the template image
SA_NAME=tw-dataflow-worker
SA=$SA_NAME@$PROJECT.iam.gserviceaccount.com
VER=0.1.0

# 1. APIs.
gcloud services enable dataflow.googleapis.com compute.googleapis.com pubsub.googleapis.com \
  logging.googleapis.com secretmanager.googleapis.com \
  cloudbuild.googleapis.com artifactregistry.googleapis.com --project "$PROJECT"

# 2. Bucket and Docker repository.
gcloud storage buckets create "gs://$BUCKET" --project "$PROJECT" --location "$REGION" \
  --uniform-bucket-level-access
gcloud artifacts repositories create "$REPO" --project "$PROJECT" --location "$REGION" \
  --repository-format docker --immutable-tags

# 3. Worker service account.
gcloud iam service-accounts create "$SA_NAME" --project "$PROJECT" --display-name "Pub/Sub to TrueWatch worker"

# 4. Topic and pull subscription for the logs, and the same for dead letters.
gcloud pubsub topics create tw-logs --project "$PROJECT"
gcloud pubsub subscriptions create tw-logs-sub --topic tw-logs --project "$PROJECT"
gcloud pubsub topics create tw-logs-dlq --project "$PROJECT"
gcloud pubsub subscriptions create tw-logs-dlq-sub --topic tw-logs-dlq --project "$PROJECT"

# 5. The Client Token. Paste it at the hidden prompt: it is not shown on screen and does not land in
#    your shell history. Works in bash and zsh.
gcloud secrets create tw-client-token --project "$PROJECT" --replication-policy automatic
printf 'Client Token: '; read -rs TW_TOKEN; printf '\n'
printf '%s' "$TW_TOKEN" | gcloud secrets versions add tw-client-token --project "$PROJECT" --data-file=-
unset TW_TOKEN

# 6. Worker roles, each on the narrowest resource. Right after the account is created, a binding can
#    answer that the account does not exist; wait a minute and run that line again.
gcloud projects add-iam-policy-binding "$PROJECT" --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/dataflow.worker --condition None
gcloud projects add-iam-policy-binding "$PROJECT" --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/logging.logWriter --condition None
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member "serviceAccount:$SA" --role roles/storage.objectAdmin
gcloud artifacts repositories add-iam-policy-binding "$REPO" --project "$PROJECT" --location "$REGION" \
  --member "serviceAccount:$SA" --role roles/artifactregistry.reader
gcloud pubsub subscriptions add-iam-policy-binding tw-logs-sub --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/pubsub.subscriber
gcloud pubsub topics add-iam-policy-binding tw-logs-dlq --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/pubsub.publisher
gcloud secrets add-iam-policy-binding tw-client-token --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/secretmanager.secretAccessor

# 7. Let the person who launches the job act as the worker account (skip if they are a project Owner).
gcloud iam service-accounts add-iam-policy-binding "$SA" --project "$PROJECT" \
  --member "user:<launcher-email>" --role roles/iam.serviceAccountUser
```

Then turn on request logging for each load balancer backend service you want to send, and create the Log
Router sink:

```bash
# 8. Load balancer request logging. Use --global for a global external Application Load Balancer,
#    --region "$REGION" for a regional one. 1.0 logs every request; lower it to sample.
gcloud compute backend-services update <backend-service> --project "$PROJECT" --global \
  --enable-logging --logging-sample-rate 1.0

# 9. Log Router sink. The filter selects request logs of global and classic external
#    (http_load_balancer), regional external (http_external_regional_lb_rule) and regional internal
#    (internal_http_lb_rule) Application Load Balancers. Keep only the types you use.
gcloud logging sinks create tw-lb-logs \
  "pubsub.googleapis.com/projects/$PROJECT/topics/tw-logs" \
  --project "$PROJECT" \
  --log-filter='resource.type=("http_load_balancer" OR "http_external_regional_lb_rule" OR "internal_http_lb_rule")'

# 10. The sink writes as its own identity; let it publish to the topic.
WRITER=$(gcloud logging sinks describe tw-lb-logs --project "$PROJECT" --format='value(writerIdentity)')
gcloud pubsub topics add-iam-policy-binding tw-logs --project "$PROJECT" \
  --member "$WRITER" --role roles/pubsub.publisher
```

The converter does not depend on the load balancer type: it maps whatever `resource.type` and
`resource.labels` the entry carries (the tests include a global and a regional external sample).

To send only part of the traffic, either lower `--logging-sample-rate` on the backend service, or add
`sample(insertId, 0.1)` to the sink filter (about 10 %). A sink sends only entries written after it is
created; it does not backfill history. If you send load balancer logs to TrueWatch only, you can add an
exclusion for them on the `_Default` sink so they are not also stored in Cloud Logging.

For workers without external IP addresses, enable Private Google Access on their subnetwork and give the
network a Cloud NAT gateway:

```bash
gcloud compute networks subnets update <subnetwork> --project "$PROJECT" --region "$REGION" \
  --enable-private-ip-google-access
```

### Get the template

#### Use the hosted template

TrueWatch publishes built copies of this template that anyone can read. With them you can skip
[Build your own copy](#build-your-own-copy): you do not build an image or keep a repository of your own.

| Version | Template spec | Image (pin by digest) |
|---|---|---|
| 0.1.0 | `gs://truewatch-dataflow-templates/0.1.0/flex/PubSub_to_TrueWatch.json` | `asia-docker.pkg.dev/truewatch-saas-public/dataflow-templates/pubsub-to-truewatch@sha256:9821fb752868a34e3347401ec8965332ad03b56f040a823f1cd1b9699b1b7835` (tag `0.1.0`) |

The spec bucket and the image repository are in Google Cloud's `asia` multi-region. You can run the job in
any region; workers outside Asia pull the image across regions, which makes start-up slower.

You still need, in your own project, everything in
[Set up the Google Cloud resources](#set-up-the-google-cloud-resources) except the Docker repository
(`gcloud artifacts repositories create` in step 2) and its Artifact Registry Reader binding in step 6. The
bucket (`$BUCKET`) is then only for Dataflow staging and temp files.

Run the hosted template:

```bash
HOSTED_SPEC=gs://truewatch-dataflow-templates/0.1.0/flex/PubSub_to_TrueWatch.json
HOSTED_IMAGE=asia-docker.pkg.dev/truewatch-saas-public/dataflow-templates/pubsub-to-truewatch@sha256:9821fb752868a34e3347401ec8965332ad03b56f040a823f1cd1b9699b1b7835

gcloud dataflow flex-template run "pubsub-to-truewatch-$(date +%Y%m%d-%H%M%S)" \
  --project "$PROJECT" --region "$REGION" \
  --template-file-gcs-location "$HOSTED_SPEC" \
  --service-account-email "$SA" \
  --staging-location "gs://$BUCKET/staging" \
  --temp-location "gs://$BUCKET/temp" \
  --enable-streaming-engine \
  --additional-experiments streaming_mode_at_least_once \
  --num-workers 1 --max-workers 1 --worker-machine-type e2-standard-2 \
  --parameters "inputSubscription=projects/$PROJECT/subscriptions/tw-logs-sub,deadLetterTopic=projects/$PROJECT/topics/tw-logs-dlq,site=<site>,tokenSecretId=projects/$PROJECT/secrets/tw-client-token,sdk_container_image=$HOSTED_IMAGE"
```

`sdk_container_image` makes the workers run the template image itself, so they install nothing at start-up;
keep it. One `e2-standard-2` worker is enough to start; raise `--max-workers` to let Dataflow add workers
(see [Scaling and cost](#scaling-and-cost)). The `0.1.0` tag cannot be moved (the repository uses immutable
tags), and the digest above is the image the 0.1.0 spec names. In the console, enter the spec path without the
`gs://` prefix and the image in **SDK Container Image** (see [Console](#console)).

Rights for the hosted template. The worker service account needs no role in TrueWatch's project: the spec
and the image are readable by anyone. In your own project it needs the roles in
[Before you start](#before-you-start) except Artifact Registry Reader, which leaves these six:

| Role | Granted on |
|---|---|
| Dataflow Worker (`roles/dataflow.worker`) | your project |
| Logs Writer (`roles/logging.logWriter`) | your project |
| Storage Object Admin (`roles/storage.objectAdmin`) | the staging and temp bucket |
| Pub/Sub Subscriber (`roles/pubsub.subscriber`) | the input subscription |
| Pub/Sub Publisher (`roles/pubsub.publisher`) | the dead-letter topic |
| Secret Manager Secret Accessor (`roles/secretmanager.secretAccessor`) | the token secret |

A new version gets a new spec path and a new image tag. Changes per version are in
[CHANGELOG.md](CHANGELOG.md).

#### Build your own copy

Uses the variables from [Set up the Google Cloud resources](#set-up-the-google-cloud-resources). Run from the
root of a clone of this repository.

```bash
IMAGE=$REGION-docker.pkg.dev/$PROJECT/$REPO/pubsub-to-truewatch:$VER

# Not --tag: the base images use zstd layers, which the Cloud Build host Docker cannot unpack.
# cloudbuild.yaml builds in a pinned BuildKit container and pushes gzip layers.
gcloud builds submit pubsub_to_truewatch --project "$PROJECT" \
  --config pubsub_to_truewatch/cloudbuild.yaml --substitutions "_IMAGE=$IMAGE"

# Pin the template spec and the workers to the exact image you built.
DIGEST=$(gcloud artifacts docker images describe "$IMAGE" --project "$PROJECT" --format='value(image_summary.digest)')
IMAGE_DIGEST=$REGION-docker.pkg.dev/$PROJECT/$REPO/pubsub-to-truewatch@$DIGEST

gcloud dataflow flex-template build "gs://$BUCKET/$VER/flex/PubSub_to_TrueWatch.json" --project "$PROJECT" \
  --image "$IMAGE_DIGEST" --sdk-language PYTHON --metadata-file pubsub_to_truewatch/metadata.json
```

The template spec is now at `gs://$BUCKET/$VER/flex/PubSub_to_TrueWatch.json`.

Cloud Build pushes the image with its own service account. In the same project, its default permissions
include pushing to Artifact Registry. If the push is refused, grant that account Artifact Registry Writer
(`roles/artifactregistry.writer`) on the repository. On projects that started using Cloud Build recently, the
default build account is the Compute Engine default service account.

### Template parameters

Every parameter is a string in the launch request. "Accepted form" is the pattern the console form checks.
Ranges are checked again when the job starts, and a value outside them stops the launch with an error.

**Required**

| Parameter | Type | Accepted form | Description |
|---|---|---|---|
| `inputSubscription` | Pub/Sub subscription | `^projects/[a-z0-9.:-]+/subscriptions/[A-Za-z][A-Za-z0-9._~%+-]{2,}$` | Pull subscription that receives the sink output, `projects/<project>/subscriptions/<subscription>`. |
| `deadLetterTopic` | Pub/Sub topic | `^projects/[a-z0-9.:-]+/topics/[A-Za-z][A-Za-z0-9._~%+-]{2,}$` | Topic for messages that could not be converted or delivered, `projects/<project>/topics/<topic>`. |
| `tokenSecretId` | string | `^projects/[a-z0-9.:-]+/secrets/[A-Za-z0-9_-]+(/versions/(latest\|[0-9]+))?$` | Secret holding the Client Token, `projects/<project-id>/secrets/<name>[/versions/<version>]`. Without a version, `latest` is read. Use the project ID, not the project number. |
| `site` **or** `url` | string | see below | Exactly one of the two. Both are marked optional in the form, but setting both, or neither, stops the launch. |

**Optional**

| Parameter | Type | Default | Accepted form / range | Description |
|---|---|---|---|---|
| `site` | string | none | `^[a-z]{2,4}[0-9]{1,2}$` | TrueWatch site ID such as `id1`, `ap1`, `us1`. Data goes to `https://<site>-openway.truewatch.com`. |
| `url` | string | none | `^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?(/[A-Za-z0-9._~%/-]*)?$`; the host must be a DNS name; the path must be empty, `/` or `/v1/write/logging` (the form accepts other paths; the launch then stops with an error) | DataWay base URL `https://<host>[:port]`, for a private DataWay or a fallback host. No query string, no credentials. |
| `source` | string | `gcp_lb` | `^[A-Za-z][A-Za-z0-9_]{0,63}$` | TrueWatch log source (line-protocol measurement). |
| `batchSize` | integer | `500` | `^[0-9]{1,5}$`, 1-10000 | Maximum lines per request. |
| `batchMaxBytes` | integer | `1048576` (1 MiB) | `^[0-9]{5,7}$`, 65536-8388608 | Maximum uncompressed bytes per request. |
| `batchMaxDelaySeconds` | number | `2` | `^[0-9]+([.][0-9]+)?$`, greater than 0 and at most 60 | A batch is sent when it is full or after this many seconds. |
| `numShards` | integer | `16` | `^[0-9]{1,4}$`, 1-1024 | Number of keys batches are spread over. This bounds how many requests run in parallel. |
| `maxAttempts` | integer | `5` | `^[0-9]{1,2}$`, 1-20 | Attempts for 408, 429, 5xx and network errors before the lines go to the dead-letter topic. |
| `gzip` | boolean | `true` | `true` or `false` | Compress request bodies. |
| `toHeadless` | boolean | `true` | `true` or `false` | Adds `to_headless=true` to the write URL. Required for a Client Token; leave it on. |
| `expandJsonPayload` | boolean | `true` | `true` or `false` | Also write scalar `jsonPayload` values as fields (see [Record mapping](#record-mapping)). |

There is no plaintext or KMS-encrypted token option: the token is read from Secret Manager only.

### Run the template

The commands use the variables from [Set up the Google Cloud resources](#set-up-the-google-cloud-resources)
and `IMAGE_DIGEST` from [Build your own copy](#build-your-own-copy). The template spec is
`gs://$BUCKET/$VER/flex/PubSub_to_TrueWatch.json`; staging and temp files go to the same bucket.

#### Streaming mode: choose at least once

Dataflow runs streaming jobs in exactly-once or at-least-once mode. Choose **at least once**:

- Delivery to TrueWatch is at least once in either mode (see [Delivery rules](#delivery-rules)), so
  exactly-once mode does not prevent duplicates in TrueWatch. It only adds Dataflow cost and latency.
- The template's `metadata.json` declares at-least-once as the only supported mode and the default
  (`supportsAtLeastOnce: true`, `supportsExactlyOnce: false`, `defaultStreamingMode: AT_LEAST_ONCE`).
- A console launch can still start in **Exactly once** mode (**Job info > Streaming Mode**, see the
  screenshot in [step 16 of the walkthrough](docs/run-from-the-console.md#6-check-that-it-works)). So do not
  rely on the default: set the mode explicitly as shown below, and check **Streaming Mode** in **Job info**
  after launch. If it shows exactly once, the job works; it just costs more.

At-least-once mode needs Streaming Engine, which the commands below turn on.

#### Console

Dataflow > Jobs > **Create job from template** > **Dataflow template: Custom Template**, then enter the template
path without the `gs://` prefix. The form loads the parameters above. Set **Streaming mode** to
**At least once** (see Google's [streaming modes guide](https://cloud.google.com/dataflow/docs/guides/streaming-modes)).
Full walkthrough: [docs/run-from-the-console.md](docs/run-from-the-console.md).

#### gcloud

```bash
gcloud dataflow flex-template run "pubsub-to-truewatch-$(date +%Y%m%d-%H%M%S)" \
  --project "$PROJECT" --region "$REGION" \
  --template-file-gcs-location "gs://$BUCKET/$VER/flex/PubSub_to_TrueWatch.json" \
  --service-account-email "$SA" \
  --staging-location "gs://$BUCKET/staging" \
  --temp-location "gs://$BUCKET/temp" \
  --enable-streaming-engine \
  --additional-experiments streaming_mode_at_least_once \
  --num-workers 1 --max-workers 1 --worker-machine-type e2-standard-2 \
  --parameters "inputSubscription=projects/$PROJECT/subscriptions/tw-logs-sub,deadLetterTopic=projects/$PROJECT/topics/tw-logs-dlq,site=<site>,tokenSecretId=projects/$PROJECT/secrets/tw-client-token,sdk_container_image=$IMAGE_DIGEST"
```

`sdk_container_image` makes the workers run the template image itself, pinned by digest, so they run the image
you built and install nothing at start-up. For workers without public IPs add
`--subnetwork <subnetwork-url> --disable-public-ips`; the subnetwork needs Private Google Access and Cloud NAT
(see [Set up the Google Cloud resources](#set-up-the-google-cloud-resources)).

#### REST

```http
POST https://dataflow.googleapis.com/v1b3/projects/<project-id>/locations/<region>/flexTemplates:launch
```

```json
{
  "launchParameter": {
    "jobName": "pubsub-to-truewatch",
    "containerSpecGcsPath": "gs://<bucket>/0.1.0/flex/PubSub_to_TrueWatch.json",
    "parameters": {
      "inputSubscription": "projects/<project-id>/subscriptions/tw-logs-sub",
      "deadLetterTopic": "projects/<project-id>/topics/tw-logs-dlq",
      "site": "<site>",
      "tokenSecretId": "projects/<project-id>/secrets/tw-client-token"
    },
    "environment": {
      "serviceAccountEmail": "<worker-sa>@<project-id>.iam.gserviceaccount.com",
      "stagingLocation": "gs://<bucket>/staging",
      "tempLocation": "gs://<bucket>/temp",
      "enableStreamingEngine": true,
      "additionalExperiments": ["streaming_mode_at_least_once"],
      "maxWorkers": 3,
      "sdkContainerImage": "<region>-docker.pkg.dev/<project-id>/<repo>/pubsub-to-truewatch@sha256:<digest>"
    }
  }
}
```

Field names are from the Dataflow REST reference for
[`flexTemplates.launch`](https://cloud.google.com/dataflow/docs/reference/rest/v1b3/projects.locations.flexTemplates/launch).

### Check that logs arrive

1. Wait until the job state is **Running** and workers have started (a few minutes).
2. In the job's **Job Metrics > Custom counters**, `converted` and `lines_delivered` rise as entries arrive.
3. In TrueWatch, open **Logs > Explorer**, filter on your `source` (default `gcp_lb`) and widen the time range
   to the last 15 minutes. New data can take a few minutes to become searchable.

A 2xx answer from DataWay means the data was accepted, not that it is stored. Confirm a new setup with the
TrueWatch query in step 3, not only with an empty dead-letter topic.

### Delivery rules

| DataWay answer | What the template does |
|---|---|
| 2xx | Done |
| 408, 429, 5xx, network error | Retry with exponential backoff and jitter (from about 1 s, doubling, capped at 60 s), honouring `Retry-After` up to 60 s, up to `maxAttempts`; then dead letter |
| 413 | Split the batch in half and send each half; a single line that still gets 413 goes to the dead letter |
| 3xx | Dead letter; redirects are not followed, because the token is in the URL |
| other 4xx | Dead letter at once (for example a wrong token) |

Each HTTP request times out after 15 seconds. The job never fails a bundle because of bad data or a bad
answer, since Dataflow would retry that bundle forever; every failure becomes a dead-letter message instead.

Delivery is at least once: a retry after a timeout can store a line twice. Each line carries
`google_insert_id`, which you can use to find duplicates.

### Record mapping

Field names match the
[TrueWatch Google Cloud log forwarder](https://github.com/TrueWatchTech/google-cloud-log-forwarder), so the same
dashboards and pipelines work for both.

| TrueWatch record | From the `LogEntry` |
|---|---|
| source (measurement) | `source` parameter, default `gcp_lb` |
| time | `timestamp`, to the nanosecond |
| tags `project`, `log_name` | `logName` |
| tags `resource_type`, `resource_<label>` | `resource.type`, `resource.labels` (empty values left out) |
| tags `severity`, `google_insert_id` | `severity`, `insertId` |
| field `message` | `jsonPayload` as compact JSON with sorted keys, or `textPayload` |
| field `status` | `severity` mapped to TrueWatch status (`WARNING` -> `warning`, `EMERGENCY` -> `emerg`, `DEFAULT` -> `info`) |
| fields `log_timestamp`, `receive_timestamp` | the original RFC 3339 strings |
| fields `http_*`, `http_latency_ms` | `httpRequest` (sizes and status as integers, cache flags as booleans) |
| fields such as `statusDetails`, `proxyStatus`, `enforcedSecurityPolicy_outcome` | scalar `jsonPayload` values when `expandJsonPayload=true`; nested keys joined with `_`, up to 3 levels and 64 fields. Lists and `@type` stay only in `message`. |

A converted line larger than 512 KiB goes to the dead-letter topic.

### Dead letters and replay

Every dead-letter message has these attributes (the token never appears in them):

| Attribute | Values |
|---|---|
| `truewatch_stage` | `convert` (the entry could not be turned into a line) or `send` (the line could not be delivered) |
| `truewatch_format` | `logentry`: the original Pub/Sub message; `line_protocol`: one converted line |
| `truewatch_error` | the reason, for example `proto_payload_not_supported` or `dataway_status_401` |

To replay, fix the cause and publish the dead-letter messages back to the input topic **with their attributes**.
Line-protocol messages are recognised by `truewatch_format=line_protocol` and sent without converting again.
Pub/Sub keeps unacknowledged messages for 7 days by default, so replay within that time or raise the
subscription's retention.

One way is a temporary job from Google's classic "Pub/Sub to Pub/Sub" template, reading the dead-letter
subscription and writing to the input topic:

```bash
gcloud dataflow jobs run "tw-replay-$(date +%Y%m%d-%H%M%S)" \
  --project "$PROJECT" --region "$REGION" \
  --gcs-location gs://dataflow-templates/latest/Cloud_PubSub_to_Cloud_PubSub \
  --staging-location "gs://$BUCKET/temp" \
  --parameters inputSubscription=projects/$PROJECT/subscriptions/tw-logs-dlq-sub,outputTopic=projects/$PROJECT/topics/tw-logs
```

That template is itself a streaming job: when the dead-letter backlog reaches 0, drain it
(`gcloud dataflow jobs drain <job-id> --region "$REGION"`). It needs a worker account that can read the
dead-letter subscription and publish to the input topic. Google's page for that template does not say whether
message attributes are kept; its source passes whole messages through. Replay a few messages first and check
that the attributes arrived.

### Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| Launch fails with "set exactly one of site or url" | Both or neither set | Set one of them |
| Launch fails with a range message such as "batchSize must be 1..10000" | Value out of range | See the parameter table |
| Job fails at start reading the secret | Wrong secret path, project number used instead of ID, or missing Secret Accessor role | Use `projects/<project-id>/secrets/<name>`; grant the role |
| "a workspace tkn_ token is refused" | The secret holds a workspace token | Store a Client Token instead |
| Job is Running, `lines_delivered` stays 0 | No messages on the subscription: load balancer logging is off on the backend service, the sink filter does not match your load balancer's `resource.type`, the sink writes elsewhere, or the sink cannot publish to the topic | Check that logging is enabled on the backend service; in Logs Explorer, check that entries match the sink filter; check the sink destination, its writer identity's Publisher role and the subscription backlog |
| Dead letters with `truewatch_stage=convert` | The entry is not a usable `LogEntry`; see the reason list below | Narrow the sink filter, or accept the loss for those entries |
| Dead letters with `dataway_status_401` or `dataway_status_403` | Wrong token or site, or a network that blocks the openway host | Check the site and the secret value; if your network filters hosts, set `url` to a host it allows |
| Dead letters ending in `_after_<n>_attempts` | DataWay unreachable or overloaded, or no egress | Check Cloud NAT and firewall rules; replay once fixed |
| Data shows up late | Search delay after ingestion | Wait a few minutes; widen the time range |

`truewatch_error` values at the `convert` stage, from the code:
`message_empty`, `message_not_json`, `logentry_not_object`, `insert_id_missing_or_invalid`,
`log_name_missing_or_invalid`, `proto_payload_not_supported`, `no_json_or_text_payload`, `severity_invalid`,
`resource_malformed`, `resource_labels_malformed`, `http_request_malformed`, `http_request_<key>_not_integer`,
`http_request_<key>_not_boolean`, `http_request_<key>_not_string`, `http_request_latency_not_duration`,
`timestamp_not_rfc3339` / `receive_timestamp_not_rfc3339` and related `_invalid_calendar_value`,
`_invalid_utc_offset`, `_out_of_range`, `payload_non_finite_number`, `field_non_finite_number`,
`line_too_large`, and for replayed lines `line_empty`, `line_contains_newline`, `line_not_utf8`.

At the `send` stage: `dataway_status_<code>` (with `_after_<n>_attempts` for retried codes),
`dataway_redirect_refused_<code>`, `dataway_connection_error_<type>_after_<n>_attempts`.

### Monitoring

| What | Where | Watch for |
|---|---|---|
| Template counters `converted`, `conversion_failed`, `lines_delivered`, `lines_failed`, `requests`, `retries`, `splits_413`, `batches`, `bytes_raw`, `bytes_gzip` | Dataflow job > Job Metrics > Custom counters (namespace `truewatch`) | `lines_failed` or `conversion_failed` rising; `retries` high relative to `requests` |
| Input subscription backlog: `subscription/num_undelivered_messages`, `subscription/oldest_unacked_message_age` | Cloud Monitoring, Pub/Sub subscription | A growing backlog means the job is not keeping up or is stopped |
| Dead-letter subscription backlog (same metrics) | Cloud Monitoring | Any growth means data is waiting for replay |
| Job data freshness and system lag | Dataflow job > Job Metrics | Steady growth |

`bytes_raw / bytes_gzip` gives the compression ratio of the data sent.

### Scaling and cost

Start small and let autoscaling add workers:

- One worker is enough to start with moderate volume; set `--max-workers` as a cost ceiling.
- `numShards` bounds parallel requests across the whole job. Raise it if delivery falls behind while workers
  are not busy and DataWay is not answering 429.
- Larger `batchSize` and `batchMaxBytes` mean fewer requests; `batchMaxDelaySeconds` bounds the added delay.

You pay Google Cloud for the Dataflow workers (vCPU, memory, disk), Streaming Engine, Pub/Sub and Secret Manager
access. Cloud Logging does not charge for routing logs through a sink; storing them in a log bucket is charged.
See the [Dataflow pricing](https://cloud.google.com/dataflow/pricing) and
[Cloud Logging pricing](https://cloud.google.com/stackdriver/pricing) pages. TrueWatch bills the ingested log
data under your TrueWatch plan.

### Update, drain or stop the job

- **Change parameters or the image:** launch again with the same job name and `--update` (gcloud) or
  `"update": true` in `launchParameter` (REST). Dataflow checks that the new graph is compatible
  ([Google's guide](https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline)). If it is not, drain the job and launch a new one: unread messages wait on the subscription.
- **Stop without losing buffered data:** `gcloud dataflow jobs drain <job-id> --region <region>`. Draining stops
  reading new messages and finishes what is in flight; unread messages stay on the subscription for the next job.
- **Stop at once:** `gcloud dataflow jobs cancel <job-id> --region <region>`. Batches still buffered in the job
  may be lost.
- **Rotate the token:** add a new secret version, then restart the job (drain, then launch). The token is read
  when workers start.
- Delete the subscriptions only after the job is drained or cancelled.

### Develop

```bash
python3.12 -m venv .venv
.venv/bin/pip install -r pubsub_to_truewatch/requirements.txt \
  -r pubsub_to_truewatch/requirements-dev.txt -c pubsub_to_truewatch/requirements-lock.txt
cd pubsub_to_truewatch && ../.venv/bin/python -m pytest -q
```

`convert`, `batching`, `sender` and `config` are plain Python and are tested without a runner (converter golden
files in `tests/fixtures/`, a fake DataWay HTTP server for the delivery rules). `tests/test_pipeline.py` checks
the Beam wiring on Beam's local Prism runner with a fake sender.

For a local run against a real workspace, set `TRUEWATCH_CLIENT_TOKEN` instead of `tokenSecretId`; the
environment variable is read only when no secret is given.

## License

Apache License 2.0, see [LICENSE](LICENSE).
