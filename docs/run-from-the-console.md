# Run the Pub/Sub to TrueWatch template from the Google Cloud console

This guide starts the template as a streaming Dataflow job from the **Create job from template** form, confirms
that logs reach TrueWatch, and shows what to check when they do not. Replace the values in angle brackets with
your own. Screenshots have identifying values masked.

The same job can be started with `gcloud` or the REST API; see
[Run the template](../README.md#run-the-template) in the README. Parameter details, delivery rules and the full
list of error reasons are in the README too.

## 1. Before you open the form

Create these first. The README has the commands:
[Set up the Google Cloud resources](../README.md#set-up-the-google-cloud-resources), then
either [Use the hosted template](../README.md#use-the-hosted-template) or
[Build your own copy](../README.md#build-your-own-copy) for the template spec and image. Terms such as Client Token, site and DataWay are explained in
[Terms](../README.md#terms).

| Item | Why | Check it exists |
|---|---|---|
| These APIs enabled: Dataflow, Compute Engine, Pub/Sub, Cloud Logging, Secret Manager (and Cloud Build, Artifact Registry to build the template) | The job fails at launch without them | `gcloud services list --enabled` |
| Request logging turned on for the load balancer's backend services | It is off by default; without it there is nothing to send | `gcloud compute backend-services describe <backend-service> --global` (or `--region <region>`), look at `logConfig` |
| A Log Router sink that writes to a Pub/Sub topic, and a **pull** subscription on that topic | The job reads log entries from the subscription | `gcloud pubsub subscriptions describe <subscription>` |
| A dead-letter topic, with its own pull subscription | Messages that cannot be converted or delivered land here, with the reason in attributes | `gcloud pubsub topics describe <dlq-topic>` |
| A TrueWatch Client Token in Secret Manager | The job reads it when workers start; it is never typed into the form | `gcloud secrets versions list <secret>` |
| The template spec file in Cloud Storage, and the template image's digest | The form loads the template from the file; the workers run the image | `gcloud storage ls gs://<bucket>/0.1.0/flex/` |
| A worker service account with the roles below | The job runs as this account | `gcloud iam service-accounts describe <worker-sa-email>` |
| A bucket for staging and temp files | Dataflow writes its working files there | `gcloud storage ls gs://<bucket>/` |
| Outbound HTTPS from the workers to `<site>-openway.truewatch.com` | Delivery; workers without external IPs need Cloud NAT, and Private Google Access on their subnetwork to reach Pub/Sub, Secret Manager and Artifact Registry | |

Worker service account roles:

| Role | Granted on |
|---|---|
| Dataflow Worker (`roles/dataflow.worker`) | project |
| Logs Writer (`roles/logging.logWriter`) | project |
| Storage Object Admin (`roles/storage.objectAdmin`) | the staging and temp bucket |
| Artifact Registry Reader (`roles/artifactregistry.reader`) | the repository holding the template image |
| Pub/Sub Subscriber (`roles/pubsub.subscriber`) | the input subscription |
| Pub/Sub Publisher (`roles/pubsub.publisher`) | the dead-letter topic |
| Secret Manager Secret Accessor (`roles/secretmanager.secretAccessor`) | the token secret |

You, as the person filling the form, need permission to create Dataflow jobs and Service Account User
(`roles/iam.serviceAccountUser`) on the worker account.

## 2. Open the form and load the template

1. Go to **Dataflow > Jobs** and choose **Create job from template**.

   ![Dataflow Jobs page](images/console/01-jobs-page.jpg)

2. Enter a **Job name**: lowercase letters, digits and hyphens, unique among running jobs. Set **Regional
   endpoint** to the region of your subscription and bucket. In **Dataflow template**, choose
   **Custom Template**.

   ![Custom template selected](images/console/02-custom-template.jpg)

3. Fill **Template path**. The field already shows the `gs://` prefix, so type only
   `<bucket>/0.1.0/flex/PubSub_to_TrueWatch.json`. If you type the full `gs://...` address, the field
   marks it invalid.

   ![Template path with a duplicated prefix is rejected](images/console/03-path-error.jpg)

   When the path is accepted, a green check appears and the form shows the template description and its
   parameters.

   ![Template path accepted](images/console/04-path-accepted.jpg)

## 3. Required parameters

4. Choose the **Input Pub/Sub subscription** and the **Dead-letter Pub/Sub topic** from the lists, or type the
   full resource names. Enter **Secret Manager secret holding the Client Token** as
   `projects/<project-id>/secrets/<secret>` or `projects/<project-id>/secrets/<secret>/versions/<n>`. Use the
   project ID, not the project number. Without a version, the latest version is read.

   ![Required parameters](images/console/05-required-parameters.jpg)

## 4. Optional parameters

5. Expand **Optional Parameters**. Set **exactly one** of **TrueWatch site** (for example `id1`, `ap1`, `us1`) or
   **DataWay URL**. Both are listed as optional, but the job refuses to start with both or neither.

6. Set **TrueWatch log source** to the source name you want in TrueWatch, or leave it empty for `gcp_lb`.

7. Leave the batching fields empty unless you have a reason to change them. Each field shows its default and
   range.

   ![Optional parameters](images/console/06-optional-parameters.jpg)

8. Each field is checked when you leave it. A value that does not match the accepted form, such as `2.` for
   **Maximum buffering time in seconds**, is marked red with the expected pattern, and the job cannot be
   launched until you fix or clear it.

   ![A malformed value is refused](images/console/07-invalid-value.jpg)

   Ranges (for example `numShards` 1-1024) are checked when the job starts. A value outside its range lets the
   form submit but stops the job at launch with a message naming the parameter.

## 5. Worker and job settings

9. Set **Staging Location** and **Temp Location** to two folders in your bucket, for example
   `gs://<bucket>/staging` and `gs://<bucket>/temp`. Set **Max workers** as a cost ceiling; one starting worker
   is enough for moderate volume.

10. Pick the worker account in **Service account email**.

    ![Service account](images/console/08-service-account.jpg)

11. To choose the machine type, clear **Use default machine type** and pick one (for example `n2-standard-2`).
    If the workers have no external IP addresses, set **Subnetwork**, type `true` in **Use Private Ips** (it is
    a text box), and make sure the subnetwork has Private Google Access and Cloud NAT.

12. In **Additional User Labels**, enter comma-separated `key=value` pairs, for example `team=observability`.
    JSON such as `{"team":"observability"}` is rejected. Set **Enable Streaming Engine** to `true`.

    ![Temp location, labels and Streaming Engine](images/console/09-temp-labels-streaming-engine.jpg)

13. Set **Streaming mode** to **At least once** (see Google's
    [streaming modes guide](https://cloud.google.com/dataflow/docs/guides/streaming-modes)). The template
    delivers at least once in any case, and exactly-once mode adds cost without changing that. Set it
    explicitly even though the template declares at-least-once as its default, and check the result in
    step 16. See [Streaming mode](../README.md#streaming-mode-choose-at-least-once) in the README.

14. Enter the template image in **SDK Container Image**, pinned by digest:
    `<region>-docker.pkg.dev/<project-id>/<repo>/pubsub-to-truewatch@sha256:<digest>` for your own copy, or
    the hosted image from [Use the hosted template](../README.md#use-the-hosted-template). Pinning keeps the
    workers on the image you tested. The README shows
    [how to find the digest](../README.md#build-your-own-copy) of your own copy.

    ![SDK container image](images/console/10-sdk-container-image.jpg)

15. Choose **Run job**. The job page opens with the status `Queued`; your labels appear under **Job info**.

    ![Job queued](images/console/11-job-queued.jpg)

## 6. Check that it works

16. After a few minutes the status changes to `Running`, workers start, and the graph shows Read, Convert and the
    delivery steps. Elements per second stay at 0 until messages arrive. In **Job info**, check that
    **Streaming Engine** is `Enabled` and that **Streaming Mode** is `At least once`. If it shows `Exactly once`, as
    in the screenshot, the job works; it just costs more.

    ![Job running](images/console/12-job-running.jpg)

17. Wait for real log entries, or make a request to the load balancer. In **Job Metrics > Custom counters**,
    `converted` and `lines_delivered` should rise. `lines_delivered` counts lines TrueWatch accepted.

18. In TrueWatch, open **Logs > Explorer**, set the time range to the last 15 minutes and filter on your log
    source. New data can take a few minutes to become searchable.

    ![Delivered logs in the TrueWatch Explorer](images/console/13-truewatch-explorer.jpg)

19. Pull a few dead letters, if any:

    ```bash
    gcloud pubsub subscriptions pull <dlq-subscription> --limit=5 --format=json
    ```

    Read the attributes `truewatch_stage` (`convert` or `send`) and `truewatch_error`. This command does not
    acknowledge the messages unless you add `--auto-ack`, so they stay available for replay.

## 7. Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| Template path shows a red icon | Path typed with `gs://`, or the file does not exist | Type `<bucket>/<path>/<file>.json` without the prefix; run `gcloud storage ls` on it |
| A field is red and **Run job** does nothing | The value does not match the pattern shown under the field | Fix or clear the field |
| Additional User Labels rejected | JSON or spaces | Use `key=value,key=value` |
| Job fails at launch naming `site`/`url` | Both or neither set | Set exactly one |
| Job fails at launch with a range message | A number outside its range | See the parameter table in the README |
| Job fails at start with a permission error | The worker account lacks a role, or you cannot act as it | Check the role table in section 1 |
| Job fails reading the secret | Wrong path, project number instead of ID, or no Secret Accessor role | Use `projects/<project-id>/secrets/<name>`; grant the role |
| Job is `Running` but `lines_delivered` stays 0 | Load balancer logging is off, the sink filter does not match your load balancer type, or the sink writes elsewhere | Check logging on the backend service and the sink filter and destination; look at the subscription backlog |
| Dead letters with `truewatch_stage=convert` | The entry is not a supported `LogEntry` (for example `proto_payload_not_supported` for audit logs) | Narrow the sink filter |
| Dead letters with `truewatch_stage=send`, `dataway_status_401` or `_403` | Wrong site or token, or the network blocks the host | Check the site and the secret value; if your network filters hosts, set **DataWay URL** to one it allows |
| Dead letters ending in `_after_<n>_attempts` | DataWay unreachable, or no outbound access | Check Cloud NAT and firewall rules, then replay |
| Logs appear in TrueWatch late | Search delay after ingestion | Wait a few minutes and widen the time range |

Dead letters can be replayed into the input topic once the cause is fixed; see
[Dead letters and replay](../README.md#dead-letters-and-replay).

## 8. Change, stop and clean up

To change parameters or the image, launch a replacement job as described in
[Update, drain or stop the job](../README.md#update-drain-or-stop-the-job) in the README. If Dataflow finds the
new job incompatible, drain the job (below) and launch a new one; unread messages wait on the subscription.

20. To stop the job without losing buffered data, open it and choose **Stop > Drain**. Choose **Cancel** only if
    you accept losing what is buffered. Wait for the state `Drained` or `Cancelled`.

21. Delete the subscriptions only after that, because a running job still reads them. For a test setup, also
    delete the log sink, revoke the Client Token in TrueWatch, and delete the secret.
