# Postmortems from my first GCP version

Before this repo, I built an event-driven version on Google Cloud (January 2026):

```
Cloud Storage (landing) ─► Dataflow (Beam batch) ─► Cloud Storage (clean)
        ─► Eventarc ─► Cloud Functions gen2 ─► Gemini on Vertex AI ─► BigQuery
```

It worked end to end after the fixes below. I kept a troubleshooting log while building it. This
page turns that log into postmortems: symptom, root cause, fix, and what I would do to catch it
sooner. The last column says where this repo applies the lesson.

These come from my own runs and notes, so each is **my v1 runs**, not something I read.

## Incidents

### Dataflow (Beam)

| Symptom | Root cause | Fix | Catch it sooner | In this repo |
|---|---|---|---|---|
| `ModuleNotFoundError: No module named 'apache_beam'` | Beam not installed in the Cloud Shell environment | Installed `apache-beam[gcp]` | Pin dependencies in a requirements file and install from it | One requirements file per engine, and CI installs each fresh. These set minimum versions only, not exact pins |
| `ValueError: Pipeline has validation errors: Missing GCS path` | Command-line flags never reached Beam's options | Passed `sys.argv` into `PipelineOptions` | Test the argument path, not only the transform logic | `beam_reviews.py` parses its own flags, then hands the rest to Beam explicitly |
| `ValueError: GCS path must be in the form gs://...` | A `[YOUR_PROJECT]` placeholder was still in the script | Replaced it with the real project ID | Take paths from arguments, never hard-code them | Paths and `as_of` are arguments everywhere |
| Warning: `Unparseable argument: pipeline-20260106.py` | The full `sys.argv`, including the script name, went to `PipelineOptions` | Harmless warning | Pass only the arguments meant for Beam | Same explicit hand-off as above |
| Warning: temp bucket has a soft-delete policy | Soft delete keeps deleted temp and staging files, which the warning says can add storage cost | Noted; the fix is to turn soft delete off on buckets that hold temporary data | Create temp and staging buckets with soft delete off from the start | Not applicable locally; listed in `GCP_MAPPING.md` cost notes |

### Cloud Functions gen2 and Eventarc

| Symptom | Root cause | Fix | Catch it sooner | In this repo |
|---|---|---|---|---|
| Deployment validation: bucket is in location `us`, trigger is `us-central1` | A multi-region bucket and a regional trigger do not match | Added `--trigger-location=us` | Choose one location on purpose, and write it down before creating anything | `GCP_MAPPING.md` data-residency note |
| Container healthcheck failed (startup crash) | Heavy Vertex AI initialization ran at import time, so the container did not start in time | "Lazy loading": moved initialization inside the handler | Keep module import light; do slow setup on first use | There is no heavy initialization here. The one bit of per-worker setup (parsing the `as_of` time) runs in Beam's `setup()` and Spark's per-partition function, not at import |
| Permission denied: unable to publish to Pub/Sub | A gen2 trigger works through Eventarc and Pub/Sub, and Google's Storage service agent lacked the Pub/Sub Publisher role | Granted `roles/pubsub.publisher` to the Storage service agent | Read the trigger's prerequisites before deploying | Not applicable locally |
| Function ran as the default compute service account | Default identity is convenient but broad | Not fixed in v1 | Give each workload a dedicated service account with only the roles it needs | Open item for any GCP deployment |

### Runtime and the AI model

| Symptom | Root cause | Fix | Catch it sooner | In this repo |
|---|---|---|---|---|
| `ImportError: cannot import name 'GenerativeModel'` | The `google-cloud-aiplatform` version in `requirements.txt` was too old | Upgraded to 1.38 or newer | Pin and test the exact SDK version used | Requirement files set minimum versions only, so a new release could still break a build; the fresh install in CI is what would show it |
| `Memory limit of 244 MiB exceeded` | 256 MB default was too small for the Vertex AI client | Raised memory to 1 GiB | Size from a measurement, not a default | Not applicable locally |
| `404 Publisher Model ... gemini-1.5-flash was not found` | The model version had been retired | Switched to `gemini-2.5-flash` | Keep model IDs in configuration and watch the provider's model lifecycle notices | The AI step is not in this repo. The nearest equivalent is Dependabot, which tracks GitHub Action versions (not models or SDKs) |

### BigQuery

| Symptom | Root cause | Fix | Catch it sooner | In this repo |
|---|---|---|---|---|
| `Syntax error: Unexpected integer literal "20260106"` | My dataset name started with a digit, so it needed backticks in SQL | Quoted the table name with backticks | Start identifiers with a letter | Table names in `duckdb_elt.py` are plain identifiers |
| `Not found: Dataset ... was not found in location us-central1` | The dataset was in the `US` multi-region, but I told the query to use `us-central1` | Removed the location flag so it defaulted to `US` | Record each resource's location when creating it | Same lesson as the trigger-location mismatch above |
| Duplicate rows after triggering the function twice | Inserts just appended, and event delivery can repeat | Noted; production needs a dedupe on the ID | Make writes idempotent from the start | `CombinePerKey(min)`, `groupBy`, and `QUALIFY row_number()` dedupe by `review_id` in the three engines |

## Patterns across the incidents

1. **Location and identity mismatches caused four of the incidents** (bucket vs trigger, dataset vs
   query, Storage agent vs Pub/Sub, default service account). On GCP, "where" and "who" are
   properties of every resource, and they are cheap to decide up front and expensive to debug.
2. **Defaults bit me twice** (256 MB memory, the default compute identity). Defaults are sized for
   demos.
3. **Things that change over time broke the build** (a retired model, an SDK version). This repo
   only partly guards against that: requirement files set minimum versions, CI installs fresh on
   every push, and Dependabot proposes Action updates. Exact version pins would be stricter.
4. **The v1 code hid data loss.** The final function printed a message and skipped any bad line, so
   a malformed row would vanish with no record. This repo replaced that with a dead-letter output
   and the invariant `input = clean + dead-letter + duplicates removed`.

## Honest limits of this page

It is reconstructed from my own troubleshooting notes and screenshots. I did not keep timestamps
for every error, and I did not run the v1 pipeline at scale.
