# Mapping this project to Google Cloud

Everything in this repo runs locally at no cost. This page explains how each piece would run on
Google Cloud, what would have to change, and what I have and have not actually done there.

Each claim is tagged:

- **My v1 runs**: I did this on GCP in my earlier version of the project (see `POSTMORTEMS_V1.md`).
- **Docs, Nov 2026**: I read it in Google's documentation while writing this page. Links at the bottom.
- **Reasoning**: my own inference. Not run, not verified. Check before relying on it.

## What I have and haven't done on GCP

**My v1 runs.** My earlier version ran a Beam batch job on Dataflow (GCS to GCS, `us-central1`),
a Cloud Functions gen2 function triggered by a Cloud Storage event through Eventarc, Gemini on
Vertex AI, and BigQuery (US multi-region). It worked end to end after fixing the incidents in the
postmortems.

**Not done.** I have not run *this* repo's pipelines on GCP: not the Beam job on Dataflow, not the
Spark job on Google's managed Spark, and not the SQL on BigQuery. Everything below that is about
running them there is documentation-based or reasoning.

## Component mapping

| This repo (local) | On Google Cloud | What changes |
|---|---|---|
| Input file `reviews_stream.jsonl` | Cloud Storage bucket for the batch file; Pub/Sub if it were a live stream | Paths become `gs://...`. This repo only demonstrates batch |
| Beam pipeline (`beam_reviews.py`) | Dataflow (the Beam runner on GCP) | Runner flags and packaging, see below |
| Spark job (`spark_reviews.py`) | Google Cloud Serverless for Apache Spark (formerly Dataproc Serverless), or Dataproc on Compute Engine | Remove local-mode settings; ship `contracts/`; check the Spark version |
| DuckDB ELT (`duckdb_elt.py`) | BigQuery | Dialect translation, see below |
| Output files / `warehouse.duckdb` | Cloud Storage for files; BigQuery tables for the warehouse layers | `WriteToText` becomes a BigQuery sink for clean and dead-letter tables (*Reasoning*) |
| `pipelines/run.py` + ledger gate | Same code, run as a step in Cloud Composer, Cloud Workflows, or the CI system | The gate itself needs no change; it reads output files (*Reasoning*) |
| GitHub Actions workflow | Stays on GitHub, or Cloud Build / Cloud Scheduler for a GCP-native version | Authentication to GCP (a service account) is the new part |
| Local temp files | `--temp_location` and `--staging_location` buckets for Dataflow | See the soft-delete incident in the postmortems |

## Beam on Dataflow

**My v1 runs.** The flags that got a Dataflow job running were `--runner DataflowRunner`,
`--project`, `--region`, `--temp_location gs://.../temp` and `--staging_location gs://.../staging`.

**Docs, Nov 2026.** When pipeline code spans multiple files, Google recommends structuring it as a
Python package with a `setup.py` and launching with `--setup_file ./setup.py`, which stages the
package to the workers. Google also describes custom container images with the dependencies
pre-installed, which avoids installing dependencies on workers at startup, and Flex Templates for
a reproducible launch environment.

**What that means here.** This repo has no `setup.py` yet, and the Beam job imports from
`contracts/`. Without packaging, Dataflow workers would not find those modules and would fail with
`ModuleNotFoundError` (*Reasoning*, consistent with the docs above). Adding a minimal `setup.py` is
the first step; a custom container is the production answer.

**Reasoning.** The pipeline code itself should need no logic change, because the rules are in
`contracts/` and the runner is chosen by flags. Output would change: dead-letter rows and clean
rows would go to BigQuery tables through Beam's BigQuery sink instead of text files.

## Spark on Google's managed Spark

**Docs, Nov 2026.** Dataproc Serverless is now named Google Cloud Serverless for Apache Spark. You
submit batch workloads (PySpark is supported), it autoscales, and charges apply only while the
workload is running. Batch workloads are submitted with `gcloud dataproc batches` commands.

**Version caution.** The overview page I read lists the batch workload Spark versions as 3.5 and
earlier. My local runs used PySpark 4.3. The job only uses basic APIs (`textFile`,
`mapPartitions`, DataFrame `groupBy`/`min`/`write.text`), which exist in Spark 3.5
(*Reasoning*), but I have not run it on that version. Check the current runtime versions first.

**What to change.** Remove the `local[2]` master and the driver host/bind settings, and stop
overriding `PYSPARK_PYTHON` and `PYTHONPATH`; the managed service controls those. Ship `contracts/`
with the job (for example as a zip of Python files) so workers can import it (*Reasoning*).

## DuckDB SQL on BigQuery

BigQuery is the closest match for the ELT version: raw data loaded as-is, transforms as SQL. The
layered structure (`raw_reviews`, `stg_*`, `clean_reviews`, `dead_letter`, mart) carries over
unchanged. The SQL does not copy-paste, because the dialects differ.

**Reasoning** (from my knowledge of BigQuery's SQL; not run here, so verify each):

| DuckDB (this repo) | BigQuery equivalent |
|---|---|
| `json_valid(line)` | no direct twin; `SAFE.PARSE_JSON(line)` returns NULL on invalid JSON |
| `json_extract_string(line, '$.x')` | `JSON_VALUE(json, '$.x')` |
| `json_type(...)` | `JSON_TYPE(...)`, but the type names differ, so the "rating is a number" check needs rewriting |
| `TRY_CAST(x AS DOUBLE)` | `SAFE_CAST(x AS FLOAT64)` |
| `try_strptime(...)`, `make_timestamp(...)` | `SAFE.PARSE_TIMESTAMP(...)`, `TIMESTAMP_MICROS(...)` |
| `SELECT * EXCLUDE (col)` | `SELECT * EXCEPT (col)` |
| `COPY ... TO file` | `EXPORT DATA` |
| `regexp_replace(..., 'g')` | `REGEXP_REPLACE(...)` |

The PII patterns should carry over unchanged. I kept them free of lookahead and lookbehind
(decision 012) because DuckDB's regex engine does not support them; BigQuery's regex functions use
the same RE2 syntax as far as I know (*Reasoning*; verify).

**Loading the raw lines untouched.** A normal JSON load would reject the malformed lines, which are
exactly the ones I want to keep and dead-letter. One approach is to load each line into a single
STRING column (for example as CSV with a delimiter that never occurs in the data) and parse in SQL
afterwards (*Reasoning*).

## Which engine would I recommend on GCP?

**Reasoning, not measured.** This is a framework for a conversation with a customer, not a verdict.

| Situation | Likely fit | Why |
|---|---|---|
| Live events, or one codebase for batch and streaming | Beam on Dataflow | Beam's model covers both; managed autoscaling |
| Large batch transforms, or existing Spark code | Managed Spark | Reuse Spark skills and code; pay only while the job runs (docs) |
| Rules expressible in SQL, analysts own the logic, data lands in the warehouse anyway | BigQuery SQL (ELT) | Raw data is kept, rules are reviewable SQL, a rule change can be replayed |
| Mixed | Dataflow for ingest and validation, BigQuery for transforms | Each does what it is good at |

My local timings do not support choosing between these on speed. At 5,000 rows, startup dominates
(`ENGINE_COMPARISON.md`).

## Cost and free options

Nothing in this repo needs GCP, so nothing here can generate a GCP bill.

**Docs, Nov 2026.** If you want to try the BigQuery part for free: the BigQuery sandbox needs no
credit card or billing account, and gives the free-tier limits of 10 GB of active storage and 1 TB
of processed query data per month. An older Google announcement says sandbox tables and partitions
expire after 60 days and that some features (such as streaming) are not included, so check the
current limits. A 2017 announcement says batch loads are a free way to ingest data while streaming
inserts are not; that source is old, so verify it against current pricing.

I did not verify any free tier for Dataflow, so assume it bills for the workers it runs. Serverless
Spark charges only while a workload runs (docs). For any real trial: set a budget alert first,
delete the project afterwards, and turn off soft delete on temp and staging buckets (v1 incident).

## Data residency

**Reasoning.** If the customer is Canadian, the region choice matters. Montréal is
`northamerica-northeast1`, but I have not checked which of these services are available there.
v1's location mismatches (see postmortems) are the cautionary tale: pick one region on purpose and
make every resource match it.

## Sources checked, November 2026

- Serverless for Apache Spark overview: https://cloud.google.com/dataproc-serverless/docs/overview
- Dataflow dependency management: https://docs.cloud.google.com/dataflow/docs/guides/manage-dependencies
- BigQuery sandbox: https://cloud.google.com/bigquery/docs/sandbox
- Older BigQuery sandbox announcement (60-day expiry): https://cloud.google.com/blog/products/data-analytics/query-without-a-credit-card-introducing-bigquery-sandbox
- 2017 BigQuery free-storage announcement (batch loads vs streaming): https://cloud.google.com/blog/products/bigquery/try-google-bigquery-today-now-with-10gb-of-free-storage
