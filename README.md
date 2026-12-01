# FoodTrail Platform

One data-cleaning job, implemented three ways (Apache Beam, Apache Spark, and SQL in DuckDB),
run on messy synthetic travel-food reviews, with every engine checked against the same
ground truth. The goal is to show how ETL and ELT differ in practice and how the engines compare,
inside a small enterprise-style workflow (tests, quality gate, CI), at zero cost.

The cleaned output is the kind of data an AI system is trained or grounded on, which is why
the project focuses on the infrastructure underneath (validation, dead-lettering, deduplication,
PII scrubbing) and not on a model on top.

> **Status: working demo, small scale.** All three engines ran in a GitHub Codespace (Python 3.14,
> Java 25) with the full test suite passing and nothing skipped, and in CI (Python 3.11, Java 17).
> The scheduled workflow (`pipeline.yml`) was also run on demand from the Actions tab and passed
> for all four engines, with the summary table on the run page. Everything below says what exists
> and marks what does not. Results and observations: `docs/ENGINE_COMPARISON.md`.

All data is **synthetic**. Nothing here comes from real people, businesses, or personal notes.

## The job

Input: `reviews_stream.jsonl`, 5,089 lines by default, with deliberately injected problems:
malformed JSON, missing fields, out-of-range or non-numeric ratings, empty text, future
timestamps, exact duplicates, schema drift (v1 vs v2 field names and epoch timestamps), fake
emails and phone numbers, and late arrivals.

Output, from every engine:

- `reviews_clean`: validated, schema-normalized, PII-scrubbed, deduplicated rows
- `reviews_dead_letter`: every rejected line with its raw text and error code
- Invariant: `input lines = clean + dead-letter + duplicates removed`. Nothing is dropped silently.

## The engines

| Engine | File | Style | Notes |
|---|---|---|---|
| Reference (plain Python) | `pipelines/reference_runner.py` | Oracle | Verified. Not meant to scale |
| Apache Beam | `pipelines/beam_reviews.py` | ETL: clean, then load | ParDo with tagged dead-letter output, `CombinePerKey` dedupe |
| Apache Spark | `pipelines/spark_reviews.py` | ETL: clean, then load | Local mode; per-line rules run as Python inside Spark, dedupe in the DataFrame API |
| DuckDB | `pipelines/duckdb_elt.py` | **ELT**: load raw, transform in SQL | Layers `raw → stg → clean / dead_letter → mart`; DuckDB stands in for a warehouse like BigQuery |

All business rules live in `contracts/` as plain Python. Beam, Spark and the reference runner call
the same functions. DuckDB re-expresses them in SQL, and a parity test holds it to the same results.

## Ground truth

The generator writes `data/ground_truth/defect_ledger.json`: exactly what it broke and what a
correct pipeline must output (for example, 289 dead-letter rows with the default seed and sizes).
`pipelines/report.py` computes a run report from any engine's output files and fails if any count
disagrees with the ledger. A test proves the check fails when a row is lost.

## How to read the test results

`python3 -m unittest -v` runs 37 tests. The 31 dependency-free ones cover the generator,
contracts, reference runner, ledger gate, and the run/summary tooling. The other 6 are engine
parity tests that skip themselves when an engine isn't installed:

| Test | Requires | What it proves |
|---|---|---|
| `TestBeamParity` | `apache-beam` | Beam output identical to the reference, row for row |
| `TestSparkParity` | `pyspark` + Java 17+ | Spark output identical to the reference, row for row |
| `TestDuckDBParity` | `duckdb` | SQL output matches the reference field by field and reason by reason |

CI runs each engine in its own job, so one failure does not hide the others. A skipped test looks
green, so CI sets `REQUIRE_ENGINES=<engine>`: if that engine is missing, the job fails instead of
skipping.

## The workflow

`.github/workflows/pipeline.yml` is a small enterprise-style pipeline, scheduled weekly and runnable
on demand (Actions tab, **Run workflow**, size `small` or `medium`):

```
generate data ──► process (reference · duckdb · beam · spark, in parallel) ──► summary table
                     └─ each: run engine, time it, check against the ledger (the quality gate)
```

Each engine's `run_report.json` and rejected rows are kept as artifacts, and the summary job
combines the reports into one table on the run page. `pipelines/run.py` is the single entry point
(exit 0 pass, 1 gate failed, 2 engine failed). `docs/RUNBOOK.md` says what to do when it fails.

## Quickstart

Easiest: a GitHub Codespace (free quota, no install). Locally on Windows, use WSL2.

```bash
python3 -m unittest -v                 # dependency-free tests, about a second
make data && make ref-run              # reference pipeline; ends with PASS

pip install -r requirements-beam.txt   # then: make beam-run
pip install -r requirements-spark.txt  # needs Java 17+; then: make spark-run
pip install -r requirements-duckdb.txt # then: make duckdb-run
make all-engines                       # every engine: run, time, check ledger, one summary table
```

If engines conflict in one environment, use a separate virtualenv per engine.

## Roadmap

- [x] Synthetic generator with defect ledger
- [x] Shared contracts and PII scrubbing
- [x] Reference pipeline, ledger gate, tests, CI
- [x] Beam, Spark and DuckDB implementations, verified in a Codespace and in CI
- [x] Comparison written from real observations (`docs/ENGINE_COMPARISON.md`)
- [x] Scheduled workflow, quality gate, run summary, and runbook, verified by a real run
- [x] DuckDB load fixed (single transaction); timing re-measured
- [ ] Update pinned GitHub Actions versions (Dependabot is configured to open the pull requests)
- [ ] Mapping to GCP: how each piece would run on Dataflow, Dataproc and BigQuery
- [ ] Postmortems from my earlier GCP version (the troubleshooting log from that project)
- [ ] Optional: Beam windowing and late-data demo; a native Spark version; spreadsheet and recipe
      sources (the generator already produces them)

## Known limits

- Generated text is repetitive, so any AI-quality metric computed on it is weak evidence about
  real-world performance.
- The ledger only covers defects I thought to inject. Real data has surprises it cannot predict.
- PII scrubbing is a regex heuristic: it misses names and addresses and can over-match long digit
  runs. A real deployment would use a dedicated service such as Cloud DLP.
- Beam's default local runner (PrismRunner in Beam 2.78) and Spark's local mode show correctness and design, not scale. This
  project makes no performance claims.
- Spark runs the per-line rules as Python (the UDF pattern). That keeps engines on identical rules
  but is slower than native Spark column expressions.
- The DuckDB version accepts one timestamp format and strips only spaces in its blank-text check;
  both differences are documented in the file and exercised by the parity test.
- Moving Beam or Spark to a cluster needs the `contracts/` package shipped to workers
  (Beam: `--setup_file`), or workers fail with `ModuleNotFoundError`.

## Layout

```
generator/   synthetic data generator (stdlib only); also emits spreadsheet and recipe sources
contracts/   engine-agnostic validation, cleaning, and PII rules
pipelines/   reference runner, Beam, Spark, DuckDB ELT, run.py (runner + gate), report, summarize
tests/       unittest suite (pytest also works)
docs/        ENGINE_COMPARISON.md, RUNBOOK.md, DATA_CONTRACT.md, DECISIONS.md
.github/     ci.yml (tests on every push), pipeline.yml (scheduled pipeline), dependabot.yml
```
