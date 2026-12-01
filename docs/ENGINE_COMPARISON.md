# Beam vs Spark vs SQL (DuckDB): one job, three engines

The same job (clean 5,089 lines of messy review events: validate, dead-letter, normalize schema
drift, scrub PII, dedupe) implemented in Apache Beam, Apache Spark, and SQL inside DuckDB, plus a
plain-Python reference. Every engine is checked against the same ground truth.

Each statement below is tagged **Measured** (a number I recorded), **Observed** (something I saw
happen), or **Reasoning** (my interpretation, not tested here).

## Setup of the runs

**Observed.** First real runs were in a GitHub Codespace (2 cores): Python 3.14, Java 25,
Apache Beam 2.78.0, PySpark 4.3.0, DuckDB 2.0.1. CI (Python 3.11, Java 17) also passed all four
jobs, and so did the scheduled workflow on a GitHub-hosted runner (same engines, same counts). Input: 5,089 lines, with 289 expected dead-letter rows, 89 duplicates, 144 PII rows, 149
schema-v2 rows.

## Result

**Observed.** All three engines passed the ledger check on their first real execution, with no
code changes after writing them. Beam and Spark output is byte-for-byte identical to the
reference. DuckDB output matches field by field (SQL cannot reproduce Python's exact JSON
formatting, such as `4` vs `4.0`, so byte equality would test the wrong thing).

| | Reference | Beam | Spark | DuckDB (ELT) |
|---|---|---|---|---|
| Style | one Python function per line | ETL: clean, then load | ETL: clean, then load | **ELT**: load raw, transform in SQL |
| Code lines (excluding blanks, comments, docstrings) | 36 | 54 | 72 | 152 |
| Wall time, first Codespace run, including startup | 0.3s | 5.4s | 16.7s | 12.0s (also 12.3s, 11.6s) |
| Wall time, later Codespace run (after the DuckDB load change) | 0.3s | 5.6s | 20.1s | 3.8s |
| Wall time, scheduled workflow on a GitHub-hosted runner | 0.2s | 4.4s | 13.7s | 2.8s |
| Shares the Python rules in `contracts/` | yes | yes | yes | no, rules rewritten in SQL |

**Measured** (code lines): `contracts/` adds another 82 code lines that the reference, Beam and
Spark share. DuckDB's 152 lines include its SQL.

**Not a benchmark.** The times are single runs on small shared machines with 5,000 rows, and
the same engine varies between runs (Spark took 13.7s to 20.1s). They show startup and
overhead cost, not speed at scale. The plain-Python version wins here simply because there is
nothing to start up. This project makes no claim about which engine is faster on large data.

## What differed in practice

**Observed.**

- **Dead-letter handling.** Beam routes bad rows with a tagged output from one `ParDo`; Spark
  filters one cached RDD twice; DuckDB builds a `dead_letter` table with a `UNION ALL`. In all
  three, every input line lands in exactly one place, and the identity
  `input = clean + dead-letter + duplicates` held.
- **Output shape.** Spark writes a directory of part files per output, where the others write
  one file. The report reader had to learn both layouts.
- **Visibility.** The DuckDB version leaves every layer queryable (`raw_reviews`,
  `stg_scored`, `clean_reviews`, `dead_letter`, `mart_city_ratings`), so "why was this row
  rejected?" is a SQL query. Beam and Spark leave only their final outputs.
- **Log noise.** Spark printed hostname and native-library warnings; Beam warned about a missing
  optional library. Both were harmless.
- **Beam's local runner.** Beam 2.78 ran the pipeline on PrismRunner, not the DirectRunner I had
  written in my docs. I corrected the docs after seeing the log.

**DuckDB timing, mostly explained.** Measured on the same data:

- The five SQL transform steps together took about 0.15s once the raw lines were loaded.
- Loading 5,089 rows one by one took 2.9s in memory and 5.2s file-backed; a single transaction
  took 2.5s file-backed in an isolated test.
- The first full pipeline runs took about 12s wall time but only about 4.7s of CPU time, so
  roughly 7s was spent waiting.
- After changing the load to a single transaction, the full pipeline took 3.8s in a Codespace and
  2.8s on a GitHub-hosted runner. So per-row commits to the database file were the main cost, which is
  consistent with the waiting seen earlier.

One loose end: my isolated test predicted a saving of about 2.7s, but the real pipeline saved
about 8s. I do not know why the isolated test understated it, so I only claim the measured result.

## Reasoning (not tested here)

- Beam's main strength is one programming model for both batch and streaming. This project only
  uses batch, so it does not demonstrate that, and says nothing about windowing or late data.
- Spark pays off when data is large enough to need a cluster. Here it runs in local mode, so the
  comparison shows API and structure, not scale.
- The ELT version puts the business rules in SQL that analysts can read, review and rerun, and
  keeps raw data so a rule change can be replayed without re-ingesting. The cost is that the
  rules now exist twice (Python contract and SQL), and drift between them is only caught by the
  parity test. Three known differences are listed in `pipelines/duckdb_elt.py`.
- The Spark job runs the shared Python rules as plain Python inside Spark. At scale a native
  rewrite using Spark column expressions would likely be faster, but I have not built or measured it.

## What this comparison does not show

Scale or performance, streaming and windowing, cost, native Spark expressions, or behavior on
Dataflow, Dataproc or BigQuery. It also uses synthetic data whose defects I chose, so real data
will have surprises the ground truth cannot predict.

## What I got wrong along the way

- I expected the DuckDB SQL to be the riskiest code, written without being able to run it. It
  passed first time. Beam and Spark also passed first time, which I did not expect.
- I guessed the cause of the slow DuckDB run twice. The first guess (the row-by-row load) was only
  part of it; the second (waiting on disk writes) fit the evidence, but only the measured
  before/after of the transaction change settled it, and even that saved more than my test predicted.
- I documented Beam's runner as the DirectRunner, which was out of date for Beam 2.78.
