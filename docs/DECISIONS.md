# Decisions

Short records of what I chose and why. New entries go at the bottom.

## 001: Synthetic data only

**Decision:** Every record in this repo is generated. No real reviews, recipes, or notes.
**Why:** The project is public and meant to be shared with recruiters. Real travel notes carry places, dates, and habits. Synthetic data also lets me inject known defects and know the right answer.
**Cost:** Generated text is repetitive, so any AI-quality numbers (sentiment accuracy, retrieval) are weaker evidence than real data would give. The README says so.

## 002: A ledger of injected defects

**Decision:** The generator writes `ground_truth/defect_ledger.json` listing exactly what it broke and what a correct pipeline must output (for example, 289 rows to dead-letter with the default settings).
**Why:** Pipeline tests can then assert exact numbers instead of "it ran without errors". It also makes the Beam and Spark implementations comparable: both must reproduce the same counts.
**Cost:** The generator is more complex, and the ledger only covers defects I thought of. Real data will have surprises the ledger cannot predict.

## 003: Shared contract code, no engine imports

**Decision:** Validation and cleaning rules live in `contracts/` as plain Python.
**Why:** The "same job in Beam and in Spark" comparison is only fair if both apply identical rules. Plain functions are also unit-testable without starting either engine.
**Cost:** Python UDFs in Spark are slower than built-in functions. When I benchmark, I will measure both the shared-UDF version and a native-Spark version and report the gap.

## 004: Python for both engines, developed in WSL2

**Decision:** Beam Python SDK and PySpark, on Windows via WSL2 + Docker Desktop.
**Why:** One language keeps the focus on engine concepts. PySpark and Beam are smoother on Linux than on native Windows.
**Cost:** Python Beam on its default local runner (PrismRunner in Beam 2.78; DirectRunner in older versions) is not representative of Dataflow performance. Performance claims will come only from the Spark benchmark.

## 005: Zero-dependency foundation

**Decision:** The generator, contracts, and tests use the standard library only, and CI runs plain `unittest`.
**Why:** Anyone can clone and run the tests in seconds with no install step. Heavy dependencies (Beam, PySpark, DuckDB, dbt) arrive only with the components that need them.

## 006: A pure-Python reference runner as the oracle

**Decision:** Before writing the Beam job, implement the whole pipeline in plain Python and verify it against the ledger. Beam (and later Spark) must produce identical output, enforced by a parity test.
**Why:** It separates "are my rules right?" from "did I wire the engine correctly?". When a Beam result is wrong, the reference tells me which of the two failed. It also let me verify the logic in an environment with no Beam installed.
**Cost:** The same pipeline exists twice, and the reference does not scale. The duplication is small because both call the shared functions in `contracts/`.

## 007: Dead-letter, never drop

**Decision:** Every input line ends in exactly one place: clean output, dead-letter output (with the raw line and error codes), or an exact duplicate that was removed. `input_lines = clean + dead_letter + duplicates_removed` must always hold.
**Why:** Silently skipping bad rows (what my first GCP version did with a `print` and `continue`) is invisible data loss. This identity makes loss detectable.
**Cost:** Dead-letter storage grows with bad data, and someone has to look at it.

## 008: Dedupe keeps the smallest serialized record

**Decision:** Beam's dedupe uses `CombinePerKey(min)` over the canonical JSON string.
**Why:** Beam does not guarantee element order, so "keep the first one" is not well defined. A deterministic rule makes Beam and the reference agree.
**Cost:** It assumes duplicates are exact copies. If two different records shared a `review_id`, this would silently pick one. The generator only produces exact duplicates, so that case is untested.

## 009: Slim scope, no scale claims

**Decision:** The demo covers one job (cleaning the review stream) on three engines, plus an enterprise-style workflow. No benchmark, no Docker, no orchestrator server, no local language model. The spreadsheet and recipe sources stay in the generator as optional extras.
**Why:** The goal is to show understanding of ETL vs ELT and of Beam vs Spark, not to load-test. A small, fully verified comparison is a stronger artifact than a large unverified one, and everything stays free.
**Cost:** The project says nothing about performance at scale, and the README says so. The data-for-AI angle (RAG corpus, fine-tuning set) is motivation only, not built.

## 010: Spark runs the shared Python rules (UDF pattern)

**Decision:** The Spark job calls `process_line` inside `mapPartitions`, then uses the DataFrame API for the dedupe and output.
**Why:** Identical rules across engines make the parity test meaningful and keep the logic unit-testable without Spark. Rewriting validation as native Spark column expressions would add a second implementation to keep in sync.
**Cost:** Slower than native Spark at scale. A native rewrite, compared against this version, would be a good follow-up.

## 011: DuckDB is the ELT engine, compared semantically

**Decision:** The DuckDB job loads raw lines untouched into a table and does all rules in SQL. Its output is compared to the reference field by field, not byte for byte.
**Why:** ELT means the transform lives in the warehouse, which is the point of this version. SQL cannot reproduce Python's exact JSON formatting (for example 4 vs 4.0), so byte equality would test the wrong thing.
**Cost:** The SQL re-expresses the contract, so it can drift from the Python rules. Three known differences are listed in `duckdb_elt.py`, and the parity test is what catches any others.

## 012: RE2-compatible PII patterns

**Decision:** The email and phone patterns have no lookahead or lookbehind and are shared by Python and SQL.
**Why:** DuckDB uses RE2, which does not support lookarounds. One pattern in one place keeps the engines identical.
**Cost:** No word-boundary checks, so a digit run glued to letters can match. The heuristic was already approximate.

## 013: CI fails when a required engine is missing

**Decision:** Parity tests still skip locally when an engine is not installed, but CI sets `REQUIRE_ENGINES=<engine>` and the test modules raise at import time if that engine is unavailable.
**Why:** A skipped test reports as green. Without the guard, a broken install step could make a parity job pass while testing nothing.
**Cost:** One more environment variable to understand. Verified by running the suite with `REQUIRE_ENGINES=duckdb` on a machine without DuckDB, which fails as intended.

## 014: One runner, exit codes, and a report per engine

**Decision:** `pipelines/run.py` runs any engine, times it, checks it against the ledger and writes `run_report.json`. Exit code 1 means the quality gate failed; 2 means the engine itself failed.
**Why:** The Makefile and the scheduled workflow need the same behavior, and separating "the data was wrong" from "the engine crashed" tells an operator where to look first.
**Cost:** The gate compares against a ledger that only exists for synthetic data. Real data would need thresholds (null rates, volume changes) instead of exact expected counts.
