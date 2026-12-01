# Runbook

What to do when the pipeline or its workflow misbehaves. It describes the tools this repo
actually has. None of the failures below has happened in my runs so far, so the causes listed
are *likely suspects*, not confirmed history. When a real incident happens, add it to the
"Incident log" at the bottom.

## Where to look first

| What | Where |
|---|---|
| Result of the last run, per engine | Actions tab, workflow **pipeline**, run **summary** page (a table with PASS/FAIL and counts) |
| Details of one engine's run | Download the artifact `report-<engine>`; open `run_report.json` |
| The rejected rows themselves | `reviews_dead_letter` in the same artifact: each line has the raw input and an error code |
| Is it the code or the data? | Run the plain-Python reference: `python -m pipelines.run --engine reference ...` and compare |

Exit codes of `python -m pipelines.run`: `0` pass, `1` quality gate failed (a count disagrees
with the ledger), `2` the engine itself failed to run.

## Scenario 1: the quality gate failed (exit 1, red "Run engine and check" step)

1. Open `run_report.json` and read `ledger_check.mismatches`. Each line says what was counted
   against what was expected, for example `dead_letter[empty_text]: got 30, expected 35`.
2. Check whether the reference engine also fails in the same run.
   - **Reference passes, one engine fails:** that engine disagrees with the shared rules. Suspect
     a recent change to that engine's file. Run the parity test for it
     (`python -m unittest -v tests.test_engines`) to see which rows differ.
   - **All engines fail the same way:** the data or the rules changed. Compare the generator
     version and seed, and check whether `contracts/` was edited without updating the ledger.
3. Check the identity `input_lines = clean_rows + dead_letter_rows + duplicates_removed` in the
   report. If it does not hold, rows were lost or invented, which is the most serious failure.

## Scenario 2: an engine failed to run (exit 2)

The report contains `engine_exit_code`; the engine's own log is in the step output. Likely suspects:

- **Spark:** Java missing or too old (`java -version`; PySpark 4.x needs 17 or newer). A
  `ModuleNotFoundError: contracts` from a worker means the workers cannot import the repo; the job
  sets `PYTHONPATH` and `PYSPARK_PYTHON` to prevent this.
- **Beam or DuckDB:** package not installed or no wheel for this Python version
  (`pip install -r requirements-<engine>.txt` shows which).
- **Any engine:** input file missing because the `generate` job failed; check that job first.

## Scenario 3: the dead-letter volume changes

On real data (not these synthetic runs, where the seed fixes the counts), a jump in rejected rows
usually means the source changed. `dead_letter_by_category` in the report shows which rule is
firing. A new `missing:<field>` category after a release often means a renamed field, which is
the same pattern as the generator's schema-v2 rows: extend `normalize_review` and the contract
document, then add the case to the generator and ledger so it stays tested.

## Scenario 4: the scheduled run did not happen or is red

- Scheduled workflows run only on the default branch and can be delayed. GitHub may disable
  schedules on a repository with no activity for a long time; re-enable under the Actions tab.
- Run it manually: Actions, **pipeline**, **Run workflow** (choose `small` or `medium`).
- If `summary` is red but engines are green, a `report-*` artifact is probably missing; check
  that each `process` job reached its upload step.

## Changing a rule safely

1. Edit `contracts/` (and the SQL in `pipelines/duckdb_elt.py` if the rule is validation or cleaning).
2. Update `docs/DATA_CONTRACT.md`.
3. Update the generator and ledger if the rule creates a new class of defect.
4. Run `python3 -m unittest`, then `make all-engines`. Every engine must pass before merging.

## Incident log

### 2026-11-30: seven Node.js 20 warnings on every workflow run (open)

- **Symptom:** the run page showed 7 annotations saying actions target Node.js 20 but are being
  forced to run on Node.js 24. Jobs still passed.
- **Root cause:** the workflows pin older major versions of first-party actions (`checkout`,
  `setup-python`, `upload-artifact`, `download-artifact`, `setup-java`). GitHub has removed Node 20
  from its runners, so it forces these actions onto Node 24.
- **Fix:** bump each action to a version that supports Node 24. `.github/dependabot.yml` is set up to open
  those pull requests monthly; CI runs on each one before merging. Not yet done.
- **Catch it sooner:** read run annotations, not only the green check mark. A warning today can be a failure later.

*(Add new incidents above this line: date, symptom, root cause, fix, how it could be caught sooner.)*
