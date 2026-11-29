# Data contract (v1)

The rules every pipeline in this repo must apply. The reference implementation is
engine-agnostic Python in [`contracts/`](../contracts): the Beam job and the Spark job
import the same functions, so their outputs can be compared fairly.

## Sources

| Source | File | Path | Shape |
|---|---|---|---|
| App events | `raw/reviews_stream.jsonl` | Beam (streaming-style) | One JSON object per line |
| Spreadsheet export | `raw/reviews_sheet.csv` | Batch | CSV with BOM, no ID column |
| Recipe docs | `raw/recipes.jsonl` | Spark (batch) | JSON lines, ingredient schema varies |

## Review events (`contracts/review_v1.py`)

Required: `review_id`, `event_time`, `place`, `rating`, `text`.

| Check | Error code | Action |
|---|---|---|
| Line is not valid JSON | `malformed_json` | Dead-letter |
| Required field missing or null | `missing:<field>` | Dead-letter |
| Rating not a number (booleans rejected) | `rating_type` | Dead-letter |
| Rating outside 1 to 5 | `rating_range` | Dead-letter |
| Text empty or whitespace | `empty_text` | Dead-letter |
| Timestamp unparseable | `bad_timestamp` | Dead-letter |
| Timestamp after the run's `as_of` time | `future_timestamp` | Dead-letter |

Valid but needing work:

| Situation | Action |
|---|---|
| Schema v2 (`restaurant`, `stars`, `ts` epoch seconds) | `normalize_review` maps to v1 names |
| Exact duplicate `review_id` | Keep one (smallest canonical JSON, so the choice is deterministic) |
| Email or phone number in text | Replaced with `[EMAIL]` / `[PHONE]` (regex heuristic, `contracts/pii.py`; patterns are RE2-compatible so SQL engines use the same ones); row flagged `pii_scrubbed` |
| Late arrival (old `event_time` near the end of the file) | Accept; windowing behavior documented when the Beam job exists |

## Spreadsheet (`contracts/sheet_v1.py`)

- Four date formats are accepted; slash dates are read as **MM/DD/YYYY**. This is an assumption. Real exports can be ambiguous, and the generator always uses US order.
- Ratings arrive as `4`, `4.5/5`, `9/10`, or stars (`★★★★½`) and normalize to a 1 to 5 float. Blank stays null and is not guessed.
- Mojibake (UTF-8 text decoded as Latin-1) is reversed by `fix_mojibake`; correct text is left unchanged.
- There is no ID column, so the pipeline must derive a deterministic key. *(Design decision pending.)*

## Recipes

Ingredients arrive either as a list `ingredients` or a text blob `ingredients_text`. `servings` may be an int or a string like `"4 servings"`. Near-duplicate recipes (reordered ingredients, a tweaked quantity, a renamed title) must collapse to one. *(Parsing and near-duplicate detection are not implemented yet.)*

## Ground truth

`data/ground_truth/defect_ledger.json` lists the exact numbers a correct pipeline must reach (for example `expected.dlq_rows`). `defects.jsonl` lists every injected defect with its line or row. The test suite proves the ledger is truthful and every defect is solvable.
