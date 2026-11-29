"""Run report and ledger check, computed from an engine's OUTPUT files.

Because it only reads the output directory, the same report and the same checks apply
to the reference runner, Beam, and (later) Spark.

Usage:
  python -m pipelines.report --input data/raw/reviews_stream.jsonl \\
      --out out/beam --ledger data/ground_truth/defect_ledger.json
Exits with status 1 if any number disagrees with the ledger.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

CLEAN_STEM = "reviews_clean"
DEAD_STEM = "reviews_dead_letter"

# Map raw error codes onto the ledger's defect names.
CATEGORY_CODES = {
    "malformed_json": "malformed_json",
    "rating_type": "rating_out_of_range",
    "rating_range": "rating_out_of_range",
    "empty_text": "empty_text",
    "future_timestamp": "future_timestamp",
}


def category(first_error: str) -> str:
    if first_error.startswith("missing:"):
        return "missing_required"
    return CATEGORY_CODES.get(first_error, first_error)


def output_files(out_dir, stem) -> list[Path]:
    """Beam/reference/DuckDB write `<stem>-0000x-of-0000y.jsonl`; Spark writes `<stem>/part-*` files."""
    out = Path(out_dir)
    files = sorted(out.glob(f"{stem}*.jsonl"))
    if (out / stem).is_dir():
        files += sorted(p for p in (out / stem).glob("part-*") if p.is_file())
    return files


def read_jsonl(out_dir, stem) -> list[dict]:
    rows = []
    for p in output_files(out_dir, stem):
        with open(p, encoding="utf-8", newline="\n") as f:
            rows.extend(json.loads(line) for line in f if line.strip())
    return rows


def count_lines(path) -> int:
    with open(path, encoding="utf-8", newline="\n") as f:
        return sum(1 for _ in f)


def build_report(input_path, out_dir) -> dict:
    clean = read_jsonl(out_dir, CLEAN_STEM)
    dead = read_jsonl(out_dir, DEAD_STEM)
    input_lines = count_lines(input_path)
    return {
        "input_lines": input_lines,
        "clean_rows": len(clean),
        "dead_letter_rows": len(dead),
        # Every input line is either clean, dead-lettered, or a removed duplicate.
        "duplicates_removed": input_lines - len(dead) - len(clean),
        "pii_rows_scrubbed": sum(1 for r in clean if r.get("pii_scrubbed")),
        "schema_v2_rows_normalized": sum(1 for r in clean if r.get("source_schema_version") == 2),
        "dead_letter_by_category": dict(Counter(category(d["errors"][0]) for d in dead)),
    }


def compare_to_ledger(report: dict, ledger: dict) -> list[str]:
    """Return a list of human-readable mismatches (empty list = pass)."""
    s = ledger["stream"]
    exp, counts = s["expected"], s["defect_counts"]
    checks = [
        ("input_lines", report["input_lines"], s["total_lines"]),
        ("dead_letter_rows", report["dead_letter_rows"], exp["dlq_rows"]),
        ("clean_rows", report["clean_rows"], exp["valid_unique_reviews"]),
        ("duplicates_removed", report["duplicates_removed"], exp["duplicates_removed"]),
        ("pii_rows_scrubbed", report["pii_rows_scrubbed"], exp["pii_rows_to_scrub"]),
        ("schema_v2_rows_normalized", report["schema_v2_rows_normalized"], exp["schema_v2_rows_to_normalize"]),
    ]
    for name in ("malformed_json", "missing_required", "rating_out_of_range", "empty_text", "future_timestamp"):
        checks.append((f"dead_letter[{name}]", report["dead_letter_by_category"].get(name, 0), counts.get(name, 0)))
    return [f"{n}: got {got}, expected {want}" for n, got, want in checks if got != want]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--ledger", required=True)
    a = ap.parse_args(argv)
    report = build_report(a.input, a.out)
    mismatches = compare_to_ledger(report, json.loads(Path(a.ledger).read_text(encoding="utf-8")))
    report["ledger_check"] = {"passed": not mismatches, "mismatches": mismatches}
    (Path(a.out) / "run_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print("PASS" if not mismatches else "FAIL: " + "; ".join(mismatches))
    return 0 if not mismatches else 1


if __name__ == "__main__":
    sys.exit(main())
