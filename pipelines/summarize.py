"""Combine every engine's run_report.json into one Markdown table.

Usage:
  python -m pipelines.summarize out            # prints Markdown
  python -m pipelines.summarize reports >> "$GITHUB_STEP_SUMMARY"
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ORDER = ["reference", "duckdb", "beam", "spark"]


def load_reports(root) -> list[dict]:
    reports = [json.loads(p.read_text(encoding="utf-8")) for p in Path(root).rglob("run_report.json")]
    reports = [r for r in reports if "engine" in r]
    return sorted(reports, key=lambda r: ORDER.index(r["engine"]) if r["engine"] in ORDER else 99)


def to_markdown(reports: list[dict]) -> str:
    lines = ["## Pipeline run summary", ""]
    if not reports:
        return "\n".join(lines + ["No run reports found."]) + "\n"
    lines += ["| Engine | Version | Result | Seconds | Clean | Dead-letter | Duplicates | PII scrubbed | Schema v2 |",
              "|---|---|---|---|---|---|---|---|---|"]
    for r in reports:
        ok = r["ledger_check"]["passed"]
        lines.append("| {engine} | {ver} | {res} | {sec} | {clean} | {dead} | {dup} | {pii} | {v2} |".format(
            engine=r["engine"], ver=r.get("engine_version") or "-", res="PASS" if ok else "**FAIL**",
            sec=r.get("seconds", "-"), clean=r.get("clean_rows", "-"), dead=r.get("dead_letter_rows", "-"),
            dup=r.get("duplicates_removed", "-"), pii=r.get("pii_rows_scrubbed", "-"),
            v2=r.get("schema_v2_rows_normalized", "-")))
    failures = [(r["engine"], m) for r in reports for m in r["ledger_check"]["mismatches"]]
    if failures:
        lines += ["", "### Mismatches against the ledger", ""] + [f"- **{e}**: {m}" for e, m in failures]
    lines += ["", "Seconds are wall time including process startup. They are small-data timings on a shared "
                  "runner, not a benchmark."]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print("usage: python -m pipelines.summarize <directory-with-run_report.json-files>", file=sys.stderr)
        return 2
    sys.stdout.write(to_markdown(load_reports(argv[0])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
