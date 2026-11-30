"""Run one engine end to end: execute it, time it, check the output against the ledger, write a report.

This is the single entry point used by the Makefile and the scheduled GitHub Actions workflow.

Exit codes: 0 = engine ran and every count matches the ledger
            1 = engine ran but a count disagrees with the ledger (quality gate failed)
            2 = the engine itself failed to run

Usage:
  python -m pipelines.run --engine duckdb --input data/raw/reviews_stream.jsonl \\
      --out out/duckdb --ledger data/ground_truth/defect_ledger.json
"""
from __future__ import annotations

import argparse
import importlib.metadata
import json
import platform
import subprocess
import sys
import time
from pathlib import Path

from pipelines.report import build_report, compare_to_ledger

ENGINES = {
    "reference": "pipelines.reference_runner",
    "beam": "pipelines.beam_reviews",
    "spark": "pipelines.spark_reviews",
    "duckdb": "pipelines.duckdb_elt",
}
PACKAGES = {"beam": "apache-beam", "spark": "pyspark", "duckdb": "duckdb"}


def engine_version(engine: str) -> str | None:
    pkg = PACKAGES.get(engine)
    if not pkg:
        return None
    try:
        return importlib.metadata.version(pkg)
    except importlib.metadata.PackageNotFoundError:
        return None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True, choices=sorted(ENGINES))
    ap.add_argument("--input", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--as_of", default=None, help="Default: the as_of time recorded in the ledger")
    a = ap.parse_args(argv)

    ledger = json.loads(Path(a.ledger).read_text(encoding="utf-8"))
    as_of = a.as_of or ledger["as_of"]
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    base = {"engine": a.engine, "engine_version": engine_version(a.engine),
            "python": platform.python_version(), "as_of": as_of}

    cmd = [sys.executable, "-m", ENGINES[a.engine], "--input", a.input, "--output", a.out, "--as_of", as_of]
    start = time.time()
    proc = subprocess.run(cmd)
    seconds = round(time.time() - start, 1)

    if proc.returncode != 0:
        report = {**base, "seconds": seconds, "engine_exit_code": proc.returncode,
                  "ledger_check": {"passed": False, "mismatches": [f"engine exited with code {proc.returncode}"]}}
        (out / "run_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"[{a.engine}] ENGINE FAILED (exit {proc.returncode})")
        return 2

    report = build_report(a.input, a.out)
    mismatches = compare_to_ledger(report, ledger)
    report = {**base, "seconds": seconds, **report, "ledger_check": {"passed": not mismatches, "mismatches": mismatches}}
    (out / "run_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    verdict = "PASS" if not mismatches else "FAIL: " + "; ".join(mismatches)
    print(f"[{a.engine}] {verdict}  ({seconds}s wall time including startup)")
    return 0 if not mismatches else 1


if __name__ == "__main__":
    sys.exit(main())
