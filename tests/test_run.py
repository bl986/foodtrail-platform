"""Tests for the engine runner and the summary table (uses the reference engine, so no extra installs)."""
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pipelines import run, summarize
from tests.helpers import ReferenceBase


class TestRun(ReferenceBase):
    def paths(self, name):
        return ["--engine", "reference", "--input", str(self.input), "--out", str(self.root / name),
                "--ledger", str(self.root / "data" / "ground_truth" / "defect_ledger.json")]

    def test_pass_writes_a_complete_report(self):
        self.assertEqual(run.main(self.paths("run_ok")), 0)
        report = json.loads((self.root / "run_ok" / "run_report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["engine"], "reference")
        self.assertTrue(report["ledger_check"]["passed"])
        self.assertGreaterEqual(report["seconds"], 0)
        self.assertEqual(report["input_lines"], report["clean_rows"] + report["dead_letter_rows"] + report["duplicates_removed"])

    def test_wrong_ledger_fails_the_gate_with_exit_1(self):
        ledger = copy.deepcopy(self.ledger)
        ledger["stream"]["expected"]["dlq_rows"] += 1
        bad = self.root / "bad_ledger.json"
        bad.write_text(json.dumps(ledger), encoding="utf-8")
        args = self.paths("run_gate")
        args[args.index("--ledger") + 1] = str(bad)
        self.assertEqual(run.main(args), 1)
        report = json.loads((self.root / "run_gate" / "run_report.json").read_text(encoding="utf-8"))
        self.assertFalse(report["ledger_check"]["passed"])
        self.assertTrue(any("dead_letter_rows" in m for m in report["ledger_check"]["mismatches"]))

    def test_engine_crash_is_exit_2_and_still_writes_a_report(self):
        with mock.patch.dict(run.ENGINES, {"reference": "pipelines.does_not_exist"}):
            self.assertEqual(run.main(self.paths("run_crash")), 2)
        report = json.loads((self.root / "run_crash" / "run_report.json").read_text(encoding="utf-8"))
        self.assertFalse(report["ledger_check"]["passed"])
        self.assertNotEqual(report["engine_exit_code"], 0)


class TestSummarize(unittest.TestCase):
    def fake(self, engine, passed=True):
        return {"engine": engine, "engine_version": "1.0", "seconds": 1.5, "clean_rows": 10, "dead_letter_rows": 2,
                "duplicates_removed": 1, "pii_rows_scrubbed": 3, "schema_v2_rows_normalized": 4,
                "ledger_check": {"passed": passed, "mismatches": [] if passed else ["clean_rows: got 9, expected 10"]}}

    def test_table_orders_engines_and_shows_mismatches(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, ok in (("spark", True), ("duckdb", False), ("reference", True)):
                d = Path(tmp) / name
                d.mkdir()
                (d / "run_report.json").write_text(json.dumps(self.fake(name, ok)), encoding="utf-8")
            md = summarize.to_markdown(summarize.load_reports(tmp))
        self.assertLess(md.index("| reference"), md.index("| duckdb"))
        self.assertLess(md.index("| duckdb"), md.index("| spark"))
        self.assertIn("**FAIL**", md)
        self.assertIn("clean_rows: got 9, expected 10", md)

    def test_empty_directory_is_reported_not_crashed(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIn("No run reports found", summarize.to_markdown(summarize.load_reports(tmp)))


if __name__ == "__main__":
    unittest.main()
