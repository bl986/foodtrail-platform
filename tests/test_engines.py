"""Parity tests for the Spark and DuckDB engines against the pure-Python reference runner.

Each class skips itself when its engine is not installed (CI installs one engine per job).

  Spark : output must be byte-for-byte identical to the reference (same rules, same serializer).
  DuckDB: SQL cannot reproduce Python's exact JSON formatting (e.g. 4 vs 4.0), so it is compared
          semantically: same rows, same field values, same dead-letter reasons.
"""
import importlib.util
import json
import shutil
import unittest

from pipelines.report import CLEAN_STEM, DEAD_STEM, build_report, compare_to_ledger, read_jsonl
from tests.helpers import AS_OF, ReferenceBase, require_engine

HAS_SPARK = importlib.util.find_spec("pyspark") is not None and shutil.which("java") is not None
HAS_DUCKDB = importlib.util.find_spec("duckdb") is not None
require_engine("spark", HAS_SPARK)
require_engine("duckdb", HAS_DUCKDB)

SHARED_FIELDS = ("event_time", "place", "city", "country", "dish", "text", "currency", "tags",
                 "source", "source_schema_version", "pii_scrubbed")


def canonical(out, stem):
    return sorted(json.dumps(r, sort_keys=True, ensure_ascii=False) for r in read_jsonl(out, stem))


@unittest.skipUnless(HAS_SPARK, "pyspark and/or Java not available (CI installs them)")
class TestSparkParity(ReferenceBase):
    def test_spark_output_is_identical_to_reference(self):
        from pipelines import spark_reviews

        out = self.root / "spark"
        spark_reviews.run(self.input, out, AS_OF)

        self.assertEqual(compare_to_ledger(build_report(self.input, out), self.ledger), [])
        self.assertEqual(canonical(out, CLEAN_STEM), canonical(self.ref_out, CLEAN_STEM))
        self.assertEqual(canonical(out, DEAD_STEM), canonical(self.ref_out, DEAD_STEM))


@unittest.skipUnless(HAS_DUCKDB, "duckdb not installed (CI installs it)")
class TestDuckDBParity(ReferenceBase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        from pipelines import duckdb_elt

        cls.duck_out = cls.root / "duckdb"
        cls.layer_counts = duckdb_elt.run(cls.input, cls.duck_out, AS_OF)

    def test_matches_every_ledger_number(self):
        self.assertEqual(compare_to_ledger(build_report(self.input, self.duck_out), self.ledger), [])

    def test_clean_rows_match_reference_field_by_field(self):
        ref = {r["review_id"]: r for r in read_jsonl(self.ref_out, CLEAN_STEM)}
        duck = {r["review_id"]: r for r in read_jsonl(self.duck_out, CLEAN_STEM)}
        self.assertEqual(set(duck), set(ref))
        for rid, r in ref.items():
            d = duck[rid]
            for field in SHARED_FIELDS:
                self.assertEqual(d[field], r[field], f"{rid}.{field}")
            self.assertEqual(float(d["rating"]), float(r["rating"]), f"{rid}.rating")
            self.assertAlmostEqual(float(d["price_local"]), float(r["price_local"]), places=6)

    def test_dead_letter_rows_match_reference(self):
        def pairs(out):
            return sorted((d["raw"], d["errors"][0]) for d in read_jsonl(out, DEAD_STEM))
        self.assertEqual(pairs(self.duck_out), pairs(self.ref_out))

    def test_every_input_line_is_accounted_for_in_the_layers(self):
        raw = self.layer_counts["raw_reviews"]
        self.assertEqual(raw, self.ledger["stream"]["total_lines"])
        # raw = dead-lettered + valid rows (valid rows include the duplicates that dedupe removes)
        dup = self.ledger["stream"]["expected"]["duplicates_removed"]
        self.assertEqual(raw, self.layer_counts["dead_letter"] + self.layer_counts["clean_reviews"] + dup)


if __name__ == "__main__":
    unittest.main()
