"""Tests for the synthetic generator and the shared contracts.

Written with unittest so they run with `python -m unittest` or `pytest`.
The key idea: the generator records exactly what it broke (the ledger), and these
tests prove (a) the ledger is truthful and (b) every defect is solvable by the
contract functions. Later, the Beam and Spark pipelines must hit the same numbers.
"""
import csv
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from contracts.review_v1 import normalize_review, parse_ts, validate_review
from contracts.sheet_v1 import fix_mojibake, parse_sheet_date, parse_sheet_rating
from generator.generate import main as generate

ARGS = ["--seed", "42", "--stream-reviews", "3000", "--sheet-reviews", "1000", "--recipes", "600"]


def run(out, extra=None):
    return generate(["--out", str(out)] + (extra or ARGS))


def jsonl(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class GeneratorBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.out = Path(cls._tmp.name)
        cls.ledger = run(cls.out)
        cls.raw = cls.out / "raw"
        cls.truth = cls.out / "ground_truth"

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()


class TestDeterminism(unittest.TestCase):
    def digest(self, root):
        h = hashlib.sha256()
        for p in sorted(Path(root).rglob("*")):
            if p.is_file():
                h.update(p.name.encode())
                h.update(p.read_bytes())
        return h.hexdigest()

    def test_same_seed_same_bytes_and_different_seed_differs(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b, tempfile.TemporaryDirectory() as c:
            run(a), run(b)
            run(c, ["--seed", "7", "--stream-reviews", "3000", "--sheet-reviews", "1000", "--recipes", "600"])
            self.assertEqual(self.digest(a), self.digest(b))
            self.assertNotEqual(self.digest(a), self.digest(c))


class TestStream(GeneratorBase):
    def classify(self):
        as_of = parse_ts(self.ledger["as_of"])
        bad, valid_lines, valid_ids = 0, 0, set()
        for line in (self.raw / "reviews_stream.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                raw = json.loads(line)
            except json.JSONDecodeError:
                bad += 1
                continue
            rec = normalize_review(raw)
            if validate_review(rec, as_of):
                bad += 1
            else:
                valid_lines += 1
                valid_ids.add(rec["review_id"])
        return bad, valid_lines, valid_ids

    def test_contract_reproduces_ledger_numbers(self):
        exp = self.ledger["stream"]["expected"]
        bad, valid_lines, valid_ids = self.classify()
        self.assertEqual(bad, exp["dlq_rows"])
        self.assertEqual(valid_lines - len(valid_ids), exp["duplicates_removed"])
        self.assertEqual(len(valid_ids), exp["valid_unique_reviews"])

    def test_every_defect_type_actually_occurs(self):
        counts = self.ledger["stream"]["defect_counts"]
        for name in ("malformed_json", "missing_required", "rating_out_of_range", "empty_text",
                     "future_timestamp", "schema_drift_v2", "pii_in_text", "late_arrival", "duplicate_exact"):
            self.assertGreater(counts.get(name, 0), 0, name)

    def test_pii_and_v2_rows_match_ledger(self):
        lines = (self.raw / "reviews_stream.jsonl").read_text(encoding="utf-8").splitlines()
        exp = self.ledger["stream"]["expected"]
        self.assertEqual(sum("@example.com" in l or "+1-555-01" in l for l in lines), exp["pii_rows_to_scrub"])
        self.assertEqual(sum('"stars"' in l for l in lines), exp["schema_v2_rows_to_normalize"])

    def test_defect_line_numbers_are_correct(self):
        lines = (self.raw / "reviews_stream.jsonl").read_text(encoding="utf-8").splitlines()
        stream_defects = [d for d in jsonl(self.truth / "defects.jsonl") if d["source"] == "stream"]
        for d in stream_defects:
            if d["defect"] == "malformed_json":
                with self.assertRaises(json.JSONDecodeError):
                    json.loads(lines[d["line"] - 1])
        late = [d["line"] for d in stream_defects if d["defect"] == "late_arrival"]
        first_late = min(late)
        # Late arrivals are appended at the end: nothing but late rows follows the first one.
        non_late_after = [d for d in stream_defects if d["line"] > first_late and d["defect"] != "late_arrival"]
        self.assertEqual(non_late_after, [])
        self.assertEqual(len(lines) - first_late + 1, len(late))


class TestSheet(GeneratorBase):
    def rows(self):
        with open(self.raw / "reviews_sheet.csv", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))

    def test_has_bom_and_expected_header(self):
        self.assertEqual((self.raw / "reviews_sheet.csv").read_bytes()[:3], b"\xef\xbb\xbf")
        self.assertEqual(list(self.rows()[0].keys()), ["Place", "City", "Date", "Rating", "Dish", "Notes", "Spent"])

    def test_row_counts_and_dedupe_target(self):
        rows, truth = self.rows(), jsonl(self.truth / "sheet_rows.jsonl")
        self.assertEqual(len(rows), self.ledger["sheet"]["rows"])
        self.assertEqual(len(truth), len(rows))
        self.assertEqual(len({t["review_id"] for t in truth}),
                         self.ledger["sheet"]["expected"]["unique_reviews_after_dedupe"])

    def test_every_messy_date_and_rating_round_trips(self):
        for row, t in zip(self.rows(), jsonl(self.truth / "sheet_rows.jsonl")):
            self.assertEqual(parse_sheet_date(row["Date"]), t["true_date"])
            parsed = parse_sheet_rating(row["Rating"])
            if row["Rating"].strip():
                self.assertEqual(parsed, t["true_rating"])
            else:
                self.assertIsNone(parsed)

    def test_blank_ratings_match_ledger(self):
        blanks = sum(1 for r in self.rows() if not r["Rating"].strip())
        self.assertEqual(blanks, self.ledger["sheet"]["expected"]["rows_with_missing_rating"])

    def test_mojibake_is_present_and_fixable(self):
        moji = [d for d in jsonl(self.truth / "defects.jsonl") if d["defect"] == "mojibake"]
        self.assertGreater(len(moji), 0)
        rows, truth = self.rows(), jsonl(self.truth / "sheet_rows.jsonl")
        broken_rows = {d["row"] for d in moji}
        for row, t in zip(self.rows(), truth):
            fixed = fix_mojibake(row["Notes"]).strip()
            # Exact round-trip for EVERY row: fixes the broken ones, leaves the good ones untouched.
            self.assertEqual(fixed, t["true_notes"])
            if t["row"] in broken_rows:
                self.assertNotEqual(row["Notes"], t["true_notes"])


class TestRecipes(GeneratorBase):
    def recipes(self):
        return jsonl(self.raw / "recipes.jsonl")

    def test_counts_and_ingredient_schema_variants(self):
        recs = self.recipes()
        self.assertEqual(len(recs), self.ledger["recipes"]["recipes"])
        self.assertEqual(len({r["recipe_id"] for r in recs}), len(recs))
        blobs = sum("ingredients_text" in r for r in recs)
        self.assertEqual(blobs, self.ledger["recipes"]["defect_counts"]["ingredients_as_text_blob"])
        self.assertEqual(blobs + sum("ingredients" in r for r in recs), len(recs))

    def test_near_duplicate_clusters_are_consistent(self):
        by_id = {r["recipe_id"]: r for r in self.recipes()}
        clusters = self.ledger["recipes"]["clusters"]
        self.assertGreater(len(clusters), 0)
        collapsed = 0
        for c in clusters:
            cuisines = {by_id[m]["cuisine"] for m in c["members"]}
            self.assertEqual(len(cuisines), 1)
            collapsed += len(c["members"]) - 1
        self.assertEqual(collapsed, self.ledger["recipes"]["expected"]["near_duplicates_to_collapse"])

    def test_preferences_profile_is_labeled_synthetic(self):
        prof = json.loads((self.raw / "preferences.json").read_text(encoding="utf-8"))
        self.assertIn("synthetic", prof["note"].lower())


class TestContractUnits(unittest.TestCase):
    AS_OF = parse_ts("2026-07-01T00:00:00Z")

    def good(self):
        return {"review_id": "r-1", "event_time": "2026-01-01T00:00:00Z", "place": "X", "rating": 4, "text": "ok"}

    def test_valid_record(self):
        self.assertEqual(validate_review(self.good(), self.AS_OF), [])

    def test_each_error_code(self):
        cases = {
            "missing:text": {"text": None},
            "rating_range": {"rating": 6},
            "rating_type": {"rating": "five"},
            "empty_text": {"text": "   "},
            "bad_timestamp": {"event_time": "yesterday"},
            "future_timestamp": {"event_time": "2027-01-01T00:00:00Z"},
        }
        for code, patch in cases.items():
            rec = {**self.good(), **patch}
            self.assertIn(code, validate_review(rec, self.AS_OF))

    def test_bool_is_not_a_rating(self):
        self.assertIn("rating_type", validate_review({**self.good(), "rating": True}, self.AS_OF))

    def test_v2_normalization(self):
        raw = {"review_id": "r-2", "restaurant": "Y", "stars": 5, "ts": 1767225600, "text": "ok"}
        rec = normalize_review(raw)
        self.assertEqual((rec["place"], rec["rating"], rec["event_time"]), ("Y", 5, "2026-01-01T00:00:00Z"))
        self.assertEqual(validate_review(rec, self.AS_OF), [])

    def test_sheet_parsers_edge_cases(self):
        self.assertEqual(parse_sheet_rating("9/10"), 4.5)
        self.assertEqual(parse_sheet_rating("★★★★½"), 4.5)
        self.assertIsNone(parse_sheet_rating("great"))
        self.assertIsNone(parse_sheet_date("31/31/2024"))
        self.assertEqual(fix_mojibake("Montréal"), "Montréal")          # already correct: unchanged
        self.assertEqual(fix_mojibake("â\x80\x94"), "—")


if __name__ == "__main__":
    unittest.main()
