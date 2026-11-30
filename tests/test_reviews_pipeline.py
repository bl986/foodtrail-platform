"""Tests for the review pipeline layer.

- PII and per-line logic: unit tests.
- Reference runner: proves the logic reproduces every number in the defect ledger.
- Ledger gate: proves the check fails when data is lost.
- Beam parity: runs the real Beam pipeline and requires output identical to the reference
  runner. Skipped automatically when apache-beam is not installed; CI installs it.
"""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from contracts.pii import scrub_pii
from contracts.review_v1 import parse_ts, process_line
from tests.helpers import AS_OF, ReferenceBase, require_engine
from pipelines.report import DEAD_STEM, CLEAN_STEM, build_report, compare_to_ledger, read_jsonl

HAS_BEAM = importlib.util.find_spec("apache_beam") is not None
require_engine("beam", HAS_BEAM)


class TestPII(unittest.TestCase):
    def test_email_and_phone_replaced(self):
        text, n = scrub_pii("Message me at traveler42@example.com or call +1-555-0142 tonight.")
        self.assertEqual(n, 2)
        self.assertNotIn("@", text)
        self.assertNotIn("555", text)
        self.assertIn("[EMAIL]", text)
        self.assertIn("[PHONE]", text)

    def test_normal_review_text_untouched(self):
        for t in ("Waited 45 minutes. Not worth the queue.", "Paid 12.50 EUR for 2 dishes, would go back in 2026."):
            self.assertEqual(scrub_pii(t), (t, 0))


class TestProcessLine(unittest.TestCase):
    AS = parse_ts(AS_OF)
    GOOD = {"review_id": "r1", "event_time": "2026-01-01T00:00:00Z", "place": "X", "rating": 4, "text": "fine"}

    def test_every_line_lands_in_exactly_one_bucket(self):
        cases = {
            "": "empty_line",
            "{broken": "malformed_json",
            "[1, 2]": "not_an_object",
            json.dumps({**self.GOOD, "rating": 9}): "rating_range",
        }
        for line, code in cases.items():
            tag, payload = process_line(line, self.AS)
            self.assertEqual(tag, "dead")
            self.assertEqual(payload["errors"][0], code)
            self.assertEqual(payload["raw"], line)          # raw input is preserved for debugging

    def test_good_row_is_normalized_and_scrubbed(self):
        v2 = {"schema_version": 2, "review_id": "r2", "ts": 1767225600, "restaurant": "Y", "stars": 5,
              "text": "Email a@b.com"}
        tag, row = process_line(json.dumps(v2), self.AS)
        self.assertEqual(tag, "good")
        self.assertEqual((row["place"], row["rating"], row["source_schema_version"]), ("Y", 5, 2))
        self.assertEqual(row["text"], "Email [EMAIL]")
        self.assertTrue(row["pii_scrubbed"])
        self.assertNotIn("stars", row)


class TestReferenceRunner(ReferenceBase):
    def test_matches_every_ledger_number(self):
        report = build_report(self.input, self.ref_out)
        self.assertEqual(compare_to_ledger(report, self.ledger), [])

    def test_clean_output_is_unique_and_scrubbed(self):
        clean = read_jsonl(self.ref_out, CLEAN_STEM)
        ids = [r["review_id"] for r in clean]
        self.assertEqual(len(ids), len(set(ids)))
        blob = json.dumps(clean)
        self.assertNotIn("@example.com", blob)
        self.assertNotIn("+1-555-01", blob)
        self.assertTrue(all(r["rating"] >= 1 and r["rating"] <= 5 for r in clean))

    def test_dead_letter_rows_keep_raw_input_and_reasons(self):
        dead = read_jsonl(self.ref_out, DEAD_STEM)
        self.assertGreater(len(dead), 0)
        self.assertTrue(all(d["errors"] and "raw" in d for d in dead))

    def test_ledger_check_fails_when_a_row_is_lost(self):
        """A gate that cannot fail proves nothing: delete one dead-letter row and expect a mismatch."""
        with tempfile.TemporaryDirectory() as tmp:
            tampered = Path(tmp)
            for p in self.ref_out.glob("*.jsonl"):
                (tampered / p.name).write_text(p.read_text(encoding="utf-8"), encoding="utf-8")
            dead_file = next(tampered.glob(f"{DEAD_STEM}*.jsonl"))
            lines = dead_file.read_text(encoding="utf-8").splitlines(keepends=True)
            dead_file.write_text("".join(lines[1:]), encoding="utf-8")
            mismatches = compare_to_ledger(build_report(self.input, tampered), self.ledger)
            self.assertTrue(any("dead_letter_rows" in m for m in mismatches), mismatches)


@unittest.skipUnless(HAS_BEAM, "apache-beam not installed (CI installs it)")
class TestBeamParity(ReferenceBase):
    def test_beam_output_is_identical_to_reference(self):
        from pipelines import beam_reviews

        beam_out = self.root / "beam"
        beam_reviews.run(["--input", str(self.input), "--output", str(beam_out), "--as_of", AS_OF])

        report = build_report(self.input, beam_out)
        self.assertEqual(compare_to_ledger(report, self.ledger), [])

        def canonical(out, stem):
            return sorted(json.dumps(r, sort_keys=True, ensure_ascii=False) for r in read_jsonl(out, stem))

        self.assertEqual(canonical(beam_out, CLEAN_STEM), canonical(self.ref_out, CLEAN_STEM))
        self.assertEqual(canonical(beam_out, DEAD_STEM), canonical(self.ref_out, DEAD_STEM))


if __name__ == "__main__":
    unittest.main()
