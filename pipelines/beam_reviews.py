"""Apache Beam (Python SDK) batch pipeline for review events.

    ReadFromText ─► ParDo(ParseAndValidate) ─┬─ good ─► ToClean-ready rows ─► key by id ─► dedupe ─► write clean
                                             └─ dead_letter ─────────────────────────────────────► write dead-letter

All business rules live in `contracts/` (shared with the reference runner and, later,
Spark). This file only wires them into Beam: reading, tagged outputs, a keyed dedupe,
and writing.

Runs on Beam's default local runner (free). In Beam 2.78 the first real run used PrismRunner;
older versions defaulted to the DirectRunner. The same code runs on Dataflow by
passing Beam's own flags, e.g.:
  --runner DataflowRunner --project P --region R --temp_location gs://... --staging_location gs://...

Dataflow gotcha: workers do not have this repo's `contracts/` package. When moving to
Dataflow, package it (e.g. --setup_file ./setup.py) or workers fail with ModuleNotFoundError.

Usage (local):
  python -m pipelines.beam_reviews --input data/raw/reviews_stream.jsonl \\
      --output out/beam --as_of 2026-07-01T00:00:00Z

Note on arguments: our own flags are parsed first and everything else is handed to
PipelineOptions explicitly. (In my first GCP version, failing to pass sys.argv into
PipelineOptions caused 'Unparseable argument' / missing-path errors; see docs.)
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

from contracts.review_v1 import parse_ts, process_line, to_json

CLEAN_STEM = "reviews_clean"
DEAD_STEM = "reviews_dead_letter"


def key_by_review_id(row: dict):
    return row["review_id"], to_json(row)


class ParseAndValidate(beam.DoFn):
    """One input line in; either a clean row (main output) or a dead-letter record (tagged)."""

    DEAD = "dead_letter"

    def __init__(self, as_of_iso: str):
        self._as_of_iso = as_of_iso
        self._as_of = None

    def setup(self):
        self._as_of = parse_ts(self._as_of_iso)

    def process(self, line):
        tag, payload = process_line(line, self._as_of)
        if tag == "good":
            yield payload
        else:
            yield beam.pvalue.TaggedOutput(self.DEAD, payload)


def build(p, input_path: str, out_dir: str, as_of_iso: str) -> None:
    results = (
        p
        | "ReadLines" >> beam.io.ReadFromText(input_path)
        | "ParseValidate" >> beam.ParDo(ParseAndValidate(as_of_iso)).with_outputs(ParseAndValidate.DEAD, main="good")
    )
    good, dead = results["good"], results[ParseAndValidate.DEAD]

    (
        good
        | "KeyById" >> beam.Map(key_by_review_id)
        # Duplicates are exact copies; keeping the smallest serialization is deterministic
        # regardless of the order Beam delivers elements in.
        | "Dedupe" >> beam.CombinePerKey(min)
        | "DropKey" >> beam.Values()
        | "WriteClean" >> beam.io.WriteToText(f"{out_dir}/{CLEAN_STEM}", file_name_suffix=".jsonl")
    )
    (
        dead
        | "DeadToJson" >> beam.Map(to_json)
        | "WriteDeadLetter" >> beam.io.WriteToText(f"{out_dir}/{DEAD_STEM}", file_name_suffix=".jsonl")
    )


def run(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--as_of", default=None, help="ISO time; later timestamps are 'future'. Default: now (UTC)")
    known, beam_args = ap.parse_known_args(argv)

    as_of = known.as_of or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    options = PipelineOptions(beam_args)  # no --runner given => Beam's default local runner
    with beam.Pipeline(options=options) as p:
        build(p, known.input, known.output.rstrip("/"), as_of)


if __name__ == "__main__":
    run()
