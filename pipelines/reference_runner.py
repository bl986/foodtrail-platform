"""Reference implementation of the review pipeline in plain Python.

Why this exists: it is the oracle. The Beam and Spark jobs must produce exactly the
same clean rows and dead-letter rows as this runner. It also lets the logic be
verified in any environment, with no Beam or Spark installed.

It is not meant to scale: it holds the deduped records in memory.

Usage:
  python -m pipelines.reference_runner --input data/raw/reviews_stream.jsonl --output out/reference
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from contracts.review_v1 import parse_ts, process_line, to_json

CLEAN_STEM = "reviews_clean"
DEAD_STEM = "reviews_dead_letter"


def run(input_path, out_dir, as_of_iso: str | None = None) -> None:
    as_of = parse_ts(as_of_iso) if as_of_iso else datetime.now(timezone.utc)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    best: dict[str, str] = {}        # review_id -> smallest serialized record (matches Beam's CombinePerKey(min))
    dead: list[str] = []
    with open(input_path, encoding="utf-8", newline="\n") as f:
        for line in f:
            tag, payload = process_line(line.rstrip("\n"), as_of)
            if tag == "good":
                key, ser = payload["review_id"], to_json(payload)
                if key not in best or ser < best[key]:
                    best[key] = ser
            else:
                dead.append(to_json(payload))

    # Same file naming as Beam's WriteToText default (single shard), so readers can glob either.
    (out / f"{CLEAN_STEM}-00000-of-00001.jsonl").write_text(
        "".join(best[k] + "\n" for k in sorted(best)), encoding="utf-8")
    (out / f"{DEAD_STEM}-00000-of-00001.jsonl").write_text(
        "".join(d + "\n" for d in dead), encoding="utf-8")


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--as_of", default=None, help="ISO time; rows after this are 'future'. Default: now (UTC)")
    a = ap.parse_args(argv)
    run(a.input, a.output, a.as_of)
    print(f"reference run written to {a.output}")


if __name__ == "__main__":
    main()
