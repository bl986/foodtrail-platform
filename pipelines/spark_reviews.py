"""PySpark (local mode) batch pipeline for review events.

    textFile ─► mapPartitions(process_line) ─┬─ good ─► DataFrame ─► groupBy(review_id).min ─► write clean
                                             └─ dead ─► DataFrame ───────────────────────────► write dead-letter

How this differs from the Beam version (the comparison this project is about):
  * Beam wires `process_line` into a ParDo with tagged outputs; Spark runs it inside
    mapPartitions on an RDD, then switches to the DataFrame API for the dedupe.
  * Dedupe is a keyed combine in Beam (CombinePerKey(min)) and a groupBy aggregate in Spark.
  * Spark writes a directory of part files per output; Beam writes sharded files.

Honest limitation: the per-line rules run as plain Python inside Spark (the "Python UDF"
pattern), not as Spark-native column expressions. That keeps all engines on identical rules, but
it is slower than native Spark at scale. A native rewrite is a possible later step.

Usage (needs Java 17+ and `pip install -r requirements-spark.txt`):
  python -m pipelines.spark_reviews --input data/raw/reviews_stream.jsonl \\
      --output out/spark --as_of 2026-07-01T00:00:00Z
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from contracts.review_v1 import parse_ts, process_line, to_json

CLEAN_STEM = "reviews_clean"
DEAD_STEM = "reviews_dead_letter"
REPO_ROOT = str(Path(__file__).resolve().parents[1])

KEYED_SCHEMA = T.StructType([
    T.StructField("review_id", T.StringType(), False),
    T.StructField("row", T.StringType(), False),
])
LINE_SCHEMA = T.StructType([T.StructField("value", T.StringType(), False)])


def _prepare_env() -> None:
    """Spark's Python workers are separate processes. They must use this interpreter and be able
    to import `contracts` (otherwise: ModuleNotFoundError or a Python version mismatch error)."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = REPO_ROOT + os.pathsep + os.environ.get("PYTHONPATH", "")


def _process_partition(lines, as_of_iso):
    as_of = parse_ts(as_of_iso)
    for line in lines:
        yield process_line(line, as_of)


def _is_good(t):
    return t[0] == "good"


def _is_dead(t):
    return t[0] == "dead"


def _key_row(t):
    row = t[1]
    return str(row["review_id"]), to_json(row)


def _dead_json(t):
    return (to_json(t[1]),)


def run(input_path, out_dir, as_of_iso: str | None = None) -> None:
    _prepare_env()
    as_of_iso = as_of_iso or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    src = str(Path(input_path).resolve())
    out = Path(out_dir).resolve()

    spark = (
        SparkSession.builder.appName("foodtrail-reviews")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        # Avoids hostname-resolution problems in containers, WSL and Codespaces.
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    try:
        processed = (
            spark.sparkContext.textFile(src)
            .mapPartitions(lambda it: _process_partition(it, as_of_iso))
            .cache()
        )

        good_df = spark.createDataFrame(processed.filter(_is_good).map(_key_row), KEYED_SCHEMA)
        # Duplicates are exact copies; the smallest serialization is deterministic and equals
        # Beam's CombinePerKey(min) and the reference runner's rule (byte order == code point order).
        clean = good_df.groupBy("review_id").agg(F.min("row").alias("value")).select("value")
        clean.coalesce(1).write.mode("overwrite").text(str(out / CLEAN_STEM))

        dead_df = spark.createDataFrame(processed.filter(_is_dead).map(_dead_json), LINE_SCHEMA)
        dead_df.coalesce(1).write.mode("overwrite").text(str(out / DEAD_STEM))
    finally:
        spark.stop()


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--as_of", default=None, help="ISO time; later timestamps are 'future'. Default: now (UTC)")
    a = ap.parse_args(argv)
    run(a.input, a.output, a.as_of)
    print(f"spark run written to {a.output}")


if __name__ == "__main__":
    main()
