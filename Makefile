.PHONY: data data-big test clean ref-run beam-run spark-run duckdb-run all-engines

data:        ## small dataset for development
	python3 -m generator.generate --out data --seed 42

data-big:    ## benchmark-scale dataset for the Spark job (~250 MB, ~20 s)
	python3 -m generator.generate --out data-big --seed 1 --stream-reviews 200000 --sheet-reviews 50000 --recipes 300000

test:
	python3 -m unittest -v

clean:
	rm -rf data data-big out

ref-run:     ## pure-Python reference pipeline
	python3 -m pipelines.reference_runner --input data/raw/reviews_stream.jsonl --output out/reference --as_of 2026-07-01T00:00:00Z
	python3 -m pipelines.report --input data/raw/reviews_stream.jsonl --out out/reference --ledger data/ground_truth/defect_ledger.json

beam-run:    ## Beam pipeline on the local DirectRunner (needs requirements-beam.txt)
	python3 -m pipelines.beam_reviews --input data/raw/reviews_stream.jsonl --output out/beam --as_of 2026-07-01T00:00:00Z
	python3 -m pipelines.report --input data/raw/reviews_stream.jsonl --out out/beam --ledger data/ground_truth/defect_ledger.json

spark-run:   ## Spark pipeline, local mode (needs requirements-spark.txt and Java 17+)
	python3 -m pipelines.spark_reviews --input data/raw/reviews_stream.jsonl --output out/spark --as_of 2026-07-01T00:00:00Z
	python3 -m pipelines.report --input data/raw/reviews_stream.jsonl --out out/spark --ledger data/ground_truth/defect_ledger.json

duckdb-run:  ## DuckDB ELT pipeline (needs requirements-duckdb.txt)
	python3 -m pipelines.duckdb_elt --input data/raw/reviews_stream.jsonl --output out/duckdb --as_of 2026-07-01T00:00:00Z
	python3 -m pipelines.report --input data/raw/reviews_stream.jsonl --out out/duckdb --ledger data/ground_truth/defect_ledger.json

all-engines: data   ## every engine: run, time, check against the ledger, then one summary table
	for e in reference duckdb beam spark; do python3 -m pipelines.run --engine $$e --input data/raw/reviews_stream.jsonl --out out/$$e --ledger data/ground_truth/defect_ledger.json || exit 1; done
	python3 -m pipelines.summarize out
