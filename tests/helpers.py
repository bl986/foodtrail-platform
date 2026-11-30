"""Shared test fixture: generate small synthetic data once and run the reference pipeline on it."""
import os
import tempfile
import unittest
from pathlib import Path

from generator.generate import main as generate
from pipelines import reference_runner

AS_OF = "2026-07-01T00:00:00Z"
GEN_ARGS = ["--seed", "42", "--stream-reviews", "3000", "--sheet-reviews", "100", "--recipes", "100"]


class ReferenceBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        root = Path(cls._tmp.name)
        cls.ledger = generate(["--out", str(root / "data")] + GEN_ARGS)
        cls.input = root / "data" / "raw" / "reviews_stream.jsonl"
        cls.ref_out = root / "ref"
        reference_runner.run(cls.input, cls.ref_out, AS_OF)
        cls.root = root

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()


def require_engine(name: str, available: bool) -> None:
    """CI sets REQUIRE_ENGINES=<engine>. If that engine is missing, fail loudly at import time
    instead of letting its tests skip, because a skipped test looks green."""
    required = [e.strip() for e in os.environ.get("REQUIRE_ENGINES", "").split(",") if e.strip()]
    if name in required and not available:
        raise ImportError(f"engine '{name}' is required (REQUIRE_ENGINES) but is not available")
