"""Data contract for review events (v1), engine-agnostic.

Pure Python, no Beam or Spark imports, so the exact same functions can be
called from a Beam DoFn, a Spark UDF, or a unit test. That is deliberate:
the "same job in two engines" comparison only means something if both
engines apply identical business rules.

Two schema versions arrive from the app:
  v1: place, rating, event_time (ISO-8601 string)
  v2: restaurant, stars, ts (epoch seconds)   <- schema drift
`normalize_review` maps v2 onto v1 field names.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from .pii import scrub_pii

REQUIRED_FIELDS = ("review_id", "event_time", "place", "rating", "text")
RATING_MIN, RATING_MAX = 1, 5


def parse_ts(value) -> datetime | None:
    """Parse an ISO-8601 string (with optional trailing Z). Returns None if unparseable."""
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def normalize_review(raw: dict) -> dict:
    """Map schema v2 field names onto v1. Never raises on odd input."""
    rec = dict(raw)
    if "restaurant" in rec and "place" not in rec:
        rec["place"] = rec.pop("restaurant")
    if "stars" in rec and "rating" not in rec:
        rec["rating"] = rec.pop("stars")
    if "ts" in rec and "event_time" not in rec:
        ts = rec.pop("ts")
        if isinstance(ts, (int, float)) and not isinstance(ts, bool):
            rec["event_time"] = (
                datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            )
        else:
            rec["event_time"] = None
    return rec


def validate_review(rec: dict, as_of: datetime) -> list[str]:
    """Return a list of error codes. An empty list means the record is valid.

    Codes: missing:<field>, rating_type, rating_range, empty_text,
           bad_timestamp, future_timestamp
    """
    errors: list[str] = []
    for field in REQUIRED_FIELDS:
        if rec.get(field) is None:
            errors.append(f"missing:{field}")

    rating = rec.get("rating")
    if rating is not None:
        if isinstance(rating, bool) or not isinstance(rating, (int, float)):
            errors.append("rating_type")
        elif not (RATING_MIN <= rating <= RATING_MAX):
            errors.append("rating_range")

    text = rec.get("text")
    if text is not None and (not isinstance(text, str) or not text.strip()):
        errors.append("empty_text")

    if rec.get("event_time") is not None:
        ts = parse_ts(rec["event_time"])
        if ts is None:
            errors.append("bad_timestamp")
        elif ts > as_of:
            errors.append("future_timestamp")
    return errors


def to_clean(rec: dict) -> dict:
    """Turn a validated, normalized record into the clean output row."""
    out = dict(rec)
    out["source_schema_version"] = out.pop("schema_version", 1)
    out["text"], n_pii = scrub_pii(out["text"])
    out["pii_scrubbed"] = n_pii > 0
    return out


def process_line(line: str, as_of: datetime) -> tuple[str, dict]:
    """Full per-line logic shared by every engine.

    Returns ("good", clean_row) or ("dead", {"raw": line, "errors": [codes]}).
    Nothing is ever dropped silently: every input line ends up in exactly one of the two.
    """
    if not line.strip():
        return "dead", {"raw": line, "errors": ["empty_line"]}
    try:
        raw = json.loads(line)
    except json.JSONDecodeError:
        return "dead", {"raw": line, "errors": ["malformed_json"]}
    if not isinstance(raw, dict):
        return "dead", {"raw": line, "errors": ["not_an_object"]}
    rec = normalize_review(raw)
    errors = validate_review(rec, as_of)
    if errors:
        return "dead", {"raw": line, "errors": errors}
    return "good", to_clean(rec)


def to_json(obj) -> str:
    """Canonical serialization used by every engine, so outputs compare byte-for-byte."""
    return json.dumps(obj, sort_keys=True, ensure_ascii=False)
