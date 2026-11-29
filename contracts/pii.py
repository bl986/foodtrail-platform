"""Heuristic PII scrubbing for free text (emails and phone numbers).

This is a regex heuristic, NOT DLP-grade. It will miss names, addresses, and
unusual number formats, and it can over-match long digit runs. It exists to show
where scrubbing sits in the pipeline and to be testable against known synthetic PII.
In production this step would use a real service (for example Cloud DLP).
"""
from __future__ import annotations

import re

# Patterns are deliberately RE2-compatible (no lookahead/lookbehind) so the exact same
# expressions run in Python and inside SQL engines such as DuckDB. Trade-off: no word-boundary
# checks, so a digit run glued to letters can match.
EMAIL_PATTERN = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+"
PHONE_PATTERN = r"\+?\d[\d\-\s().]{7,}\d"
_EMAIL = re.compile(EMAIL_PATTERN)
_PHONE = re.compile(PHONE_PATTERN)


def scrub_pii(text: str) -> tuple[str, int]:
    """Return (scrubbed_text, number_of_replacements)."""
    text, n_email = _EMAIL.subn("[EMAIL]", text)
    text, n_phone = _PHONE.subn("[PHONE]", text)
    return text, n_email + n_phone
