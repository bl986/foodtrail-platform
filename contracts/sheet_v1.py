"""Cleaning rules for the spreadsheet export (reviews_sheet.csv), engine-agnostic.

Same idea as review_v1.py: pure functions with no Beam or Spark imports, so the
batch path in either engine applies identical rules.

Known assumption (documented in docs/DATA_CONTRACT.md): slash dates are MM/DD/YYYY.
Real exports can be ambiguous; here the generator always uses US order.
"""
from __future__ import annotations

import re
from datetime import datetime

_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%d %b %Y", "%B %d, %Y")
_OUT_OF = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*/\s*(5|10)\s*$")
_PLAIN = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*$")


def parse_sheet_date(value: str) -> str | None:
    """Return an ISO date (YYYY-MM-DD) or None if no known format matches."""
    value = (value or "").strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def parse_sheet_rating(value: str) -> float | None:
    """Normalize '4', '4.5/5', '9/10', '★★★★½' to a 1-5 float. Blank or junk -> None."""
    value = (value or "").strip()
    if not value:
        return None
    if value.startswith("★"):
        return value.count("★") + (0.5 if value.endswith("½") else 0.0)
    m = _OUT_OF.match(value)
    if m:
        num, scale = float(m.group(1)), int(m.group(2))
        return num if scale == 5 else num / 2
    m = _PLAIN.match(value)
    return float(m.group(1)) if m else None


def fix_mojibake(text: str) -> str:
    """Undo UTF-8 text that was wrongly decoded as Latin-1 (e.g. 'â\\x80\\x94' -> '—').

    Text that is already correct is returned unchanged.
    """
    try:
        return text.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        return text
