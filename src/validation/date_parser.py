"""Date parsing utilities catching ambiguous, unpadded, and invalid dates."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime


NULL_SENTINELS = {"", "NULL", "NONE", "N/A", "NA", "NAN"}


@dataclass(frozen=True)
class DateParseResult:
    """Outcome of parsing a raw string date."""

    value: date | None
    error_code: str | None = None
    error_detail: str | None = None


def clean_raw_string(value: Any) -> str | None:
    """Normalize blank and literal sentinel strings like 'NULL' to None."""
    if value is None:
        return None
    text = str(value).strip()
    if text.upper() in NULL_SENTINELS:
        return None
    return text


def parse_date_strict(
    raw_value: str | None,
    expected_formats: tuple[str, ...],
    column_name: str,
) -> DateParseResult:
    """Parse a raw date string against explicit formats without silent guessing.

    Catches data issues seen in assessment samples:
    - Literal 'NULL' / empty strings -> (None, None)
    - Unpadded/ambiguous integer-stripped dates like '3051985' or '1052022'
    - Invalid calendar dates like '2021-13-13'
    """
    cleaned = clean_raw_string(raw_value)
    if cleaned is None:
        return DateParseResult(value=None)

    # Catch digits-only strings missing leading zero (e.g., 3051985 or 1052022)
    if cleaned.isdigit() and len(cleaned) != 8:
        return DateParseResult(
            value=None,
            error_code="AMBIGUOUS_OR_UNPADDED_DATE",
            error_detail=(
                f"{column_name}='{cleaned}' has {len(cleaned)} digits; "
                "expected 8-digit zero-padded date (e.g., MMDDYYYY/YYYYMMDD)"
            ),
        )

    for fmt in expected_formats:
        try:
            parsed = datetime.strptime(cleaned, fmt).date()
            return DateParseResult(value=parsed)
        except ValueError:
            continue

    return DateParseResult(
        value=None,
        error_code="INVALID_DATE",
        error_detail=(
            f"{column_name}='{cleaned}' is not a valid calendar date "
            f"matching {expected_formats}"
        ),
    )
