"""Bronze ingestion readers for flat files, partner CSVs, and JSON feeds."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


EXPECTED_FLAT_FILE_HEADERS_10 = [
    "Member_Name",
    "Member_Id",
    "Enrollment_Date",
    "Last_Flight_Date",
    "Tier_Code",
    "Agent_Name",
    "State",
    "Country",
    "DOB",
    "Is_Active",
]

EXPECTED_FLAT_FILE_HEADERS_11 = [
    "Member_Name",
    "Member_Id",
    "Enrollment_Date",
    "Last_Flight_Date",
    "Tier_Code",
    "Agent_Name",
    "State",
    "Country",
    "Post_Code",
    "DOB",
    "Is_Active",
]

# Maps partner CSV column variants to canonical Bronze field names
PARTNER_CSV_ALIASES: dict[str, str] = {
    "id": "member_id",
    "unique id": "member_id",
    "member_id": "member_id",
    "name": "member_name",
    "member name": "member_name",
    "member_name": "member_name",
    "tiercode": "tier_code",
    "tier type": "tier_code",
    "tier_code": "tier_code",
    "enrollmentdate": "enrollment_date",
    "date of enrollment": "enrollment_date",
    "enrollment_date": "enrollment_date",
    "flightdate": "last_flight_date",
    "flight date": "last_flight_date",
    "date of flight": "last_flight_date",
    "last_flight_date": "last_flight_date",
    "dob": "dob",
    "date of birth": "dob",
    "individual or corporate": "account_type",
    "country": "country",
    "state": "state",
    "agent_name": "agent_name",
    "post_code": "post_code",
    "is_active": "is_active",
}


@dataclass
class RawMemberRecord:
    """Lossless Bronze member profile record plus ingestion metadata."""

    record_type: str
    member_name: str | None
    member_id: str | None
    enrollment_date: str | None
    last_flight_date: str | None
    tier_code: str | None
    agent_name: str | None
    state: str | None
    country: str | None
    post_code: str | None
    dob: str | None
    is_active: str | None
    account_type: str | None
    source_format: str
    source_file: str
    feed_date: str
    row_number: int
    raw_record: str
    structural_error: str | None = None
    extra_columns: dict[str, Any] = field(default_factory=dict)


@dataclass
class RawRedemptionEnvelope:
    """Lossless Bronze JSON redemption payload wrapper."""

    source_file: str
    feed_date_fallback: str
    raw_payload: str
    parsed_payload: dict[str, Any] | None
    parse_error: str | None = None


def _split_pipe_line(line: str) -> list[str]:
    """Split a |H|...| or |D|...| line, stripping only the outer pipe delimiters."""
    stripped = line.rstrip("\r\n")
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [part.strip() for part in stripped.split("|")]


def read_member_flat_file(path: Path, feed_date: str) -> list[RawMemberRecord]:
    """Read pipe-delimited |H|/|D| flat file into Bronze RawMemberRecord items."""
    records: list[RawMemberRecord] = []
    header_cols: list[str] | None = None
    lines = path.read_text(encoding="utf-8").splitlines()

    for idx, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        tokens = _split_pipe_line(line)
        rec_type = tokens[0] if tokens else ""
        payload = tokens[1:]

        if rec_type == "H":
            header_cols = payload
            continue

        if rec_type != "D":
            records.append(
                RawMemberRecord(
                    record_type=rec_type or "UNKNOWN",
                    member_name=None,
                    member_id=None,
                    enrollment_date=None,
                    last_flight_date=None,
                    tier_code=None,
                    agent_name=None,
                    state=None,
                    country=None,
                    post_code=None,
                    dob=None,
                    is_active=None,
                    account_type=None,
                    source_format="flat_file_pipe",
                    source_file=path.name,
                    feed_date=feed_date,
                    row_number=idx,
                    raw_record=line,
                    structural_error=f"INVALID_RECORD_TYPE: expected 'D', got '{rec_type}'",
                )
            )
            continue

        cols = header_cols or EXPECTED_FLAT_FILE_HEADERS_10
        if len(payload) != len(cols):
            records.append(
                RawMemberRecord(
                    record_type="D",
                    member_name=payload[0] if len(payload) > 0 else None,
                    member_id=payload[1] if len(payload) > 1 else None,
                    enrollment_date=None,
                    last_flight_date=None,
                    tier_code=None,
                    agent_name=None,
                    state=None,
                    country=None,
                    post_code=None,
                    dob=None,
                    is_active=None,
                    account_type=None,
                    source_format="flat_file_pipe",
                    source_file=path.name,
                    feed_date=feed_date,
                    row_number=idx,
                    raw_record=line,
                    structural_error=(
                        f"COLUMN_COUNT_MISMATCH: expected {len(cols)} columns, got {len(payload)}"
                    ),
                )
            )
            continue

        mapped = {col.lower(): val for col, val in zip(cols, payload)}
        records.append(
            RawMemberRecord(
                record_type="D",
                member_name=mapped.get("member_name"),
                member_id=mapped.get("member_id"),
                enrollment_date=mapped.get("enrollment_date"),
                last_flight_date=mapped.get("last_flight_date"),
                tier_code=mapped.get("tier_code"),
                agent_name=mapped.get("agent_name"),
                state=mapped.get("state"),
                country=mapped.get("country"),
                post_code=mapped.get("post_code"),
                dob=mapped.get("dob"),
                is_active=mapped.get("is_active"),
                account_type=mapped.get("account_type"),
                source_format="flat_file_pipe",
                source_file=path.name,
                feed_date=feed_date,
                row_number=idx,
                raw_record=line,
            )
        )

    return records


def read_partner_csv(path: Path, feed_date: str) -> list[RawMemberRecord]:
    """Read schema-drifted partner CSV feeds using alias normalization."""
    records: list[RawMemberRecord] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            return records

        for idx, row in enumerate(reader, start=2):
            canonical: dict[str, str | None] = {}
            extra: dict[str, Any] = {}
            for raw_col, raw_val in row.items():
                if raw_col is None:
                    extra["_extra_overflow"] = raw_val
                    continue
                norm_key = PARTNER_CSV_ALIASES.get(raw_col.strip().lower())
                if norm_key:
                    canonical[norm_key] = raw_val.strip() if raw_val is not None else None
                else:
                    extra[raw_col] = raw_val

            records.append(
                RawMemberRecord(
                    record_type="CSV",
                    member_name=canonical.get("member_name"),
                    member_id=canonical.get("member_id"),
                    enrollment_date=canonical.get("enrollment_date"),
                    last_flight_date=canonical.get("last_flight_date"),
                    tier_code=canonical.get("tier_code"),
                    agent_name=canonical.get("agent_name"),
                    state=canonical.get("state"),
                    country=canonical.get("country"),
                    post_code=canonical.get("post_code"),
                    dob=canonical.get("dob"),
                    is_active=canonical.get("is_active"),
                    account_type=canonical.get("account_type"),
                    source_format="partner_csv",
                    source_file=path.name,
                    feed_date=feed_date,
                    row_number=idx,
                    raw_record=json.dumps(row, ensure_ascii=False),
                    extra_columns=extra,
                )
            )

    return records


def read_redemption_json(path: Path, feed_date: str) -> list[RawRedemptionEnvelope]:
    """Read JSON redemption file (single document or JSON array) into Bronze envelopes."""
    raw_text = path.read_text(encoding="utf-8").strip()
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return [
            RawRedemptionEnvelope(
                source_file=path.name,
                feed_date_fallback=feed_date,
                raw_payload=raw_text,
                parsed_payload=None,
                parse_error=f"MALFORMED_JSON: {exc}",
            )
        ]

    items = parsed if isinstance(parsed, list) else [parsed]
    return [
        RawRedemptionEnvelope(
            source_file=path.name,
            feed_date_fallback=feed_date,
            raw_payload=json.dumps(item, ensure_ascii=False),
            parsed_payload=item if isinstance(item, dict) else None,
            parse_error=None if isinstance(item, dict) else "INVALID_JSON_OBJECT",
        )
        for item in items
    ]
