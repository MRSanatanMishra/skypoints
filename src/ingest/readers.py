"""Bronze ingestion readers for flat files, partner CSVs, and JSON feeds."""

from __future__ import annotations

import csv
import json
import re
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from src.utils.config import load_country_mapping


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


def _infer_country_from_filename(path: Path, country_codes: set[str]) -> str | None:
    """Infer country code from filename stem (e.g., USA.csv -> USA, AUS.xlsx -> AUS)."""
    for token in re.split(r"[_\-\s]+", path.stem.strip()):
        upper = token.upper()
        if upper in country_codes:
            return upper
    return None


def _build_partner_record(
    row: dict[Any, Any],
    path: Path,
    feed_date: str,
    row_number: int,
    record_type: str,
    source_format: str,
    inferred_country: str | None,
    scope_id_by_country: bool,
) -> RawMemberRecord:
    """Normalize a partner CSV/XLSX row into a lossless Bronze RawMemberRecord."""
    canonical: dict[str, str | None] = {}
    extra: dict[str, Any] = {}
    for raw_col, raw_val in row.items():
        if raw_col is None:
            extra["_extra_overflow"] = raw_val
            continue
        norm_key = PARTNER_CSV_ALIASES.get(str(raw_col).strip().lower())
        cleaned_val = str(raw_val).strip() if raw_val is not None else None
        if norm_key:
            canonical[norm_key] = cleaned_val
        else:
            extra[str(raw_col)] = raw_val

    # Infer country from filename when the Country column is omitted (e.g., USA.csv, AUS.xlsx)
    if not canonical.get("country") and inferred_country:
        canonical["country"] = inferred_country
        if scope_id_by_country and canonical.get("member_id"):
            raw_id = canonical["member_id"]
            assert raw_id is not None
            prefix = f"{inferred_country}-"
            if not raw_id.upper().startswith(prefix):
                canonical["member_id"] = f"{prefix}{raw_id}"

    return RawMemberRecord(
        record_type=record_type,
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
        source_format=source_format,
        source_file=path.name,
        feed_date=feed_date,
        row_number=row_number,
        raw_record=json.dumps(row, ensure_ascii=False),
        extra_columns=extra,
    )


def read_partner_csv(
    path: Path,
    feed_date: str,
    scope_id_by_country: bool = True,
) -> list[RawMemberRecord]:
    """Read schema-drifted partner CSV feeds using alias & filename-country normalization."""
    country_codes = set(load_country_mapping().keys())
    inferred_country = _infer_country_from_filename(path, country_codes)
    records: list[RawMemberRecord] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            return records

        for idx, row in enumerate(reader, start=2):
            records.append(
                _build_partner_record(
                    row=row,
                    path=path,
                    feed_date=feed_date,
                    row_number=idx,
                    record_type="CSV",
                    source_format="partner_csv",
                    inferred_country=inferred_country,
                    scope_id_by_country=scope_id_by_country,
                )
            )
    return records


def _col_letters_to_index(cell_ref: str) -> int:
    """Convert an Excel cell reference like 'C2' or 'AA5' to a 0-based column index."""
    idx = 0
    for ch in cell_ref:
        if ch.isalpha():
            idx = idx * 26 + (ord(ch.upper()) - ord("A") + 1)
        else:
            break
    return max(idx - 1, 0)


def read_partner_xlsx(
    path: Path,
    feed_date: str,
    scope_id_by_country: bool = True,
) -> list[RawMemberRecord]:
    """Read partner .xlsx workbooks via stdlib zipfile + XML (zero external deps)."""
    country_codes = set(load_country_mapping().keys())
    inferred_country = _infer_country_from_filename(path, country_codes)
    ns = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}

    try:
        with zipfile.ZipFile(path, "r") as zf:
            shared_strings: list[str] = []
            if "xl/sharedStrings.xml" in zf.namelist():
                ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
                for si in ss_root.findall("main:si", ns):
                    text_parts = [t.text or "" for t in si.findall(".//main:t", ns)]
                    shared_strings.append("".join(text_parts))

            sheet_names = sorted(
                name
                for name in zf.namelist()
                if name.startswith("xl/worksheets/sheet") and name.endswith(".xml")
            )
            if not sheet_names:
                return []

            sheet_root = ET.fromstring(zf.read(sheet_names[0]))
            parsed_rows: list[list[str | None]] = []
            for row_el in sheet_root.findall(".//main:sheetData/main:row", ns):
                row_vals: dict[int, str | None] = {}
                max_col = -1
                for cell in row_el.findall("main:c", ns):
                    ref = cell.attrib.get("r", "")
                    col_idx = _col_letters_to_index(ref) if ref else (max_col + 1)
                    max_col = max(max_col, col_idx)
                    cell_type = cell.attrib.get("t")

                    if cell_type == "inlineStr":
                        parts = [t.text or "" for t in cell.findall(".//main:is//main:t", ns)]
                        val: str | None = "".join(parts)
                    else:
                        v_el = cell.find("main:v", ns)
                        raw_v = v_el.text if v_el is not None else None
                        if raw_v is not None and cell_type == "s":
                            val = shared_strings[int(raw_v)]
                        else:
                            val = raw_v
                    row_vals[col_idx] = val

                if max_col >= 0:
                    parsed_rows.append([row_vals.get(i) for i in range(max_col + 1)])
    except (zipfile.BadZipFile, ET.ParseError, KeyError, ValueError) as exc:
        return [
            RawMemberRecord(
                record_type="XLSX",
                member_name=None,
                member_id=None,
                enrollment_date=None,
                last_flight_date=None,
                tier_code=None,
                agent_name=None,
                state=None,
                country=inferred_country,
                post_code=None,
                dob=None,
                is_active=None,
                account_type=None,
                source_format="partner_xlsx",
                source_file=path.name,
                feed_date=feed_date,
                row_number=1,
                raw_record=str(path),
                structural_error=f"MALFORMED_XLSX: {exc}",
            )
        ]

    if len(parsed_rows) < 2:
        return []

    headers = [str(h).strip() if h is not None else f"col_{i}" for i, h in enumerate(parsed_rows[0])]
    records: list[RawMemberRecord] = []
    for row_num, values in enumerate(parsed_rows[1:], start=2):
        if not any(v is not None and str(v).strip() != "" for v in values):
            continue
        padded = list(values) + [None] * max(0, len(headers) - len(values))
        row_dict = dict(zip(headers, padded))
        records.append(
            _build_partner_record(
                row=row_dict,
                path=path,
                feed_date=feed_date,
                row_number=row_num,
                record_type="XLSX",
                source_format="partner_xlsx",
                inferred_country=inferred_country,
                scope_id_by_country=scope_id_by_country,
            )
        )
    return records


def read_member_file(
    path: Path,
    feed_date: str,
    scope_id_by_country: bool = True,
) -> list[RawMemberRecord]:
    """Dispatch flat file (.txt), partner CSV (.csv), or Excel (.xlsx) reader."""
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return read_partner_csv(path, feed_date, scope_id_by_country=scope_id_by_country)
    if suffix == ".xlsx":
        return read_partner_xlsx(path, feed_date, scope_id_by_country=scope_id_by_country)
    return read_member_flat_file(path, feed_date)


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
