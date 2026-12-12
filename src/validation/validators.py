"""Data quality validation and quarantine engine for members and redemptions."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

from src.ingest.readers import RawMemberRecord, RawRedemptionEnvelope
from src.utils.config import CountryInfo, load_country_mapping
from src.validation.date_parser import clean_raw_string, parse_date_strict


ALLOWED_TIERS = {"SLV", "GLD", "PLT"}
ALLOWED_ACTIVE_FLAGS = {"A", "I"}
ALLOWED_ACCOUNT_TYPES = {"I", "C"}
ALLOWED_REDEMPTION_STATUSES = {"COMPLETED", "PENDING", "FAILED", "CANCELLED"}

FLAT_FILE_MAIN_DATE_FORMATS = ("%Y%m%d",)
FLAT_FILE_DOB_FORMATS = ("%m%d%Y",)
PARTNER_CSV_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%Y%m%d", "%m%d%Y")


@dataclass(frozen=True)
class ValidatedMember:
    """Clean, typed Silver member staging record with derived columns."""

    member_id: str
    member_name: str
    enrollment_date: date
    last_flight_date: date | None
    tier_code: str | None
    agent_name: str | None
    state: str | None
    country_raw: str | None
    country_code: str | None
    country_name: str | None
    target_table: str | None
    post_code: int | None
    dob: date | None
    age: int | None
    stale_member: bool
    is_active: str | None
    account_type: str | None
    feed_date: date
    source_file: str


@dataclass(frozen=True)
class ValidatedRedemption:
    """Flattened, validated Silver redemption transaction."""

    txn_id: str
    member_id: str
    feed_date: date
    txn_date: date
    partner: str
    miles_redeemed: int
    status: str
    source_file: str


@dataclass(frozen=True)
class QuarantineRecord:
    """Rejected record captured with explicit rule metadata."""

    quarantine_id: str
    source_feed: str
    record_key: str | None
    rule_code: str
    error_reason: str
    raw_record: str
    source_file: str
    feed_date: str
    quarantined_at: str


@dataclass
class MemberValidationBatchResult:
    """Result container for member profile validation."""

    valid_records: list[ValidatedMember] = field(default_factory=list)
    quarantined_records: list[QuarantineRecord] = field(default_factory=list)
    alerts: list[str] = field(default_factory=list)


@dataclass
class RedemptionValidationBatchResult:
    """Result container for redemption JSON validation."""

    valid_records: list[ValidatedRedemption] = field(default_factory=list)
    quarantined_records: list[QuarantineRecord] = field(default_factory=list)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _compute_age(dob: date | None, ref_date: date) -> int | None:
    if dob is None:
        return None
    years = ref_date.year - dob.year
    if (ref_date.month, ref_date.day) < (dob.month, dob.day):
        years -= 1
    return years


def _quarantine(
    source_feed: str,
    record_key: str | None,
    rule_code: str,
    error_reason: str,
    raw_record: str,
    source_file: str,
    feed_date: str,
) -> QuarantineRecord:
    return QuarantineRecord(
        quarantine_id=str(uuid.uuid4()),
        source_feed=source_feed,
        record_key=record_key,
        rule_code=rule_code,
        error_reason=error_reason,
        raw_record=raw_record,
        source_file=source_file,
        feed_date=feed_date,
        quarantined_at=_now_iso(),
    )


def validate_member_batch(
    records: list[RawMemberRecord],
    country_map: dict[str, CountryInfo] | None = None,
    require_country: bool = True,
) -> MemberValidationBatchResult:
    """Validate Bronze member records, catching sample ETL & schema-drift issues.

    Checks enforced:
    1. Structural integrity (record type, column count, unknown extra columns)
    2. Mandatory fields: Member_Name, Member_Id, Enrollment_Date (+ Country for routing)
    3. Primary business key uniqueness on Member_Id within batch
    4. Field lengths & allowed domain values (Tier_Code, Is_Active, Account_Type)
    5. Strict date parsing (catches '2021-13-13', stripped zeros '3051985', ambiguous '1052022')
    6. Chronological & range checks (DOB age 0..120, Last_Flight_Date >= Enrollment_Date)
    7. Country normalization via canonical mapping
    8. Batch drift alert for silent Agent_Name drops (observed in assessment staging table)
    """
    countries = country_map or load_country_mapping()
    result = MemberValidationBatchResult()
    seen_member_ids: set[str] = set()
    agent_populated_count = 0

    for rec in records:
        member_id = clean_raw_string(rec.member_id)
        member_name = clean_raw_string(rec.member_name)

        if rec.structural_error:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "STRUCTURAL_ERROR",
                    rec.structural_error,
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        if rec.extra_columns:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "SCHEMA_DRIFT_EXTRA_COLUMNS",
                    f"Unexpected columns detected: {sorted(rec.extra_columns.keys())}",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        # Mandatory fields
        missing = []
        if not member_name:
            missing.append("Member_Name")
        if not member_id:
            missing.append("Member_Id")
        if not clean_raw_string(rec.enrollment_date):
            missing.append("Enrollment_Date")
        if require_country and not clean_raw_string(rec.country):
            missing.append("Country")

        if missing:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "MISSING_MANDATORY_FIELD",
                    f"Missing mandatory field(s): {', '.join(missing)}",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        assert member_id is not None and member_name is not None

        # Key uniqueness on Member_Id (corrects spec bug marking Member_Name as Key=Y)
        if member_id in seen_member_ids:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "DUPLICATE_MEMBER_ID",
                    f"Duplicate Member_Id '{member_id}' within batch",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        # Field length checks
        if len(member_id) > 18 or len(member_name) > 255:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "FIELD_LENGTH_EXCEEDED",
                    "Member_Id (>18) or Member_Name (>255) exceeds spec length",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        # Feed date parsing
        feed_dt_res = parse_date_strict(rec.feed_date, ("%Y-%m-%d", "%Y%m%d"), "feed_date")
        if feed_dt_res.error_code or feed_dt_res.value is None:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    feed_dt_res.error_code or "INVALID_FEED_DATE",
                    feed_dt_res.error_detail or "Missing feed_date",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue
        feed_dt = feed_dt_res.value

        # Per-source date parsing
        main_fmts = (
            FLAT_FILE_MAIN_DATE_FORMATS
            if rec.source_format == "flat_file_pipe"
            else PARTNER_CSV_DATE_FORMATS
        )
        dob_fmts = (
            FLAT_FILE_DOB_FORMATS
            if rec.source_format == "flat_file_pipe"
            else PARTNER_CSV_DATE_FORMATS
        )

        enroll_res = parse_date_strict(rec.enrollment_date, main_fmts, "Enrollment_Date")
        if enroll_res.error_code or enroll_res.value is None:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    enroll_res.error_code or "INVALID_ENROLLMENT_DATE",
                    enroll_res.error_detail or "Enrollment_Date is required",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        flight_res = parse_date_strict(rec.last_flight_date, main_fmts, "Last_Flight_Date")
        if flight_res.error_code:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    flight_res.error_code,
                    flight_res.error_detail or "Invalid Last_Flight_Date",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        dob_res = parse_date_strict(rec.dob, dob_fmts, "DOB")
        if dob_res.error_code:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    dob_res.error_code,
                    dob_res.error_detail or "Invalid DOB",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        # Chronological & range validations
        if enroll_res.value > feed_dt:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "FUTURE_ENROLLMENT_DATE",
                    f"Enrollment_Date {enroll_res.value} is after feed_date {feed_dt}",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        if flight_res.value and flight_res.value < enroll_res.value:
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "FLIGHT_BEFORE_ENROLLMENT",
                    f"Last_Flight_Date {flight_res.value} precedes Enrollment_Date {enroll_res.value}",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        age = _compute_age(dob_res.value, feed_dt)
        if age is not None and (age < 0 or age > 120):
            result.quarantined_records.append(
                _quarantine(
                    "member_profile",
                    member_id,
                    "INVALID_DOB_RANGE",
                    f"Computed age {age} from DOB {dob_res.value} is outside [0, 120]",
                    rec.raw_record,
                    rec.source_file,
                    rec.feed_date,
                )
            )
            continue

        # Domain / Enum validations
        tier_code = clean_raw_string(rec.tier_code)
        if tier_code:
            tier_code = tier_code.upper()
            if tier_code not in ALLOWED_TIERS:
                result.quarantined_records.append(
                    _quarantine(
                        "member_profile",
                        member_id,
                        "INVALID_TIER_CODE",
                        f"Tier_Code '{tier_code}' not in {sorted(ALLOWED_TIERS)}",
                        rec.raw_record,
                        rec.source_file,
                        rec.feed_date,
                    )
                )
                continue

        is_active = clean_raw_string(rec.is_active)
        if is_active:
            is_active = is_active.upper()
            if is_active not in ALLOWED_ACTIVE_FLAGS:
                result.quarantined_records.append(
                    _quarantine(
                        "member_profile",
                        member_id,
                        "INVALID_ACTIVE_FLAG",
                        f"Is_Active '{is_active}' not in {sorted(ALLOWED_ACTIVE_FLAGS)}",
                        rec.raw_record,
                        rec.source_file,
                        rec.feed_date,
                    )
                )
                continue

        account_type = clean_raw_string(rec.account_type)
        if account_type:
            account_type = account_type.upper()
            if account_type not in ALLOWED_ACCOUNT_TYPES:
                result.quarantined_records.append(
                    _quarantine(
                        "member_profile",
                        member_id,
                        "INVALID_ACCOUNT_TYPE",
                        f"Account_Type '{account_type}' not in {sorted(ALLOWED_ACCOUNT_TYPES)}",
                        rec.raw_record,
                        rec.source_file,
                        rec.feed_date,
                    )
                )
                continue

        # Optional Post_Code integer check
        post_code_str = clean_raw_string(rec.post_code)
        post_code_int: int | None = None
        if post_code_str is not None:
            if not post_code_str.isdigit() or len(post_code_str) > 5:
                result.quarantined_records.append(
                    _quarantine(
                        "member_profile",
                        member_id,
                        "INVALID_POST_CODE",
                        f"Post_Code '{post_code_str}' must be a <=5-digit integer",
                        rec.raw_record,
                        rec.source_file,
                        rec.feed_date,
                    )
                )
                continue
            post_code_int = int(post_code_str)

        # Country normalization
        country_raw = clean_raw_string(rec.country)
        country_info: CountryInfo | None = None
        if country_raw is not None:
            country_info = countries.get(country_raw.upper())
            if country_info is None:
                result.quarantined_records.append(
                    _quarantine(
                        "member_profile",
                        member_id,
                        "UNKNOWN_COUNTRY_CODE",
                        f"Country '{country_raw}' is not registered in country_mapping.json",
                        rec.raw_record,
                        rec.source_file,
                        rec.feed_date,
                    )
                )
                continue

        # Derived Stale_Member flag: days since Last_Flight_Date > 90
        stale_member = (
            (feed_dt - flight_res.value).days > 90
            if flight_res.value is not None
            else True
        )

        agent_name = clean_raw_string(rec.agent_name)
        if agent_name:
            agent_populated_count += 1

        seen_member_ids.add(member_id)
        result.valid_records.append(
            ValidatedMember(
                member_id=member_id,
                member_name=member_name,
                enrollment_date=enroll_res.value,
                last_flight_date=flight_res.value,
                tier_code=tier_code,
                agent_name=agent_name,
                state=clean_raw_string(rec.state),
                country_raw=country_raw,
                country_code=country_info.iso3 if country_info else None,
                country_name=country_info.country_name if country_info else None,
                target_table=country_info.target_table if country_info else None,
                post_code=post_code_int,
                dob=dob_res.value,
                age=age,
                stale_member=stale_member,
                is_active=is_active,
                account_type=account_type,
                feed_date=feed_dt,
                source_file=rec.source_file,
            )
        )

    # Batch completeness drift check (catches silent Agent_Name loss seen in PDF)
    if result.valid_records and agent_populated_count == 0:
        result.alerts.append(
            "DATA_COMPLETENESS_ALERT: Agent_Name is NULL across 100% of valid records"
        )

    return result


def validate_redemption_batch(
    envelopes: list[RawRedemptionEnvelope],
) -> RedemptionValidationBatchResult:
    """Flatten and validate Bronze JSON redemption payloads."""
    result = RedemptionValidationBatchResult()
    seen_txn_ids: set[str] = set()

    for env in envelopes:
        if env.parse_error or env.parsed_payload is None:
            result.quarantined_records.append(
                _quarantine(
                    "redemption_json",
                    None,
                    "MALFORMED_JSON_PAYLOAD",
                    env.parse_error or "Empty JSON payload",
                    env.raw_payload,
                    env.source_file,
                    env.feed_date_fallback,
                )
            )
            continue

        payload = env.parsed_payload
        member_id = clean_raw_string(payload.get("member_id"))
        feed_date_raw = clean_raw_string(payload.get("feed_date")) or env.feed_date_fallback
        redemptions = payload.get("redemptions")

        if not member_id or not isinstance(redemptions, list):
            result.quarantined_records.append(
                _quarantine(
                    "redemption_json",
                    member_id,
                    "MISSING_MANDATORY_ROOT_FIELD",
                    "Redemption payload requires non-empty 'member_id' and list 'redemptions'",
                    env.raw_payload,
                    env.source_file,
                    feed_date_raw,
                )
            )
            continue

        feed_dt_res = parse_date_strict(feed_date_raw, ("%Y%m%d", "%Y-%m-%d"), "feed_date")
        if feed_dt_res.error_code or feed_dt_res.value is None:
            result.quarantined_records.append(
                _quarantine(
                    "redemption_json",
                    member_id,
                    feed_dt_res.error_code or "INVALID_FEED_DATE",
                    feed_dt_res.error_detail or "Invalid feed_date",
                    env.raw_payload,
                    env.source_file,
                    feed_date_raw,
                )
            )
            continue
        feed_dt = feed_dt_res.value

        for item in redemptions:
            item_raw = str(item)
            if not isinstance(item, dict):
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        member_id,
                        "INVALID_REDEMPTION_ITEM",
                        "Redemption array entry must be a JSON object",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            txn_id = clean_raw_string(item.get("txn_id"))
            partner = clean_raw_string(item.get("partner"))
            status = clean_raw_string(item.get("status"))
            miles_raw = item.get("miles_redeemed")
            txn_date_raw = clean_raw_string(item.get("txn_date"))

            if not txn_id or not partner or not status or miles_raw is None or not txn_date_raw:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id or member_id,
                        "MISSING_MANDATORY_FIELD",
                        "Redemption item missing required txn_id/txn_date/partner/miles_redeemed/status",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            if txn_id in seen_txn_ids:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id,
                        "DUPLICATE_TXN_ID",
                        f"Duplicate txn_id '{txn_id}' within batch",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            txn_dt_res = parse_date_strict(txn_date_raw, ("%Y%m%d", "%Y-%m-%d"), "txn_date")
            if txn_dt_res.error_code or txn_dt_res.value is None:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id,
                        txn_dt_res.error_code or "INVALID_TXN_DATE",
                        txn_dt_res.error_detail or "Invalid txn_date",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            if txn_dt_res.value > feed_dt:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id,
                        "FUTURE_TXN_DATE",
                        f"txn_date {txn_dt_res.value} is after feed_date {feed_dt}",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            try:
                miles = int(miles_raw)
            except (TypeError, ValueError):
                miles = -1
            if miles <= 0:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id,
                        "INVALID_MILES_REDEEMED",
                        f"miles_redeemed must be positive integer, got '{miles_raw}'",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            status_upper = status.upper()
            if status_upper not in ALLOWED_REDEMPTION_STATUSES:
                result.quarantined_records.append(
                    _quarantine(
                        "redemption_json",
                        txn_id,
                        "INVALID_REDEMPTION_STATUS",
                        f"status '{status_upper}' not in {sorted(ALLOWED_REDEMPTION_STATUSES)}",
                        item_raw,
                        env.source_file,
                        feed_date_raw,
                    )
                )
                continue

            seen_txn_ids.add(txn_id)
            result.valid_records.append(
                ValidatedRedemption(
                    txn_id=txn_id,
                    member_id=member_id,
                    feed_date=feed_dt,
                    txn_date=txn_dt_res.value,
                    partner=partner,
                    miles_redeemed=miles,
                    status=status_upper,
                    source_file=env.source_file,
                )
            )

    return result
