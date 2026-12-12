"""Silver-to-Gold member transformations: staging, country split, and latest-wins."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from typing import Iterable

from src.validation.validators import ValidatedMember


@dataclass
class MemberCountryMove:
    """Audit record emitted whenever a member changes country."""

    member_id: str
    previous_country: str
    previous_table: str
    new_country: str
    new_table: str
    effective_feed_date: str
    recorded_at: str


@dataclass
class CountrySplitApplyResult:
    """Summary of applying a staging batch to canonical & per-country targets."""

    staging_dedup_count: int
    inserted_count: int
    updated_count: int
    skipped_stale_feed_count: int
    country_moves: list[MemberCountryMove]
    country_table_counts: dict[str, int]


def _member_sort_key(rec: ValidatedMember) -> tuple[date, date, date]:
    """Ordering key for 'latest record wins' resolution."""
    return (
        rec.feed_date,
        rec.last_flight_date or date.min,
        rec.enrollment_date,
    )


def deduplicate_staging_members(
    records: Iterable[ValidatedMember],
) -> list[ValidatedMember]:
    """Keep only the latest valid record per member_id within a staging batch."""
    latest_by_id: dict[str, ValidatedMember] = {}
    for rec in records:
        existing = latest_by_id.get(rec.member_id)
        if existing is None or _member_sort_key(rec) >= _member_sort_key(existing):
            latest_by_id[rec.member_id] = rec
    return list(latest_by_id.values())


def _to_gold_row(rec: ValidatedMember, updated_at: str) -> dict:
    return {
        "member_id": rec.member_id,
        "member_name": rec.member_name,
        "enrollment_date": rec.enrollment_date.isoformat(),
        "last_flight_date": rec.last_flight_date.isoformat() if rec.last_flight_date else None,
        "tier_code": rec.tier_code,
        "agent_name": rec.agent_name,
        "state": rec.state,
        "country_code": rec.country_code,
        "country_name": rec.country_name,
        "target_table": rec.target_table,
        "post_code": rec.post_code,
        "dob": rec.dob.isoformat() if rec.dob else None,
        "age": rec.age,
        "stale_member": rec.stale_member,
        "is_active": rec.is_active,
        "account_type": rec.account_type,
        "last_feed_date": rec.feed_date.isoformat(),
        "updated_at": updated_at,
    }


def apply_country_split_latest_wins(
    staging_records: Iterable[ValidatedMember],
    dim_members_current: dict[str, dict],
    country_tables: dict[str, dict[str, dict]],
    move_history: list[dict] | None = None,
) -> CountrySplitApplyResult:
    """Split staged members into per-country tables using 'latest record wins'.

    Design for country moves:
      1. Compare incoming feed_date against existing dim_members_current[member_id].
         If incoming feed_date < existing last_feed_date, skip (guards against
         late-arriving older feeds overwriting newer state).
      2. If the member moved countries (old target_table != new target_table):
         - Delete the member's stale row from the old Table_<Country> so a
           member never exists as active in two country tables simultaneously.
         - Append an immutable move record to move_history for full auditability.
      3. Upsert the member into both dim_members_current and the new Table_<Country>.
    """
    deduped = deduplicate_staging_members(staging_records)
    now_iso = datetime.now(timezone.utc).isoformat()

    inserted = 0
    updated = 0
    skipped = 0
    moves: list[MemberCountryMove] = []

    for rec in deduped:
        if not rec.target_table or not rec.country_name or not rec.country_code:
            raise ValueError(
                f"Member '{rec.member_id}' is missing resolved country metadata "
                "required for country-table routing."
            )

        existing = dim_members_current.get(rec.member_id)
        incoming_feed_iso = rec.feed_date.isoformat()

        if existing is not None and incoming_feed_iso < existing["last_feed_date"]:
            skipped += 1
            continue

        new_row = _to_gold_row(rec, now_iso)
        target_tbl = country_tables.setdefault(rec.target_table, {})

        if existing is None:
            inserted += 1
        else:
            updated += 1
            old_table = existing["target_table"]
            if old_table != rec.target_table:
                # Remove from old country table so member lives in one country table only
                if old_table in country_tables:
                    country_tables[old_table].pop(rec.member_id, None)

                move = MemberCountryMove(
                    member_id=rec.member_id,
                    previous_country=existing["country_name"],
                    previous_table=old_table,
                    new_country=rec.country_name,
                    new_table=rec.target_table,
                    effective_feed_date=incoming_feed_iso,
                    recorded_at=now_iso,
                )
                moves.append(move)
                if move_history is not None:
                    move_history.append(asdict(move))

        dim_members_current[rec.member_id] = new_row
        target_tbl[rec.member_id] = new_row

    return CountrySplitApplyResult(
        staging_dedup_count=len(deduped),
        inserted_count=inserted,
        updated_count=updated,
        skipped_stale_feed_count=skipped,
        country_moves=moves,
        country_table_counts={tbl: len(rows) for tbl, rows in sorted(country_tables.items())},
    )
