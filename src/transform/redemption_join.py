"""Flattened redemption deduplication and member profile join logic."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from src.validation.validators import ValidatedRedemption


@dataclass
class RedemptionMergeResult:
    """Summary of merging flattened redemptions into silver.fct_redemptions."""

    inserted_count: int
    updated_count: int
    skipped_stale_count: int


def merge_redemptions(
    redemptions: Iterable[ValidatedRedemption],
    fct_redemptions: dict[str, dict],
) -> RedemptionMergeResult:
    """Upsert validated, flattened redemptions keyed by txn_id (latest feed wins).

    Handles status transitions (e.g., PENDING on Day 1 -> COMPLETED on Day 2)
    while remaining idempotent on repeated replays.
    """
    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    updated = 0
    skipped = 0

    for item in redemptions:
        incoming_feed_iso = item.feed_date.isoformat()
        existing = fct_redemptions.get(item.txn_id)

        if existing is not None and incoming_feed_iso < existing["feed_date"]:
            skipped += 1
            continue

        row = {
            "txn_id": item.txn_id,
            "member_id": item.member_id,
            "feed_date": incoming_feed_iso,
            "txn_date": item.txn_date.isoformat(),
            "partner": item.partner,
            "miles_redeemed": item.miles_redeemed,
            "status": item.status,
            "source_file": item.source_file,
            "processed_at": now_iso,
        }
        if existing is None:
            inserted += 1
        else:
            updated += 1
        fct_redemptions[item.txn_id] = row

    return RedemptionMergeResult(
        inserted_count=inserted,
        updated_count=updated,
        skipped_stale_count=skipped,
    )


def join_redemptions_with_members(
    fct_redemptions: dict[str, dict],
    dim_members_current: dict[str, dict],
) -> list[dict]:
    """Join flattened redemptions back to canonical member profiles (LEFT JOIN).

    Architectural note:
      * Joining against canonical `gold.dim_members_current` avoids scanning and
        UNION-ing dozens of separate `Table_<Country>` tables at billion-row scale.
      * Using a LEFT JOIN ensures financial mileage redemptions are never dropped
        if a member profile arrives late; instead, `is_orphan_member=True` flags
        unmatched rows for downstream reconciliation.
    """
    enriched: list[dict] = []
    for txn_id in sorted(fct_redemptions.keys()):
        r = fct_redemptions[txn_id]
        member = dim_members_current.get(r["member_id"])
        enriched.append(
            {
                "txn_id": r["txn_id"],
                "member_id": r["member_id"],
                "feed_date": r["feed_date"],
                "txn_date": r["txn_date"],
                "partner": r["partner"],
                "miles_redeemed": r["miles_redeemed"],
                "status": r["status"],
                "member_name": member["member_name"] if member else None,
                "tier_code": member["tier_code"] if member else None,
                "country_code": member["country_code"] if member else None,
                "country_name": member["country_name"] if member else None,
                "state": member["state"] if member else None,
                "age": member["age"] if member else None,
                "stale_member": member["stale_member"] if member else None,
                "is_active": member["is_active"] if member else None,
                "is_orphan_member": member is None,
            }
        )
    return enriched
