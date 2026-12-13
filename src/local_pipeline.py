"""Local end-to-end orchestrator for the SkyPoints Medallion pipeline.

Supports dropping daily feeds into `data/landing/`, running Bronze -> Silver -> Gold
validation and latest-record-wins merges, and archiving processed files into
`data/archive/<feed_date>/` so subsequent runs stay clean and non-redundant.
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from src.ingest.readers import (
    RawMemberRecord,
    RawRedemptionEnvelope,
    read_member_flat_file,
    read_partner_csv,
    read_redemption_json,
)
from src.transform.member_merge import (
    CountrySplitApplyResult,
    apply_country_split_latest_wins,
)
from src.transform.redemption_join import (
    RedemptionMergeResult,
    join_redemptions_with_members,
    merge_redemptions,
)
from src.utils.config import PROJECT_ROOT, load_country_mapping
from src.validation.validators import (
    QuarantineRecord,
    ValidatedMember,
    validate_member_batch,
    validate_redemption_batch,
)


@dataclass
class PipelineRunSummary:
    """Execution metrics returned by a single daily batch run."""

    feed_date: str
    bronze_member_rows: int
    silver_valid_members: int
    silver_quarantined_rows: int
    country_split: CountrySplitApplyResult | None
    redemption_valid_rows: int
    redemption_quarantined_rows: int
    redemption_merge: RedemptionMergeResult | None
    enriched_redemption_rows: int
    orphan_redemption_rows: int
    alerts: list[str]
    archived_files: list[str] = field(default_factory=list)


def _ensure_lakehouse_dirs(data_root: Path) -> dict[str, Path]:
    """Idempotently initialize landing, archive, Bronze, Silver, and Gold folders."""
    layers = {
        "landing": data_root / "landing",
        "archive": data_root / "archive",
        "bronze": data_root / "bronze",
        "silver": data_root / "silver",
        "gold": data_root / "gold",
    }
    for folder in layers.values():
        folder.mkdir(parents=True, exist_ok=True)
    return layers


def discover_landing_files(landing_dir: Path) -> tuple[list[Path], list[Path]]:
    """Discover member (.txt/.csv) and redemption (.json) files in landing_dir."""
    if not landing_dir.exists():
        return [], []

    member_files: list[Path] = []
    redemption_files: list[Path] = []
    for path in sorted(landing_dir.iterdir()):
        if not path.is_file() or path.name.startswith("."):
            continue
        suffix = path.suffix.lower()
        if suffix in {".txt", ".csv"}:
            member_files.append(path)
        elif suffix == ".json":
            redemption_files.append(path)
    return member_files, redemption_files


def archive_processed_files(
    files: list[Path],
    archive_dir: Path,
    feed_date: str,
) -> list[str]:
    """Move processed landing files into `data/archive/<feed_date>/`."""
    if not files:
        return []

    dest_dir = archive_dir / feed_date
    dest_dir.mkdir(parents=True, exist_ok=True)
    archived: list[str] = []

    for src_path in files:
        if not src_path.exists():
            continue
        dest_path = dest_dir / src_path.name
        if dest_path.exists():
            counter = 1
            while True:
                candidate = dest_dir / f"{src_path.stem}_{counter}{src_path.suffix}"
                if not candidate.exists():
                    dest_path = candidate
                    break
                counter += 1
        shutil.move(str(src_path), str(dest_path))
        archived.append(str(dest_path))
    return archived


def _load_json_state(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def _save_json_state(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def _write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows and not fieldnames:
        return
    cols = fieldnames or list(rows[0].keys())
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=cols)
        writer.writeheader()
        for row in rows:
            writer.writerow({col: row.get(col) for col in cols})


def _append_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists()
    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        for row in rows:
            writer.writerow({col: row.get(col) for col in fieldnames})


def _serialize_staging_member(rec: ValidatedMember) -> dict:
    data = asdict(rec)
    data["enrollment_date"] = rec.enrollment_date.isoformat()
    data["last_flight_date"] = rec.last_flight_date.isoformat() if rec.last_flight_date else None
    data["dob"] = rec.dob.isoformat() if rec.dob else None
    data["feed_date"] = rec.feed_date.isoformat()
    return data


def run_daily_batch(
    feed_date: str,
    member_files: list[Path] | None = None,
    redemption_files: list[Path] | None = None,
    data_root: Path | None = None,
    require_country: bool = True,
    archive_after_run: bool = False,
) -> PipelineRunSummary:
    """Execute one daily Bronze -> Silver -> Gold batch run idempotently."""
    root = data_root or (PROJECT_ROOT / "data")
    layers = _ensure_lakehouse_dirs(root)
    country_map = load_country_mapping()

    # Load existing persistent Gold/Silver state (creates empty state on first run)
    state_dir = layers["gold"] / "_state"
    dim_members_current: dict[str, dict] = _load_json_state(
        state_dir / "dim_members_current.json", {}
    )
    country_tables: dict[str, dict[str, dict]] = _load_json_state(
        state_dir / "country_tables.json", {}
    )
    move_history: list[dict] = _load_json_state(
        state_dir / "member_country_history.json", []
    )
    fct_redemptions: dict[str, dict] = _load_json_state(
        layers["silver"] / "_fct_redemptions_state.json", {}
    )

    m_files = list(member_files or [])
    r_files = list(redemption_files or [])

    # 1. BRONZE INGESTION
    raw_members: list[RawMemberRecord] = []
    for file_path in m_files:
        if file_path.suffix.lower() == ".csv":
            raw_members.extend(read_partner_csv(file_path, feed_date))
        else:
            raw_members.extend(read_member_flat_file(file_path, feed_date))

    if raw_members:
        _append_csv(
            layers["bronze"] / f"raw_member_profiles_{feed_date}.csv",
            [asdict(r) for r in raw_members],
            fieldnames=list(asdict(raw_members[0]).keys()),
        )

    raw_envelopes: list[RawRedemptionEnvelope] = []
    for json_path in r_files:
        raw_envelopes.extend(read_redemption_json(json_path, feed_date))

    if raw_envelopes:
        _append_csv(
            layers["bronze"] / f"raw_redemption_feeds_{feed_date}.csv",
            [asdict(e) for e in raw_envelopes],
            fieldnames=list(asdict(raw_envelopes[0]).keys()),
        )

    # 2. SILVER VALIDATION & QUARANTINE
    member_val = validate_member_batch(
        raw_members, country_map=country_map, require_country=require_country
    )
    redemption_val = validate_redemption_batch(raw_envelopes)

    all_quarantine: list[QuarantineRecord] = (
        member_val.quarantined_records + redemption_val.quarantined_records
    )
    if all_quarantine:
        _append_csv(
            layers["silver"] / "err_quarantine.csv",
            [asdict(q) for q in all_quarantine],
            fieldnames=list(asdict(all_quarantine[0]).keys()),
        )

    if member_val.valid_records:
        staged_rows = [_serialize_staging_member(m) for m in member_val.valid_records]
        _write_csv(layers["silver"] / f"stg_members_{feed_date}.csv", staged_rows)

    # 3. GOLD COUNTRY-SPLIT & LATEST RECORD WINS
    split_result: CountrySplitApplyResult | None = None
    if member_val.valid_records and require_country:
        split_result = apply_country_split_latest_wins(
            member_val.valid_records,
            dim_members_current=dim_members_current,
            country_tables=country_tables,
            move_history=move_history,
        )

    # 4. REDEMPTION MERGE & PROFILE JOIN
    redemption_merge: RedemptionMergeResult | None = None
    if redemption_val.valid_records:
        redemption_merge = merge_redemptions(redemption_val.valid_records, fct_redemptions)

    enriched_redemptions = join_redemptions_with_members(fct_redemptions, dim_members_current)

    # 5. PERSIST STATE & EXPORT READABLE TABLES
    _save_json_state(state_dir / "dim_members_current.json", dim_members_current)
    _save_json_state(state_dir / "country_tables.json", country_tables)
    _save_json_state(state_dir / "member_country_history.json", move_history)
    _save_json_state(layers["silver"] / "_fct_redemptions_state.json", fct_redemptions)

    if dim_members_current:
        _write_csv(
            layers["gold"] / "dim_members_current.csv",
            list(dim_members_current.values()),
        )

    for table_name, rows_by_id in country_tables.items():
        table_path = layers["gold"] / f"{table_name}.csv"
        if rows_by_id:
            _write_csv(table_path, list(rows_by_id.values()))
        elif table_path.exists():
            _write_csv(table_path, [], fieldnames=["member_id", "member_name", "country_code"])

    if move_history:
        _write_csv(layers["silver"] / "member_country_history.csv", move_history)

    if fct_redemptions:
        _write_csv(layers["silver"] / "fct_redemptions.csv", list(fct_redemptions.values()))

    if enriched_redemptions:
        _write_csv(layers["gold"] / "redemptions_enriched.csv", enriched_redemptions)

    # 6. ARCHIVE PROCESSED INPUTS (when requested)
    archived_files: list[str] = []
    if archive_after_run:
        archived_files = archive_processed_files(
            m_files + r_files,
            archive_dir=layers["archive"],
            feed_date=feed_date,
        )

    orphan_count = sum(1 for row in enriched_redemptions if row["is_orphan_member"])

    return PipelineRunSummary(
        feed_date=feed_date,
        bronze_member_rows=len(raw_members),
        silver_valid_members=len(member_val.valid_records),
        silver_quarantined_rows=len(all_quarantine),
        country_split=split_result,
        redemption_valid_rows=len(redemption_val.valid_records),
        redemption_quarantined_rows=len(redemption_val.quarantined_records),
        redemption_merge=redemption_merge,
        enriched_redemption_rows=len(enriched_redemptions),
        orphan_redemption_rows=orphan_count,
        alerts=member_val.alerts,
        archived_files=archived_files,
    )


def run_landing_batch(
    feed_date: str,
    data_root: Path | None = None,
    require_country: bool = True,
) -> PipelineRunSummary:
    """Discover files in `data/landing/`, process them, and archive to `data/archive/<feed_date>/`."""
    root = data_root or (PROJECT_ROOT / "data")
    layers = _ensure_lakehouse_dirs(root)
    member_files, redemption_files = discover_landing_files(layers["landing"])
    return run_daily_batch(
        feed_date=feed_date,
        member_files=member_files,
        redemption_files=redemption_files,
        data_root=root,
        require_country=require_country,
        archive_after_run=True,
    )


def run_demo(clean_state: bool = True) -> list[PipelineRunSummary]:
    """Run the 2-day demo via `data/landing/` -> Bronze/Silver/Gold -> `data/archive/`."""
    fixtures_dir = PROJECT_ROOT / "tests" / "fixtures"
    data_root = PROJECT_ROOT / "data"
    layers = _ensure_lakehouse_dirs(data_root)

    if clean_state:
        for layer in ("bronze", "silver", "gold"):
            layer_dir = data_root / layer
            if layer_dir.exists():
                for item in layer_dir.rglob("*"):
                    if item.is_file():
                        item.unlink()
        for day in ("2024-01-15", "2024-01-16"):
            day_arch = layers["archive"] / day
            if day_arch.exists():
                shutil.rmtree(day_arch)

    # Stage Day 1 into landing/, process, and archive
    shutil.copy2(fixtures_dir / "members_day1.txt", layers["landing"] / "members_day1.txt")
    shutil.copy2(fixtures_dir / "redemptions_day1.json", layers["landing"] / "redemptions_day1.json")
    day1 = run_landing_batch(feed_date="2024-01-15", data_root=data_root)

    # Stage Day 2 into landing/, process, and archive
    shutil.copy2(fixtures_dir / "members_day2.txt", layers["landing"] / "members_day2.txt")
    shutil.copy2(fixtures_dir / "redemptions_day2.json", layers["landing"] / "redemptions_day2.json")
    day2 = run_landing_batch(feed_date="2024-01-16", data_root=data_root)

    return [day1, day2]


def _print_summary(s: PipelineRunSummary) -> None:
    print(f"\n=== Feed Date: {s.feed_date} ===")
    print(
        f"Members -> Bronze: {s.bronze_member_rows}, "
        f"Silver Valid: {s.silver_valid_members}, "
        f"Quarantined: {s.silver_quarantined_rows}"
    )
    if s.country_split:
        print(
            f"Gold Sync -> Inserted: {s.country_split.inserted_count}, "
            f"Updated: {s.country_split.updated_count}, "
            f"Moves: {len(s.country_split.country_moves)}, "
            f"Tables: {s.country_split.country_table_counts}"
        )
        for mv in s.country_split.country_moves:
            print(f"  [MOVE] Member {mv.member_id}: {mv.previous_table} -> {mv.new_table}")
    print(
        f"Redemptions -> Valid: {s.redemption_valid_rows}, "
        f"Total Enriched: {s.enriched_redemption_rows}, "
        f"Orphans: {s.orphan_redemption_rows}"
    )
    if s.archived_files:
        print(f"Archived -> {[Path(p).name for p in s.archived_files]}")


def main() -> None:
    parser = argparse.ArgumentParser(description="SkyPoints Local Loyalty Pipeline")
    parser.add_argument("--demo", action="store_true", help="Run Day 1 + Day 2 sample demo")
    parser.add_argument("--feed-date", help="Feed date (YYYY-MM-DD)")
    parser.add_argument("--members", nargs="*", default=[], help="Optional explicit member files")
    parser.add_argument(
        "--redemptions", nargs="*", default=[], help="Optional explicit redemption JSON files"
    )
    args = parser.parse_args()

    if args.demo or not args.feed_date:
        for summary in run_demo(clean_state=True):
            _print_summary(summary)
        return

    if not args.members and not args.redemptions:
        summary = run_landing_batch(feed_date=args.feed_date)
        _print_summary(summary)
        return

    summary = run_daily_batch(
        feed_date=args.feed_date,
        member_files=[Path(p) for p in args.members],
        redemption_files=[Path(p) for p in args.redemptions],
    )
    print(json.dumps(asdict(summary), indent=2, default=str))


if __name__ == "__main__":
    main()
