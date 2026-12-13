"""Integration & unit tests for country splits, latest-wins moves, and joins."""

from __future__ import annotations

import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path

from src.local_pipeline import run_daily_batch, run_landing_batch
from src.transform.member_merge import apply_country_split_latest_wins
from src.utils.config import PROJECT_ROOT
from src.validation.validators import ValidatedMember


SAMPLE_DIR = PROJECT_ROOT / "tests" / "fixtures"


def _make_member(
    member_id: str,
    country_code: str,
    country_name: str,
    target_table: str,
    feed_date: date,
    last_flight_date: date | None = None,
) -> ValidatedMember:
    return ValidatedMember(
        member_id=member_id,
        member_name=f"Member_{member_id}",
        enrollment_date=date(2020, 1, 1),
        last_flight_date=last_flight_date,
        tier_code="GLD",
        agent_name="Sam",
        state="ST",
        country_raw=country_code,
        country_code=country_code,
        country_name=country_name,
        target_table=target_table,
        post_code=None,
        dob=date(1990, 1, 1),
        age=34,
        stale_member=False,
        is_active="A",
        account_type=None,
        feed_date=feed_date,
        source_file="unit_test.txt",
    )


class TestCountrySplitAndPipeline(unittest.TestCase):
    def test_country_move_and_stale_feed_protection(self) -> None:
        dim_current: dict[str, dict] = {}
        country_tables: dict[str, dict[str, dict]] = {}
        move_history: list[dict] = []

        # Day 1: Member 500 in USA
        day1 = [_make_member("500", "USA", "USA", "Table_USA", date(2024, 1, 15))]
        res1 = apply_country_split_latest_wins(day1, dim_current, country_tables, move_history)
        self.assertEqual(res1.inserted_count, 1)
        self.assertIn("500", country_tables["Table_USA"])

        # Day 2: Member 500 moves to India
        day2 = [_make_member("500", "IND", "India", "Table_India", date(2024, 1, 16))]
        res2 = apply_country_split_latest_wins(day2, dim_current, country_tables, move_history)
        self.assertEqual(res2.updated_count, 1)
        self.assertEqual(len(res2.country_moves), 1)
        self.assertNotIn("500", country_tables["Table_USA"])
        self.assertIn("500", country_tables["Table_India"])
        self.assertEqual(dim_current["500"]["country_name"], "India")
        self.assertEqual(len(move_history), 1)

        # Late out-of-order Day 1 replay must NOT overwrite Day 2 India state
        late_day1 = [_make_member("500", "USA", "USA", "Table_USA", date(2024, 1, 15))]
        res_late = apply_country_split_latest_wins(
            late_day1, dim_current, country_tables, move_history
        )
        self.assertEqual(res_late.skipped_stale_feed_count, 1)
        self.assertIn("500", country_tables["Table_India"])
        self.assertNotIn("500", country_tables["Table_USA"])

    def test_end_to_end_day1_day2_and_idempotent_rerun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp)

            day1 = run_daily_batch(
                feed_date="2024-01-15",
                member_files=[SAMPLE_DIR / "members_day1.txt"],
                redemption_files=[SAMPLE_DIR / "redemptions_day1.json"],
                data_root=data_root,
            )
            self.assertEqual(day1.silver_valid_members, 5)
            self.assertEqual(day1.redemption_valid_rows, 2)

            day2 = run_daily_batch(
                feed_date="2024-01-16",
                member_files=[SAMPLE_DIR / "members_day2.txt"],
                redemption_files=[SAMPLE_DIR / "redemptions_day2.json"],
                data_root=data_root,
            )
            self.assertEqual(day2.silver_valid_members, 2)
            self.assertEqual(day2.silver_quarantined_rows, 2)
            self.assertIsNotNone(day2.country_split)
            assert day2.country_split is not None
            self.assertEqual(day2.country_split.country_table_counts["Table_India"], 3)
            self.assertEqual(day2.country_split.country_table_counts["Table_USA"], 0)
            self.assertEqual(day2.enriched_redemption_rows, 3)
            self.assertEqual(day2.orphan_redemption_rows, 1)

            # Verify Table_India.csv & redemptions_enriched.csv contents
            with (data_root / "gold" / "Table_India.csv").open("r", encoding="utf-8") as handle:
                india_ids = {row["member_id"] for row in csv.DictReader(handle)}
            self.assertEqual(india_ids, {"223457", "223458", "223460"})

            with (data_root / "gold" / "redemptions_enriched.csv").open(
                "r", encoding="utf-8"
            ) as handle:
                by_txn = {row["txn_id"]: row for row in csv.DictReader(handle)}
            self.assertEqual(by_txn["RX10092"]["status"], "COMPLETED")
            self.assertEqual(by_txn["RX10092"]["country_code"], "IND")
            self.assertEqual(by_txn["RX10099"]["is_orphan_member"], "True")

            # Idempotent re-run of Day 2 keeps exact same final counts
            day2_rerun = run_daily_batch(
                feed_date="2024-01-16",
                member_files=[SAMPLE_DIR / "members_day2.txt"],
                redemption_files=[SAMPLE_DIR / "redemptions_day2.json"],
                data_root=data_root,
            )
            assert day2_rerun.country_split is not None
            self.assertEqual(day2_rerun.country_split.country_table_counts["Table_India"], 3)
            self.assertEqual(day2_rerun.enriched_redemption_rows, 3)

    def test_landing_zone_auto_discovery_and_archival(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp)
            landing = data_root / "landing"
            landing.mkdir(parents=True, exist_ok=True)
            (landing / "members_day1.txt").write_text(
                (SAMPLE_DIR / "members_day1.txt").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (landing / "redemptions_day1.json").write_text(
                (SAMPLE_DIR / "redemptions_day1.json").read_text(encoding="utf-8"),
                encoding="utf-8",
            )

            first = run_landing_batch(feed_date="2024-01-15", data_root=data_root)
            self.assertEqual(first.silver_valid_members, 5)
            self.assertEqual(len(first.archived_files), 2)
            self.assertFalse((landing / "members_day1.txt").exists())
            self.assertTrue((data_root / "archive" / "2024-01-15" / "members_day1.txt").exists())
            self.assertTrue((data_root / "archive" / "2024-01-15" / "redemptions_day1.json").exists())

            # Re-running the next day finds empty landing zone -> 0 duplicate records processed
            second = run_landing_batch(feed_date="2024-01-16", data_root=data_root)
            self.assertEqual(second.bronze_member_rows, 0)
            self.assertEqual(second.redemption_valid_rows, 0)
            self.assertEqual(second.archived_files, [])

    def test_landing_batch_ingests_country_named_csv_and_xlsx_without_id_collision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp)
            landing = data_root / "landing"
            landing.mkdir(parents=True, exist_ok=True)
            for fname in ("USA.csv", "IND.csv", "AUS.xlsx"):
                (landing / fname).write_bytes((SAMPLE_DIR / fname).read_bytes())

            res = run_landing_batch(feed_date="2024-01-15", data_root=data_root)
            self.assertEqual(res.bronze_member_rows, 9)
            self.assertEqual(res.silver_valid_members, 6)
            self.assertEqual(res.silver_quarantined_rows, 3)
            self.assertIsNotNone(res.country_split)
            assert res.country_split is not None
            self.assertEqual(
                res.country_split.country_table_counts,
                {"Table_Australia": 2, "Table_India": 3, "Table_USA": 1},
            )
            self.assertEqual(len(res.archived_files), 3)


if __name__ == "__main__":
    unittest.main()
