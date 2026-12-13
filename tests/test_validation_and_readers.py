"""Unit tests for Bronze readers, strict date parsing, and data quality rules."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from src.ingest.readers import (
    read_member_file,
    read_member_flat_file,
    read_partner_csv,
    read_partner_xlsx,
    read_redemption_json,
)
from src.utils.config import PROJECT_ROOT
from src.validation.date_parser import parse_date_strict
from src.validation.validators import validate_member_batch, validate_redemption_batch


SAMPLE_DIR = PROJECT_ROOT / "tests" / "fixtures"


class TestDateParserAndReaders(unittest.TestCase):
    def test_strict_date_parser_catches_unpadded_and_invalid_dates(self) -> None:
        # Stripped leading zero from PDF staging table (03051985 -> 3051985)
        res_unpadded = parse_date_strict("3051985", ("%m%d%Y",), "DOB")
        self.assertIsNone(res_unpadded.value)
        self.assertEqual(res_unpadded.error_code, "AMBIGUOUS_OR_UNPADDED_DATE")

        # Ambiguous 7-digit CSV date (Jan 5 vs Oct 5)
        res_ambig = parse_date_strict("1052022", ("%Y%m%d", "%m%d%Y"), "Enrollment_Date")
        self.assertEqual(res_ambig.error_code, "AMBIGUOUS_OR_UNPADDED_DATE")

        # Invalid calendar month
        res_invalid = parse_date_strict("2021-13-13", ("%Y-%m-%d",), "Enrollment_Date")
        self.assertEqual(res_invalid.error_code, "INVALID_DATE")

        # Literal 'NULL' normalized to None without error
        res_null = parse_date_strict("NULL", ("%Y-%m-%d",), "DOB")
        self.assertIsNone(res_null.value)
        self.assertIsNone(res_null.error_code)

    def test_flat_file_day1_parses_all_five_members_and_derived_fields(self) -> None:
        raw = read_member_flat_file(SAMPLE_DIR / "members_day1.txt", "2024-01-15")
        self.assertEqual(len(raw), 5)

        res = validate_member_batch(raw)
        self.assertEqual(len(res.valid_records), 5)
        self.assertEqual(len(res.quarantined_records), 0)

        by_id = {r.member_id: r for r in res.valid_records}
        self.assertEqual(by_id["223457"].target_table, "Table_USA")
        self.assertEqual(by_id["223458"].target_table, "Table_India")
        self.assertEqual(by_id["223459"].target_table, "Table_Philippines")
        self.assertEqual(by_id["22345"].target_table, "Table_Canada")
        self.assertEqual(by_id["2256"].target_table, "Table_Australia")

        # DOB 03051985 as of 2024-01-15 -> age 38; last_flight 2012-10-13 -> stale
        self.assertEqual(by_id["223457"].age, 38)
        self.assertTrue(by_id["223457"].stale_member)

    def test_partner_csv_variants_catch_dirty_dates_and_missing_country(self) -> None:
        legacy_raw = read_partner_csv(SAMPLE_DIR / "partner_legacy_a.csv", "2024-01-15")
        legacy_res = validate_member_batch(legacy_raw, require_country=False)
        self.assertEqual(len(legacy_res.valid_records), 1)
        self.assertEqual(len(legacy_res.quarantined_records), 2)
        self.assertTrue(
            all(q.rule_code == "AMBIGUOUS_OR_UNPADDED_DATE" for q in legacy_res.quarantined_records)
        )

        dirty_raw = read_partner_csv(SAMPLE_DIR / "partner_dirty_c.csv", "2024-01-15")
        dirty_stage = validate_member_batch(dirty_raw, require_country=False)
        self.assertEqual(len(dirty_stage.valid_records), 2)
        self.assertEqual(dirty_stage.quarantined_records[0].rule_code, "INVALID_DATE")
        self.assertEqual(dirty_stage.quarantined_records[0].record_key, "2")

        # When Country routing is mandatory, missing Country is quarantined
        dirty_strict = validate_member_batch(dirty_raw, require_country=True)
        self.assertEqual(len(dirty_strict.valid_records), 0)
        self.assertEqual(len(dirty_strict.quarantined_records), 3)

    def test_country_named_csv_and_xlsx_infer_country_and_scope_ids(self) -> None:
        usa_raw = read_member_file(SAMPLE_DIR / "USA.csv", "2024-01-15")
        ind_raw = read_member_file(SAMPLE_DIR / "IND.csv", "2024-01-15")
        aus_raw = read_partner_xlsx(SAMPLE_DIR / "AUS.xlsx", "2024-01-15")

        res = validate_member_batch(usa_raw + ind_raw + aus_raw, require_country=True)
        valid_ids = {r.member_id: r for r in res.valid_records}

        # Valid rows: USA-3 (Mike), IND-1/2/3 (Vikas, Rahul, Sameer), AUS-1/3 (Mike, Cristina)
        self.assertEqual(set(valid_ids.keys()), {"USA-3", "IND-1", "IND-2", "IND-3", "AUS-1", "AUS-3"})
        self.assertEqual(valid_ids["USA-3"].target_table, "Table_USA")
        self.assertEqual(valid_ids["IND-1"].target_table, "Table_India")
        self.assertEqual(valid_ids["AUS-1"].target_table, "Table_Australia")
        self.assertIsNone(valid_ids["AUS-1"].age)  # NULL DOB

        # Quarantined: USA-1 (6152022), USA-2 (1052022), AUS-2 (2021-13-13)
        q_by_key = {q.record_key: q.rule_code for q in res.quarantined_records}
        self.assertEqual(
            q_by_key,
            {
                "USA-1": "AMBIGUOUS_OR_UNPADDED_DATE",
                "USA-2": "AMBIGUOUS_OR_UNPADDED_DATE",
                "AUS-2": "INVALID_DATE",
            },
        )


class TestValidationRules(unittest.TestCase):
    def test_member_id_uniqueness_and_shared_member_names_allowed(self) -> None:
        content = (
            "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active\n"
            "|D|Sam|101|20230101|20240101|GLD|AgentA|CA|USA|01011990|A\n"
            "|D|Sam|102|20230101|20240101|SLV|AgentA|TN|IND|01011990|A\n"
            "|D|DuplicateId|101|20230101|20240101|PLT|AgentA|CA|USA|01011990|A\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "members.txt"
            path.write_text(content, encoding="utf-8")
            res = validate_member_batch(read_member_flat_file(path, "2024-01-15"))

        # Two different members named 'Sam' are valid; duplicate Member_Id '101' is quarantined
        self.assertEqual(len(res.valid_records), 2)
        self.assertEqual(len(res.quarantined_records), 1)
        self.assertEqual(res.quarantined_records[0].rule_code, "DUPLICATE_MEMBER_ID")

    def test_stale_member_boundary_90_vs_91_days(self) -> None:
        # 2024-01-15 minus 90 days = 2023-10-17 (not stale); 91 days = 2023-10-16 (stale)
        content = (
            "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active\n"
            "|D|NotStale|201|20200101|20231017|GLD|Sam|CA|USA|01011990|A\n"
            "|D|JustStale|202|20200101|20231016|GLD|Sam|CA|USA|01011990|A\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stale.txt"
            path.write_text(content, encoding="utf-8")
            res = validate_member_batch(read_member_flat_file(path, "2024-01-15"))

        by_id = {r.member_id: r for r in res.valid_records}
        self.assertFalse(by_id["201"].stale_member)
        self.assertTrue(by_id["202"].stale_member)

    def test_chronological_domain_and_agent_drop_alert(self) -> None:
        content = (
            "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active\n"
            "|D|FlightBeforeEnroll|301|20230501|20230101|GLD||CA|USA|01011990|A\n"
            "|D|BadTier|302|20230101|20230501|DIAMOND||CA|USA|01011990|A\n"
            "|D|BadCountry|303|20230101|20230501|GLD||CA|ZZZ|01011990|A\n"
            "|D|ValidNoAgent|304|20230101|20230501|GLD||CA|USA|01011990|A\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "rules.txt"
            path.write_text(content, encoding="utf-8")
            res = validate_member_batch(read_member_flat_file(path, "2024-01-15"))

        self.assertEqual(len(res.valid_records), 1)
        codes = [q.rule_code for q in res.quarantined_records]
        self.assertEqual(
            codes,
            ["FLIGHT_BEFORE_ENROLLMENT", "INVALID_TIER_CODE", "UNKNOWN_COUNTRY_CODE"],
        )
        self.assertTrue(any("Agent_Name" in alert for alert in res.alerts))

    def test_redemption_json_validations(self) -> None:
        payload = """{
          "member_id": "223457",
          "feed_date": "20240115",
          "redemptions": [
            {"txn_id": "T1", "txn_date": "20240110", "partner": "Aero", "miles_redeemed": 1000, "status": "COMPLETED"},
            {"txn_id": "T1", "txn_date": "20240111", "partner": "Aero", "miles_redeemed": 500, "status": "COMPLETED"},
            {"txn_id": "T2", "txn_date": "20240110", "partner": "Aero", "miles_redeemed": -50, "status": "COMPLETED"},
            {"txn_id": "T3", "txn_date": "20240120", "partner": "Aero", "miles_redeemed": 100, "status": "PENDING"}
          ]
        }"""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "red.json"
            path.write_text(payload, encoding="utf-8")
            res = validate_redemption_batch(read_redemption_json(path, "2024-01-15"))

        self.assertEqual(len(res.valid_records), 1)
        self.assertEqual(res.valid_records[0].txn_id, "T1")
        self.assertEqual(
            [q.rule_code for q in res.quarantined_records],
            ["DUPLICATE_TXN_ID", "INVALID_MILES_REDEEMED", "FUTURE_TXN_DATE"],
        )


if __name__ == "__main__":
    unittest.main()
