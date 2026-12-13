"""Databricks PySpark + Delta Lake orchestrator for production scale.

Runs idempotent DDL bootstrap on first execution, lands raw files into Bronze,
applies validation/quarantine checks, executes Delta MERGE INTO country splits
with latest-record-wins move handling, merges flattened redemptions into Silver,
and provides a CLI entrypoint for Databricks / spark-submit jobs.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Iterable

from src.ingest.readers import (
    RawMemberRecord,
    RawRedemptionEnvelope,
    read_member_flat_file,
    read_partner_csv,
    read_redemption_json,
)
from src.local_pipeline import archive_processed_files, discover_landing_files
from src.transform.spark_transforms import merge_country_split_delta
from src.utils.config import PROJECT_ROOT, load_country_mapping
from src.validation.validators import (
    QuarantineRecord,
    ValidatedMember,
    ValidatedRedemption,
    validate_member_batch,
    validate_redemption_batch,
)


def ensure_delta_tables_exist(spark, ddl_dir: Path | None = None) -> None:
    """Execute DDL files idempotently (`CREATE TABLE IF NOT EXISTS`) on first run."""
    sql_dir = ddl_dir or (PROJECT_ROOT / "ddl")
    for sql_file in sorted(sql_dir.glob("*.sql")):
        raw_sql = sql_file.read_text(encoding="utf-8")
        for statement in raw_sql.split(";"):
            cleaned = "\n".join(
                line for line in statement.splitlines() if not line.strip().startswith("--")
            ).strip()
            if cleaned:
                spark.sql(cleaned)


def _bronze_member_row(rec: RawMemberRecord) -> dict:
    return {
        "record_type": rec.record_type,
        "member_name": rec.member_name,
        "member_id": rec.member_id,
        "enrollment_date": rec.enrollment_date,
        "last_flight_date": rec.last_flight_date,
        "tier_code": rec.tier_code,
        "agent_name": rec.agent_name,
        "state": rec.state,
        "country": rec.country,
        "post_code": rec.post_code,
        "dob": rec.dob,
        "is_active": rec.is_active,
        "account_type": rec.account_type,
        "_source_format": rec.source_format,
        "_source_file": rec.source_file,
        "_feed_date": rec.feed_date,
        "_row_number": rec.row_number,
    }


def _bronze_redemption_row(env: RawRedemptionEnvelope) -> dict:
    payload = env.parsed_payload or {}
    return {
        "member_id": payload.get("member_id"),
        "feed_date": payload.get("feed_date") or env.feed_date_fallback,
        "raw_payload": env.raw_payload,
        "_source_file": env.source_file,
        "_feed_date": env.feed_date_fallback,
    }


def _quarantine_row(q: QuarantineRecord) -> dict:
    return {
        "quarantine_id": q.quarantine_id,
        "source_feed": q.source_feed,
        "record_key": q.record_key,
        "rule_code": q.rule_code,
        "error_reason": q.error_reason,
        "raw_record": q.raw_record,
        "_source_file": q.source_file,
        "_feed_date": q.feed_date,
        "_quarantined_at": q.quarantined_at,
    }


def _staging_member_row(v: ValidatedMember) -> dict:
    return {
        "member_id": v.member_id,
        "member_name": v.member_name,
        "enrollment_date": v.enrollment_date.isoformat(),
        "last_flight_date": v.last_flight_date.isoformat() if v.last_flight_date else None,
        "tier_code": v.tier_code,
        "agent_name": v.agent_name,
        "state": v.state,
        "country_raw": v.country_raw,
        "country_code": v.country_code,
        "country_name": v.country_name,
        "target_table": v.target_table,
        "post_code": v.post_code,
        "dob": v.dob.isoformat() if v.dob else None,
        "age": v.age,
        "stale_member": v.stale_member,
        "is_active": v.is_active,
        "account_type": v.account_type,
        "feed_date": v.feed_date.isoformat(),
        "_source_file": v.source_file,
    }


def _silver_redemption_row(r: ValidatedRedemption) -> dict:
    return {
        "txn_id": r.txn_id,
        "member_id": r.member_id,
        "feed_date": r.feed_date.isoformat(),
        "txn_date": r.txn_date.isoformat(),
        "partner": r.partner,
        "miles_redeemed": r.miles_redeemed,
        "status": r.status,
        "_source_file": r.source_file,
    }


def run_databricks_batch(
    spark,
    feed_date: str,
    member_files: Iterable[Path],
    redemption_files: Iterable[Path],
    ddl_dir: Path | None = None,
) -> None:
    """Execute one daily Bronze -> Silver -> Gold Databricks Delta Lake batch."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    # 1. Idempotent DDL initialization
    ensure_delta_tables_exist(spark, ddl_dir=ddl_dir)

    country_map = load_country_mapping()
    country_table_names = sorted({info.target_table for info in country_map.values()})

    # 2. Land & validate member profiles (supports flat files & partner CSVs)
    raw_members: list[RawMemberRecord] = []
    for path in member_files:
        if path.suffix.lower() == ".csv":
            raw_members.extend(read_partner_csv(path, feed_date))
        else:
            raw_members.extend(read_member_flat_file(path, feed_date))

    if raw_members:
        bronze_df = (
            spark.createDataFrame([_bronze_member_row(r) for r in raw_members])
            .withColumn("_feed_date", F.to_date(F.col("_feed_date"), "yyyy-MM-dd"))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        bronze_df.write.format("delta").mode("append").saveAsTable("bronze.raw_member_profiles")

        val_res = validate_member_batch(raw_members, country_map=country_map)
        if val_res.quarantined_records:
            q_df = (
                spark.createDataFrame([_quarantine_row(q) for q in val_res.quarantined_records])
                .withColumn("_feed_date", F.to_date(F.col("_feed_date"), "yyyy-MM-dd"))
                .withColumn("_quarantined_at", F.to_timestamp(F.col("_quarantined_at")))
            )
            q_df.write.format("delta").mode("append").saveAsTable("silver.err_quarantine")

        if val_res.valid_records:
            stg_df = (
                spark.createDataFrame([_staging_member_row(v) for v in val_res.valid_records])
                .withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))
                .withColumn("last_flight_date", F.to_date(F.col("last_flight_date"), "yyyy-MM-dd"))
                .withColumn("dob", F.to_date(F.col("dob"), "yyyy-MM-dd"))
                .withColumn("feed_date", F.to_date(F.col("feed_date"), "yyyy-MM-dd"))
                .withColumn("_processed_at", F.current_timestamp())
            )
            stg_df.write.format("delta").mode("append").saveAsTable("silver.stg_members")
            merge_country_split_delta(spark, stg_df, country_table_names)

    # 3. Land, validate, merge into silver.fct_redemptions, and materialize join snapshot
    raw_envelopes: list[RawRedemptionEnvelope] = []
    for path in redemption_files:
        raw_envelopes.extend(read_redemption_json(path, feed_date))

    if raw_envelopes:
        json_df = (
            spark.createDataFrame([_bronze_redemption_row(e) for e in raw_envelopes])
            .withColumn("_feed_date", F.to_date(F.col("_feed_date"), "yyyy-MM-dd"))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        json_df.write.format("delta").mode("append").saveAsTable("bronze.raw_redemption_feeds")

        red_val = validate_redemption_batch(raw_envelopes)
        if red_val.quarantined_records:
            rq_df = (
                spark.createDataFrame([_quarantine_row(q) for q in red_val.quarantined_records])
                .withColumn("_feed_date", F.to_date(F.col("_feed_date"), "yyyy-MM-dd"))
                .withColumn("_quarantined_at", F.to_timestamp(F.col("_quarantined_at")))
            )
            rq_df.write.format("delta").mode("append").saveAsTable("silver.err_quarantine")

        if red_val.valid_records:
            fct_incoming = (
                spark.createDataFrame([_silver_redemption_row(r) for r in red_val.valid_records])
                .withColumn("feed_date", F.to_date(F.col("feed_date"), "yyyy-MM-dd"))
                .withColumn("txn_date", F.to_date(F.col("txn_date"), "yyyy-MM-dd"))
                .withColumn("_processed_at", F.current_timestamp())
            )
            fct_tbl = DeltaTable.forName(spark, "silver.fct_redemptions")
            (
                fct_tbl.alias("t")
                .merge(fct_incoming.alias("s"), "t.txn_id = s.txn_id")
                .whenMatchedUpdateAll(condition="s.feed_date >= t.feed_date")
                .whenNotMatchedInsertAll()
                .execute()
            )

        # Materialize joined snapshot alongside gold.vw_redemptions_enriched
        spark.table("gold.vw_redemptions_enriched").write.format("delta").mode(
            "overwrite"
        ).saveAsTable("gold.redemptions_enriched_snapshot")


def main() -> None:
    parser = argparse.ArgumentParser(description="SkyPoints Databricks Delta Pipeline")
    parser.add_argument("--demo", action="store_true", help="Run Day 1 + Day 2 sample batches")
    parser.add_argument("--feed-date", help="Feed date (YYYY-MM-DD)")
    parser.add_argument("--members", nargs="*", default=[], help="Member flat/CSV files")
    parser.add_argument("--redemptions", nargs="*", default=[], help="Redemption JSON files")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("SkyPointsLoyaltyPipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )

    fixtures_dir = PROJECT_ROOT / "tests" / "fixtures"
    if args.demo or not args.feed_date:
        run_databricks_batch(
            spark,
            feed_date="2024-01-15",
            member_files=[fixtures_dir / "members_day1.txt"],
            redemption_files=[fixtures_dir / "redemptions_day1.json"],
        )
        run_databricks_batch(
            spark,
            feed_date="2024-01-16",
            member_files=[fixtures_dir / "members_day2.txt"],
            redemption_files=[fixtures_dir / "redemptions_day2.json"],
        )
        return

    if not args.members and not args.redemptions:
        landing_dir = PROJECT_ROOT / "data" / "landing"
        archive_dir = PROJECT_ROOT / "data" / "archive"
        m_files, r_files = discover_landing_files(landing_dir)
        run_databricks_batch(
            spark,
            feed_date=args.feed_date,
            member_files=m_files,
            redemption_files=r_files,
        )
        archive_processed_files(m_files + r_files, archive_dir, args.feed_date)
        return

    run_databricks_batch(
        spark,
        feed_date=args.feed_date,
        member_files=[Path(p) for p in args.members],
        redemption_files=[Path(p) for p in args.redemptions],
    )


if __name__ == "__main__":
    main()
