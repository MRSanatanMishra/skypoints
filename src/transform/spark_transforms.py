"""Databricks PySpark & Delta Lake production transformations.

Mirrors the local Python state logic in PySpark + Delta `MERGE` syntax so the
exact Medallion transformations scale out to millions of records/day on
Databricks clusters without changing business rules.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def enrich_staging_members_spark(bronze_df: "DataFrame", feed_date_str: str) -> "DataFrame":
    """Compute derived `age` and `stale_member` columns in PySpark DataFrame API."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    feed_dt = F.to_date(F.lit(feed_date_str), "yyyy-MM-dd")
    enroll_dt = F.to_date(F.col("enrollment_date"), "yyyyMMdd")
    flight_dt = F.to_date(F.col("last_flight_date"), "yyyyMMdd")
    dob_dt = F.to_date(F.col("dob"), "MMddyyyy")

    staged = (
        bronze_df.filter(F.col("record_type") == F.lit("D"))
        .withColumn("enrollment_date", enroll_dt)
        .withColumn("last_flight_date", flight_dt)
        .withColumn("dob", dob_dt)
        .withColumn(
            "age",
            F.floor(F.months_between(feed_dt, F.col("dob")) / F.lit(12)).cast("int"),
        )
        .withColumn(
            "stale_member",
            F.when(F.col("last_flight_date").isNull(), F.lit(True))
            .otherwise(F.datediff(feed_dt, F.col("last_flight_date")) > F.lit(90)),
        )
        .withColumn("feed_date", feed_dt)
        .withColumn("_processed_at", F.current_timestamp())
    )

    # Latest record wins within the same ingestion batch
    win = Window.partitionBy("member_id").orderBy(
        F.col("feed_date").desc(),
        F.col("last_flight_date").desc_nulls_last(),
        F.col("enrollment_date").desc(),
    )
    return staged.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")


def merge_country_split_delta(
    spark: "SparkSession",
    stg_df: "DataFrame",
    country_table_names: list[str],
) -> None:
    """Apply latest-record-wins Delta MERGE across dim_members_current and Table_<Country>.

    When a member moves countries:
      1. Identify moved member_ids by comparing incoming `target_table` against
         existing `gold.dim_members_current`.
      2. Delete stale rows from previous `gold.Table_<Country>` tables.
      3. MERGE incoming records into `gold.dim_members_current` and each target
         `gold.Table_<Country>`.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    dim_tbl = DeltaTable.forName(spark, "gold.dim_members_current")
    existing_df = spark.table("gold.dim_members_current").select(
        "member_id",
        F.col("target_table").alias("old_target_table"),
        F.col("last_feed_date").alias("existing_feed_date"),
    )

    # Detect country moves where incoming feed is at least as recent as current state
    moved_df = (
        stg_df.alias("s")
        .join(existing_df.alias("e"), on="member_id", how="inner")
        .filter(
            (F.col("s.feed_date") >= F.col("e.existing_feed_date"))
            & (F.col("s.target_table") != F.col("e.old_target_table"))
        )
        .select("member_id", "old_target_table")
        .cache()
    )

    # 1. Remove moved members from old country tables
    for tbl_name in country_table_names:
        old_ids_for_tbl = moved_df.filter(F.col("old_target_table") == F.lit(tbl_name)).select("member_id")
        if not old_ids_for_tbl.isEmpty():
            country_delta = DeltaTable.forName(spark, f"gold.{tbl_name}")
            (
                country_delta.alias("t")
                .merge(old_ids_for_tbl.alias("d"), "t.member_id = d.member_id")
                .whenMatchedDelete()
                .execute()
            )
    moved_df.unpersist()

    # 2. Upsert into canonical gold.dim_members_current (latest feed wins)
    (
        dim_tbl.alias("t")
        .merge(stg_df.alias("s"), "t.member_id = s.member_id")
        .whenMatchedUpdateAll(condition="s.feed_date >= t.last_feed_date")
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 3. Upsert each country slice into gold.Table_<Country>
    for tbl_name in country_table_names:
        slice_df = stg_df.filter(F.col("target_table") == F.lit(tbl_name))
        if not slice_df.isEmpty():
            spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{tbl_name} LIKE gold.Table_India")
            country_delta = DeltaTable.forName(spark, f"gold.{tbl_name}")
            (
                country_delta.alias("t")
                .merge(slice_df.alias("s"), "t.member_id = s.member_id")
                .whenMatchedUpdateAll(condition="s.feed_date >= t.last_feed_date")
                .whenNotMatchedInsertAll()
                .execute()
            )


def flatten_and_join_redemptions_spark(
    raw_json_df: "DataFrame",
    dim_members_df: "DataFrame",
) -> "DataFrame":
    """Flatten nested JSON redemptions[] via explode() and join to member profiles."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

    redemption_schema = StructType(
        [
            StructField("member_id", StringType(), True),
            StructField("feed_date", StringType(), True),
            StructField(
                "redemptions",
                ArrayType(
                    StructType(
                        [
                            StructField("txn_id", StringType(), True),
                            StructField("txn_date", StringType(), True),
                            StructField("partner", StringType(), True),
                            StructField("miles_redeemed", LongType(), True),
                            StructField("status", StringType(), True),
                        ]
                    )
                ),
                True,
            ),
        ]
    )

    parsed = raw_json_df.withColumn("doc", F.from_json(F.col("raw_payload"), redemption_schema))
    flattened = (
        parsed.select(
            F.col("doc.member_id").alias("member_id"),
            F.to_date(F.col("doc.feed_date"), "yyyyMMdd").alias("feed_date"),
            F.explode(F.col("doc.redemptions")).alias("r"),
        )
        .select(
            F.col("r.txn_id").alias("txn_id"),
            F.col("member_id"),
            F.col("feed_date"),
            F.to_date(F.col("r.txn_date"), "yyyyMMdd").alias("txn_date"),
            F.col("r.partner").alias("partner"),
            F.col("r.miles_redeemed").alias("miles_redeemed"),
            F.upper(F.col("r.status")).alias("status"),
        )
    )

    win = Window.partitionBy("txn_id").orderBy(F.col("feed_date").desc())
    deduped = flattened.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")

    return (
        deduped.alias("r")
        .join(dim_members_df.alias("m"), on="member_id", how="left")
        .select(
            "r.*",
            "m.member_name",
            "m.tier_code",
            "m.country_code",
            "m.country_name",
            "m.stale_member",
            F.col("m.member_id").isNull().alias("is_orphan_member"),
        )
    )
