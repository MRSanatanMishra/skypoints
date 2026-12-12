-- ============================================================================
-- Layer: SILVER (Staging, Quarantine & Flattened Facts)
-- Engine: Databricks SQL / Delta Lake
-- Purpose: Typed, validated member staging with derived columns (age,
--          stale_member), row-level quarantine, and flattened redemptions.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS silver;

-- 1. Validated & Enriched Member Staging Table
-- Design notes:
--   * Spec lists Member_Name as Key Column = Y; we correct this to enforce
--     member_id as the business key (unique per feed_date batch in staging).
--   * Fixes staging typo in spec ('County' -> country_raw / country_code / country_name).
--   * Adds derived columns: `age` (from dob) and `stale_member` (days since
--     last_flight_date > 90 relative to feed_date).
CREATE TABLE IF NOT EXISTS silver.stg_members (
    member_id          STRING    NOT NULL COMMENT 'Primary business key',
    member_name        STRING    NOT NULL,
    enrollment_date    DATE      NOT NULL,
    last_flight_date   DATE,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country_raw        STRING    NOT NULL,
    country_code       STRING    NOT NULL COMMENT 'Normalized ISO-3 country code',
    country_name       STRING    NOT NULL COMMENT 'Canonical country name (e.g., India)',
    target_table       STRING    NOT NULL COMMENT 'Resolved target table (e.g., Table_India)',
    post_code          INT,
    dob                DATE,
    age                INT       COMMENT 'Derived: completed years from dob as of feed_date',
    stale_member       BOOLEAN   NOT NULL COMMENT 'Derived: TRUE when datediff(feed_date, last_flight_date) > 90',
    is_active          STRING,
    account_type       STRING,
    feed_date          DATE      NOT NULL,
    _source_file       STRING    NOT NULL,
    _processed_at      TIMESTAMP NOT NULL
)
USING DELTA
CLUSTER BY (country_name, member_id)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);

-- 2. Data Quality Quarantine Table
-- Design notes:
--   * Captures rows failing mandatory, key-uniqueness, date-parsing, country
--     mapping, or domain validations without halting billion-row batches.
CREATE TABLE IF NOT EXISTS silver.err_quarantine (
    quarantine_id      STRING    NOT NULL,
    source_feed        STRING    NOT NULL COMMENT 'member_profile | redemption_json',
    record_key         STRING    COMMENT 'member_id or txn_id when available',
    rule_code          STRING    NOT NULL COMMENT 'e.g., INVALID_DATE, MISSING_MANDATORY, DUPLICATE_KEY',
    error_reason       STRING    NOT NULL,
    raw_record         STRING    NOT NULL,
    _source_file       STRING,
    _feed_date         DATE      NOT NULL,
    _quarantined_at    TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (_feed_date);

-- 3. Flattened & Deduplicated Mileage Redemption Transactions
-- Design notes:
--   * Parsed from nested redemptions[] JSON array; deduplicated on txn_id.
--   * Clustered by (feed_date, member_id) for fast profile joins at scale.
CREATE TABLE IF NOT EXISTS silver.fct_redemptions (
    txn_id             STRING    NOT NULL COMMENT 'Unique redemption transaction ID',
    member_id          STRING    NOT NULL,
    feed_date          DATE      NOT NULL,
    txn_date           DATE      NOT NULL,
    partner            STRING    NOT NULL,
    miles_redeemed     BIGINT    NOT NULL,
    status             STRING    NOT NULL COMMENT 'COMPLETED | PENDING | FAILED | CANCELLED',
    _source_file       STRING    NOT NULL,
    _processed_at      TIMESTAMP NOT NULL
)
USING DELTA
CLUSTER BY (feed_date, member_id)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);
