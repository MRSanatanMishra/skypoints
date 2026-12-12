-- ============================================================================
-- Layer: BRONZE (Raw / Landing)
-- Engine: Databricks SQL / Delta Lake
-- Purpose: Land daily flat files, partner CSV variants, and raw JSON feeds
--          losslessly as strings before validation or type coercion.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;

-- 1. Raw Member Profile Flat File & Partner CSV Landing Table
-- Design notes:
--   * All business columns are stored as STRING in Bronze so malformed values
--     (e.g., '2021-13-13', stripped DOB '3051985', literal 'NULL') never break
--     file ingestion and can be routed cleanly to Silver quarantine.
--   * Includes optional `post_code` (present in spec table, omitted in sample
--     |H|/|D| file) and `account_type` (`Individual or Corporate` in partner CSV).
CREATE TABLE IF NOT EXISTS bronze.raw_member_profiles (
    record_type        STRING    COMMENT 'H = Header, D = Detail, CSV = Partner feed',
    member_name        STRING,
    member_id          STRING,
    enrollment_date    STRING,
    last_flight_date   STRING,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country            STRING,
    post_code          STRING    COMMENT 'Nullable: in 11-col spec, omitted in 10-col flat file',
    dob                STRING,
    is_active          STRING,
    account_type       STRING    COMMENT 'Optional partner field: I = Individual, C = Corporate',
    _source_format     STRING    NOT NULL COMMENT 'Source profile identifier',
    _source_file       STRING    NOT NULL,
    _feed_date         DATE      NOT NULL,
    _row_number        BIGINT    NOT NULL,
    _ingested_at       TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (_feed_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);

-- 2. Raw Partner JSON Redemption Feed Landing Table
-- Design notes:
--   * Stores the original JSON payload per feed drop/API message so schema
--     evolution in nested partner fields never drops raw transactions.
CREATE TABLE IF NOT EXISTS bronze.raw_redemption_feeds (
    member_id          STRING,
    feed_date          STRING,
    raw_payload        STRING    NOT NULL COMMENT 'Original JSON document for replayability',
    _source_file       STRING    NOT NULL,
    _feed_date         DATE      NOT NULL,
    _ingested_at       TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (_feed_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);
