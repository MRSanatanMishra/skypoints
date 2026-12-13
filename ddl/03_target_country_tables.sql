-- ============================================================================
-- Layer: GOLD (Canonical Member State & Per-Country Target Tables)
-- Engine: Databricks SQL / Delta Lake
-- Purpose: Maintain latest-record-wins global state and materialize country-
--          specific tables (Table_India, Table_USA, etc.) plus redemption join.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Canonical Current Member State (Single Source of Truth)
-- Design notes:
--   * Solves two scale bottlenecks of physical per-country tables:
--     1) Enables O(1) detection of country moves before deleting from the
--        member's previous Table_<Country>.
--     2) Provides a single table to join against silver.fct_redemptions
--        without UNION ALL across 195+ country tables.
CREATE TABLE IF NOT EXISTS gold.dim_members_current (
    member_id          STRING    NOT NULL,
    member_name        STRING    NOT NULL,
    enrollment_date    DATE      NOT NULL,
    last_flight_date   DATE,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country_code       STRING    NOT NULL,
    country_name       STRING    NOT NULL,
    target_table       STRING    NOT NULL,
    post_code          INT,
    dob                DATE,
    age                INT,
    stale_member       BOOLEAN   NOT NULL,
    is_active          STRING,
    account_type       STRING,
    last_feed_date     DATE      NOT NULL,
    _updated_at        TIMESTAMP NOT NULL
)
USING DELTA
CLUSTER BY (country_name, member_id)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'       = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);

-- 2. Country-Specific Target Tables (Per Requirement: Table_India, etc.)
-- Note: In production PySpark, new countries from configs/country_mapping.json
--       are provisioned dynamically via CREATE TABLE IF NOT EXISTS using this
--       identical schema template.

CREATE TABLE IF NOT EXISTS gold.Table_India (
    member_id          STRING    NOT NULL,
    member_name        STRING    NOT NULL,
    enrollment_date    DATE      NOT NULL,
    last_flight_date   DATE,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country_code       STRING    NOT NULL,
    post_code          INT,
    dob                DATE,
    age                INT,
    stale_member       BOOLEAN   NOT NULL,
    is_active          STRING,
    account_type       STRING,
    last_feed_date     DATE      NOT NULL,
    _updated_at        TIMESTAMP NOT NULL
)
USING DELTA
CLUSTER BY (member_id);

CREATE TABLE IF NOT EXISTS gold.Table_USA LIKE gold.Table_India;
CREATE TABLE IF NOT EXISTS gold.Table_Philippines LIKE gold.Table_India;
CREATE TABLE IF NOT EXISTS gold.Table_Canada LIKE gold.Table_India;
CREATE TABLE IF NOT EXISTS gold.Table_Australia LIKE gold.Table_India;

-- 3. Enriched Redemption Analytics View (Deliverable 4 Join)
-- Design notes:
--   * LEFT JOIN preserves redemption facts even if a member profile arrives
--     late (flags is_orphan_member = TRUE for reconciliation).
CREATE OR REPLACE VIEW gold.vw_redemptions_enriched AS
SELECT
    r.txn_id,
    r.member_id,
    r.feed_date,
    r.txn_date,
    r.partner,
    r.miles_redeemed,
    r.status,
    m.member_name,
    m.tier_code,
    m.country_code,
    m.country_name,
    m.state,
    m.age,
    m.stale_member,
    m.is_active,
    (m.member_id IS NULL) AS is_orphan_member
FROM silver.fct_redemptions r
LEFT JOIN gold.dim_members_current m
    ON r.member_id = m.member_id;
