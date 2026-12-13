# SkyPoints Loyalty Platform — Architecture & Design Decisions

## 1. End-to-End Medallion Flow

```mermaid
flowchart LR
    A["data/landing/ (Flat File |H|/|D| & Partner CSVs)"] --> B["Bronze: raw_member_profiles (All STRING)"]
    C["data/landing/ (Partner JSON Redemptions)"] --> D["Bronze: raw_redemption_feeds (raw_payload STRING)"]
    B -->|Archive on Success| AR["data/archive/&lt;feed_date&gt;/"]
    D -->|Archive on Success| AR
    B --> E["Silver Validation Gate (src/validation/)"]
    D --> E
    E -->|Invalid / Schema Drift| Q["Silver: err_quarantine (Error Codes + Raw Row)"]
    E -->|Valid + Age & Stale_Member| S["Silver: stg_members"]
    E -->|Valid Flattened Items| F["Silver: fct_redemptions (Merged on txn_id)"]
    S -->|Latest Record Wins + Move Cleanup| G["Gold: dim_members_current"]
    G -->|Sync Partitioned Targets| H["Gold: Table_India, Table_USA, Table_<Country>"]
    G -->|History Audit| M["Silver: member_country_history"]
    F -->|LEFT JOIN on member_id| J["Gold: vw_redemptions_enriched"]
    G --> J
```

---

## 2. Architecture Decision Records (ADRs)

### ADR-1: Canonical `dim_members_current` + Synced `Table_<Country>` Targets
- **Problem:** The assessment requires splitting members into per-country physical tables (`Table_India`, `Table_USA`, etc.) while also supporting **country moves** (Deliverable 3) and **joining JSON redemptions back to member profiles** (Deliverable 4). Querying or moving across dozens of isolated physical tables requires expensive `UNION ALL` scans and multi-table deletes.
- **Decision:** Maintain a single canonical Delta table, `gold.dim_members_current` (`CLUSTER BY (country_name, member_id)` with `target_table` stored), alongside the materialized `gold.Table_<Country>` tables.
- **Benefit:**
  1. Country moves are detected in $O(1)$ by joining the incoming batch against `gold.dim_members_current` on `member_id` before deleting from only the affected `old_target_table`.
  2. Redemption joins query one table (`gold.dim_members_current`) instead of unioning every country table.

### ADR-2: "Latest Record Wins" & Country Move Semantics
- **Within a batch:** `deduplicate_staging_members` (`src/transform/member_merge.py`) and `Window.partitionBy("member_id")` (`src/transform/spark_transforms.py`) rank records by `(feed_date DESC, last_flight_date DESC, enrollment_date DESC)`.
- **Across daily batches:** Delta `MERGE` only updates when `s.feed_date >= t.last_feed_date`, preventing out-of-order replays of older feeds from overwriting newer country or tier state.
- **When a member moves countries (`old_target_table != new_target_table`):**
  - The member's row is **removed** from the old `Table_<OldCountry>` so a member never appears active in two countries simultaneously.
  - An immutable audit record is appended to `member_country_history` (local) / tracked via Delta Change Data Feed (`delta.enableChangeDataFeed = true`), preserving full movement history.

### ADR-3: Designing for Millions of Records / Day
- **Lossless Bronze Landing:** `ddl/01_raw_landing.sql` stores all incoming fields as `STRING` partitioned by `_feed_date`. Corrupted dates or schema drift never abort ingestion of millions of valid rows.
- **Row-Level Quarantine:** Bad rows are diverted to `silver.err_quarantine` with `rule_code`, `error_reason`, and `raw_record` instead of failing the batch.
- **Incremental `MERGE` & Clustering:** Instead of full-table overwrites, Gold tables use Delta `MERGE INTO` with **Liquid Clustering** (`CLUSTER BY (country_name, member_id)` on `dim_members_current`, `CLUSTER BY (feed_date, member_id)` on `fct_redemptions`) and `delta.autoOptimize` enabled.
- **Dual Execution Modes (Zero-Infra Local + Production Databricks):**
  - Shared ingestion and validation contracts (`src/ingest/`, `src/validation/`, `configs/`) stay in portable Python.
  - `src/local_pipeline.py` runs end-to-end offline on any laptop for fast unit tests and live demos.
  - `src/databricks_pipeline.py` + `src/transform/spark_transforms.py` execute the exact same pipeline using PySpark DataFrames, `explode()`, and `DeltaTable.merge(...)`.

### ADR-4: Flattening JSON Redemptions & Joining to Member Profiles (Deliverable 4)
1. **Flatten & Deduplicate:** The nested `redemptions[]` array is unnested (`explode()` in Spark / envelope expansion in Python) into `silver.fct_redemptions` (`txn_id`, `member_id`, `feed_date`, `txn_date`, `partner`, `miles_redeemed`, `status`). Merging on `txn_id` (`s.feed_date >= t.feed_date`) handles status transitions such as `PENDING` → `COMPLETED` idempotently.
2. **Join Strategy:** `gold.vw_redemptions_enriched` performs a **`LEFT JOIN`** from `silver.fct_redemptions` to `gold.dim_members_current` on `member_id`:
   - Preserves financial mileage transactions even when a member profile arrives late (`is_orphan_member = TRUE` flags unmatched records for reconciliation).
   - Gives every redemption the member's current `country_name`, `tier_code`, `age`, and `stale_member` status without scanning per-country tables.
   - At high skew on Databricks, adaptive query execution (AQE) skew join handling or `member_id` salting keeps the `fct_redemptions ⋈ dim_members_current` join balanced.

---

## 3. Data Quality Anomalies & Spec Gaps Caught

| Observed Issue in Assessment Samples | Where Caught | Validation Rule / Fix |
| :--- | :--- | :--- |
| Spec marks `Member_Name` as `Key Column = Y` instead of `Member_Id` | `configs/schemas.json`, `validators.py` | Enforces `DUPLICATE_MEMBER_ID` on `Member_Id`; allows distinct members with identical names (`Sam`). |
| Spec lists 11 columns (`Post_Code`), flat file has 10 data columns + `H`/`D` marker | `readers.py` (`read_member_flat_file`) | Strips outer pipes cleanly, adapts to 10-col header, treats `Post_Code` as nullable. |
| Mixed date formats (`YYYYMMDD` vs `MMDDYYYY` for `DOB`) & stripped zero (`3051985`) | `date_parser.py` (`parse_date_strict`) | Explicit per-column formats; flags non-8-digit numeric dates (`3051985`, `6152022`, `1052022`) as `AMBIGUOUS_OR_UNPADDED_DATE`. |
| Invalid calendar date (`2021-13-13`) & literal `'NULL'` string | `date_parser.py` | Normalizes `'NULL'`/`N/A` to `None`; rejects invalid calendar dates as `INVALID_DATE`. |
| Staging table typo (`County`) & silent `Agent_Name` drop after row 1 | `ddl/02_staging_and_quarantine.sql`, `validators.py` | Standardizes column naming (`country_raw`/`country_code`/`country_name`) and emits `DATA_COMPLETENESS_ALERT` when `Agent_Name` drops to 0% populated. |
| Mixed country formats (`IND`, `USA`, `PHIL`, `AU`) | `configs/country_mapping.json`, `validators.py` | Canonical map routes all aliases to `Table_<Country>`; unmapped codes quarantined as `UNKNOWN_COUNTRY_CODE`. |
| Schema-drifted partner CSV/XLSX headers (`Unique ID`, `Tier Type`, `Individual or Corporate`) & missing `Country` | `readers.py` (`PARTNER_CSV_ALIASES`, `read_partner_xlsx`, `_infer_country_from_filename`) | Normalizes case/whitespace aliases, parses `.xlsx` workbooks, infers `Country` from filename stems (`USA.csv`, `IND.csv`, `AUS.xlsx`), scopes local IDs (`USA-1`, `IND-1`, `AUS-1`) to prevent cross-file collisions, and flags unexpected extra columns (`SCHEMA_DRIFT_EXTRA_COLUMNS`). |
| Chronological & domain violations | `validators.py` | Quarantines `FUTURE_ENROLLMENT_DATE`, `FLIGHT_BEFORE_ENROLLMENT`, `INVALID_DOB_RANGE` (`age` outside `0..120`), `INVALID_TIER_CODE`, `INVALID_MILES_REDEEMED` (`<= 0`), `FUTURE_TXN_DATE` (`txn_date > feed_date`), and `DUPLICATE_TXN_ID`. |
