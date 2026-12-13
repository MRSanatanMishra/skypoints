# SkyPoints Global Loyalty Data Pipeline

Production-oriented Medallion (**Bronze → Silver → Gold**) data engineering pipeline for **SkyPoints**, built for **Databricks (PySpark + Delta Lake)** scale with a **zero-dependency local Python runner** for automated testing and live demonstration.

---

## Deliverables Checklist

| Deliverable | Implementation |
| :--- | :--- |
| **1. Raw, Staging & Country DDLs** | [01_raw_landing.sql](ddl/01_raw_landing.sql), [02_staging_and_quarantine.sql](ddl/02_staging_and_quarantine.sql), [03_target_country_tables.sql](ddl/03_target_country_tables.sql) |
| **2. Staging Enrichments (`Age`, `Stale_Member`)** | [validators.py](src/validation/validators.py) & [spark_transforms.py](src/transform/spark_transforms.py) (`stale_member` when `days since Last_Flight_Date > 90`) |
| **3. Country Split & "Latest Record Wins"** | [member_merge.py](src/transform/member_merge.py) & [spark_transforms.py](src/transform/spark_transforms.py) (moves delete stale rows from old `Table_<Country>` + log move history) |
| **4. JSON Redemption Flatten & Join** | [redemption_join.py](src/transform/redemption_join.py), [spark_transforms.py](src/transform/spark_transforms.py), `gold.vw_redemptions_enriched`, & [architecture.md](docs/architecture.md) |
| **5. Data Quality & Anomaly Quarantine** | [date_parser.py](src/validation/date_parser.py), [validators.py](src/validation/validators.py), & [readers.py](src/ingest/readers.py) |
| **6. Live Demo & Automated Tests** | [local_pipeline.py](src/local_pipeline.py) (`--demo`), [databricks_pipeline.py](src/databricks_pipeline.py), & [tests/](tests/) |

---

## Repository Structure

```text
skypoints/
├── configs/
│   ├── country_mapping.json              # Canonical country -> ISO3 -> Table_<Country> routing
│   └── schemas.json                      # Flat-file & JSON contracts (Member_Id as primary key)
├── data/
│   └── sample/                           # Day 1, Day 2, partner CSV drift & JSON sample feeds
├── ddl/
│   ├── 01_raw_landing.sql                # Bronze raw string & JSON payload Delta tables
│   ├── 02_staging_and_quarantine.sql     # Silver stg_members, err_quarantine, fct_redemptions
│   └── 03_target_country_tables.sql      # Gold dim_members_current, Table_<Country>, enriched view
├── docs/
│   └── architecture.md                   # ADRs, billion-row scaling, join design & data anomaly catalog
├── src/
│   ├── ingest/readers.py                 # Pipe flat-file, partner CSV & JSON feed readers
│   ├── validation/date_parser.py         # Strict date parsing (catches unpadded/invalid dates)
│   ├── validation/validators.py          # Mandatory, key uniqueness, domain & quarantine checks
│   ├── transform/member_merge.py         # Country-split latest-record-wins & move audit logic
│   ├── transform/redemption_join.py      # Redemption txn_id merge & LEFT JOIN to member profiles
│   ├── transform/spark_transforms.py     # Native PySpark + Delta Lake MERGE & explode() transforms
│   ├── local_pipeline.py                 # Runnable local Bronze -> Silver -> Gold CLI & demo
│   └── databricks_pipeline.py            # Databricks Spark job CLI entrypoint
└── tests/
    ├── test_validation_and_readers.py    # Unit tests for readers, dates & quarantine rules
    └── test_transformations_and_pipeline.py # Country moves, stale feeds, joins & idempotency
```

---

## Quickstart (Local Demo & Tests)

Requires **Python 3.12+** (zero extra packages needed for the local runner and test suite).

### 1. Run Automated Tests
```powershell
python -m unittest discover -s tests -v
```

### 2. Run the 2-Day Live Demo
```powershell
python -m src.local_pipeline --demo
```
This processes Day 1 (`2024-01-15`) and Day 2 (`2024-01-16`) sample feeds and writes inspectable outputs under `data/`:
- **Gold Country Tables:** `data/gold/Table_India.csv`, `data/gold/Table_USA.csv`, etc. (demonstrates member `223457` moving `Table_USA → Table_India` under latest-record-wins)
- **Canonical State & Enriched Redemptions:** `data/gold/dim_members_current.csv`, `data/gold/redemptions_enriched.csv` (demonstrates `RX10092` updating `PENDING → COMPLETED` and orphan `RX10099` flagged)
- **Quarantine Log & Move Audit:** `data/silver/err_quarantine.csv` (catches `2021-13-13` and missing `Member_Name`), `data/silver/member_country_history.csv`

### 3. Run on Databricks (PySpark + Delta Lake)
```bash
spark-submit -m src.databricks_pipeline --demo
# Or for a custom daily feed:
spark-submit -m src.databricks_pipeline --feed-date 2024-01-16 --members data/sample/members_day2.txt --redemptions data/sample/redemptions_day2.json
```

See [docs/architecture.md](docs/architecture.md) for full Architecture Decision Records (ADRs), billion-row scaling design, and the catalog of data issues caught from the assessment samples.
