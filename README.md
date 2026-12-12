# SkyPoints Global Loyalty Data Pipeline

Production-oriented Medallion (**Bronze -> Silver -> Gold**) data engineering pipeline built for the **SkyPoints** global airline loyalty program (Databricks / PySpark + Delta Lake architecture, runnable locally).

## Architecture Overview

- **Bronze (`data/bronze`)**: Raw landing zone mirroring ADLS Gen2 / API drops (`|H|`/`|D|` member profile flat files, partner CSV variants, and nested JSON redemption feeds).
- **Silver (`data/silver`)**: Validated, deduplicated, schema-standardized tables with derived columns (`Age`, `Stale_Member`), flattened redemption facts, and a **Quarantine** table for malformed/anomalous rows.
- **Gold (`data/gold`)**: Canonical `dim_members_current` + country-specific target tables (`Table_India`, `Table_USA`, etc.) maintained via **latest-record-wins** `MERGE` and cross-country move cleanup.

## Repository Structure

```text
skypoints/
├── configs/        # Country normalization & source schema profiles
├── data/
│   ├── sample/     # Assessment sample flat files, partner CSVs & JSON feeds
│   ├── bronze/     # Local raw landing layer (gitignored runtime output)
│   ├── silver/     # Local validated staging & quarantine (gitignored)
│   └── gold/       # Local country target tables (gitignored)
├── ddl/            # Spark SQL / Delta Lake table DDLs (Raw, Staging, Targets)
├── docs/           # Architecture Decision Records (ADRs) & join specs
├── src/
│   ├── ingest/     # Flat-file, partner CSV & JSON feed readers
│   ├── transform/  # Derived fields, country split, latest-wins & JSON flatten
│   ├── validation/ # Mandatory, uniqueness, date & business-rule gates
│   └── utils/      # Spark/config helpers
└── tests/          # Unit and end-to-end pipeline tests
```
