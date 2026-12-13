# Landing Zone (`data/landing/`)

Drop new daily input files here before running the pipeline:

- **Member profile flat files** (`.txt`, pipe-delimited `|H|`/`|D|`), **partner CSVs** (`.csv`), or **Excel workbooks** (`.xlsx`, e.g., `AUS.xlsx`)
- **Partner redemption feeds** (`.json`)

Then run:

```powershell
python -m src.local_pipeline --feed-date YYYY-MM-DD
```

After processing, all ingested files are automatically moved to `data/archive/<feed_date>/` so they are never re-processed on subsequent runs.
