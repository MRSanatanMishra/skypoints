# Landing Zone (`data/landing/`)

Drop new daily input files here before running the pipeline:

- **Member profile flat files** (`.txt`, pipe-delimited `|H|`/`|D|`) or **partner CSVs** (`.csv`)
- **Partner redemption feeds** (`.json`)

Then run:

```powershell
python -m src.local_pipeline --feed-date YYYY-MM-DD
```

After processing, all ingested files are automatically moved to `data/archive/<feed_date>/` so they are never re-processed on subsequent runs.
