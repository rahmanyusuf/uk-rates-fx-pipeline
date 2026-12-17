# UK Rates & FX Pipeline

Work in progress: a pipeline for ECB FX reference rates and Bank of England yield curves on Databricks.

**Built so far:** daily automated ingestion of ECB euro FX reference rates into a Bronze Delta table, with lineage and row-count reconciliation against each download.

## Status

| Part | Description | Status |
|---|---|---|
| A | Fetch script: download raw ECB data + manifest | ✅ |
| B | Databricks setup: catalog, schemas, landing Volume | ✅ |
| C | Scheduled ingestion via GitHub Actions + backfill | ✅ |
| D | Bronze: Auto Loader into Delta, with reconciliation | ✅ |
| E | Silver: typed, de-duplicated rates | Next |
| F | Gold: GBP cross rates, returns, volatility | |
| G | Data quality checks | |
| H | Tests | |
| I | Orchestration with Databricks Asset Bundles | |

## Architecture

```
ECB Data Portal API
        │
        ▼
GitHub Actions (weekdays 15:30 UTC)
  └─ src/ingest/fetch_ecb.py  →  raw.csv + manifest.json
        │  databricks fs cp
        ▼
Unity Catalog Volume  /Volumes/fx/bronze/landing/ecb_exr/<run_id>/
        │  Auto Loader
        ▼
fx.bronze.ecb_exr_raw          fx.bronze.ecb_exr_manifests
```

### Why the fetch runs outside Databricks

Databricks Free Edition only allows outbound requests to an allowlist of domains. From a notebook, both `data-api.ecb.europa.eu` and `www.bankofengland.co.uk` failed with DNS resolution errors. The fetch therefore runs as a plain Python script on GitHub Actions, which uploads the files into a Unity Catalog Volume for Databricks to process.

## 1. Fetch (`src/ingest/fetch_ecb.py`)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python src/ingest/fetch_ecb.py                                       # last 10 days to today
python src/ingest/fetch_ecb.py --start 2026-11-01 --end 2026-11-30   # specific range
python src/ingest/fetch_ecb.py --help
```

The default window is 10 days rather than 1, so a missed run or a temporary API outage is picked up by the next run. The overlap is removed downstream.

| Exit code | Meaning |
|---|---|
| `0` | Data saved, or no data for the range (weekend/holiday) |
| `1` | Request failed: client error, or server errors/timeouts after all retries |

Each run writes to its own folder named by UTC run time, so raw data is never overwritten:

```
out/ecb_exr/20261217T182615Z/
├── raw.csv         # exact bytes returned by the API, untouched
└── manifest.json   # source_url, fetched_at_utc, http_status,
                    # start/end_period, row_count, sha256
```

## 2. Scheduled ingestion (`.github/workflows/ingest_ecb.yml`)

- Runs automatically **Monday–Friday at 15:30 UTC**, after the ECB publishes at around 16:00 CET
- Can be run manually from the Actions tab with optional start/end dates, used for backfills
- Uploads the run folder to `/Volumes/fx/bronze/landing/ecb_exr/` with the Databricks CLI
- Databricks credentials are stored as GitHub repository secrets
- A failed fetch (exit code 1) fails the workflow, which sends a notification; a weekend/holiday range uploads nothing and succeeds

**Backfilled so far:** 2025-01-01 → 2026-12-17.

## 3. Bronze (`notebooks/bronze_ecb_exr`)

Auto Loader loads every new file from the landing Volume into two Delta tables. Its checkpoint records which files have been processed, so **each file is loaded exactly once**, however many times the job runs.

| Table | Contents |
|---|---|
| `fx.bronze.ecb_exr_raw` | Every row of every `raw.csv`, all columns kept as strings, untouched |
| `fx.bronze.ecb_exr_manifests` | One row per run, from `manifest.json` |

Lineage columns added to every row:

| Column | Purpose |
|---|---|
| `_source_file` | Exact file the row came from |
| `_run_id` | Run folder (e.g. `20261217T182615Z`), linking each row to its manifest |
| `_ingested_at` | When Bronze loaded the row |

**Reconciliation:** for every run, the number of rows loaded into Bronze is compared with the `row_count` recorded in the manifest at download time. All runs match.

**Re-run test:** running the Auto Loader job a second time loads zero new rows.

Bronze deliberately keeps duplicates: because of the 10-day window, the same day can appear in several runs. Currently 15,335 Bronze rows cover 14,813 unique currency/date pairs. De-duplication happens in Silver.

## Data notes

**Source:** ECB Data Portal SDMX API, dataset `EXR`, series key `D..EUR.SP00.A` (daily euro reference rates, all currencies).

**Key columns:** `CURRENCY`, `TIME_PERIOD` (YYYY-MM-DD), `OBS_VALUE` (units of currency per 1 EUR), `OBS_STATUS`. The rest is series metadata.

**Findings:**

- **Unrecognised parameters are silently ignored.** Sending `startperiod` instead of `startPeriod` returned a 200 with the full history since 1999 instead of an error. A successful status code doesn't mean the data is what was asked for.
- **Weekend and holiday ranges return 200 with only a header row**, not an error. The script treats this as "no new data" and exits 0.
- **An invalid dataset returns `<FILL IN>`**, treated as a failure without retrying.
- **The API is sometimes slow.** Requests took over 30 seconds. The script uses a 90-second read timeout and retries timeouts and 5xx errors up to 3 times with backoff (5s, then 10s). 4xx errors are not retried.
- **Row counts match the TARGET calendar exactly.** Expected rows = TARGET working days × active currencies:

| Range | Working days | Currencies | Expected | Actual |
|---|---|---|---|---|
| Nov 2026 | 21 | 29 | 609 | 609 |
| 2025 | 255 | 30 | 7,650 | 7,650 |
| 2026 to 17 Dec | 247 | 29 | 7,163 | 7,163 |

- **Currencies change over time.** 30 currencies were published in 2025 and 29 in 2026: the Bulgarian lev was removed when Bulgaria adopted the euro on 1 January 2026.

## Project structure

```
├── .github/
│   └── workflows/
│       └── ingest_ecb.yml
├── notebooks/
│   └── bronze_ecb_exr
├── src/
│   └── ingest/
│       └── fetch_ecb.py
├── requirements.txt
└── README.md
```