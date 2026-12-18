# UK Rates & FX Pipeline

Work in progress: a pipeline for ECB FX reference rates and Bank of England yield curves on Databricks.

**Built so far:** daily automated ingestion of ECB euro FX reference rates through Bronze → Silver → Gold Delta tables, with automated data quality checks logged to a results table.

## Status

| Part | Description | Status |
|---|---|---|
| A | Fetch script: download raw ECB data + manifest | ✅ |
| B | Databricks setup: catalog, schemas, landing Volume | ✅ |
| C | Scheduled ingestion via GitHub Actions + backfill | ✅ |
| D | Bronze: Auto Loader into Delta, with reconciliation | ✅ |
| E | Silver: typed, de-duplicated rates | ✅ |
| F | Gold: GBP cross rates, returns, volatility | ✅ |
| G | Data quality checks | ✅ First version, two findings under investigation |
| H | Tests: break the data on purpose, prove each check catches it | Next |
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
BRONZE  fx.bronze.ecb_exr_raw, fx.bronze.ecb_exr_manifests
        │  cast, clean, de-duplicate, MERGE
        ▼
SILVER  fx.silver.fx_rates
        │  full rebuild
        ▼
GOLD    fx.gold.gbp_rates, fx.gold.gbp_returns
        │
        ▼
DQ      fx.dq.dq_results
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

The default window is 10 days rather than 1, so a missed run or a temporary API outage is picked up by the next run. The overlap is removed in Silver.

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

- Runs **Monday–Friday at 15:30 UTC**, after the ECB publishes at around 16:00 CET
- Can be run manually from the Actions tab with optional start/end dates, used for backfills
- Uploads the run folder to `/Volumes/fx/bronze/landing/ecb_exr/` with the Databricks CLI
- Databricks credentials are stored as GitHub repository secrets
- A failed fetch (exit code 1) fails the workflow; a weekend/holiday range uploads nothing and succeeds

**Backfilled so far:** 2025-01-01 → 2026-12-17.

## 3. Bronze (`notebooks/bronze_ecb_exr`)

Auto Loader loads every new file from the landing Volume into two Delta tables. Its checkpoint records which files have been processed, so **each file is loaded exactly once**, however many times the job runs.

| Table | Contents |
|---|---|
| `fx.bronze.ecb_exr_raw` | Every row of every `raw.csv`, all columns kept as strings, untouched |
| `fx.bronze.ecb_exr_manifests` | One row per run, from `manifest.json` |

Lineage columns on every row: `_source_file` (exact file), `_run_id` (run folder, linking to the manifest), `_ingested_at` (when Bronze loaded it).

Bronze deliberately keeps duplicates: because of the 10-day window, the same day can appear in several runs. 15,335 Bronze rows cover 14,813 unique currency/date pairs.

## 4. Silver (`notebooks/silver_fx_rates`)

`fx.silver.fx_rates`: **one row per currency per working day**, with an explicit schema.

| Column | Type | Notes |
|---|---|---|
| `rate_date` | DATE | NOT NULL |
| `currency` | STRING | NOT NULL |
| `rate_per_eur` | DECIMAL(18,6) | NOT NULL; units of currency per 1 EUR. Decimal rather than double so values are exact |
| `obs_status` | STRING | ECB observation status |
| `source_run_id` | STRING | Which download this row came from |
| `updated_at` | TIMESTAMP | When Silver last wrote it |

How it's built:
1. Read Bronze, keep 5 columns, cast to proper types. Rows missing a date, currency or rate are dropped and the count is logged (currently 0).
2. **De-duplicate:** for each currency/date, keep the copy from the **most recent run**, using a `ROW_NUMBER()` window ordered by run ID. Run IDs are UTC timestamps, so they sort in time order.
3. **MERGE** into Silver on `(rate_date, currency)`: new pairs are inserted, changed rates or statuses are updated, identical rows are left alone.

Bronze is re-read in full each run. At this volume that takes seconds, and the MERGE keeps it idempotent.

**Verified:** 15,335 Bronze rows → **14,813** Silver rows (first load: 14,813 inserted, 0 updated). Re-running inserts and updates nothing. Spot check: AUD on 2026-12-01 = 1.640300, matching the raw file.

## 5. Gold (`notebooks/gold_fx`)

Both Gold tables are **rebuilt in full each run** (`CREATE OR REPLACE TABLE ... AS SELECT`). They're entirely derived from Silver, and rolling windows depend on neighbouring days, so recomputing is simpler than merging and can't drift out of sync.

**`fx.gold.gbp_rates`**: every currency quoted **per 1 GBP**.
- Cross rate: `(X per EUR) ÷ (GBP per EUR)`, computed by joining Silver to itself on date
- EUR is added as a currency: `1 ÷ (GBP per EUR)`
- 14,813 rows, 30 currencies (29 + EUR, excluding GBP itself)

**`fx.gold.gbp_returns`**: daily moves and volatility.

| Column | Meaning |
|---|---|
| `log_return` | `ln(today ÷ previous working day)`. Null on each currency's first day (30 nulls, verified) |
| `vol_20d` | Standard deviation of the last 20 daily log returns; null until 20 returns exist |
| `vol_20d_annualised` | `vol_20d × √252`, the standard way volatility is quoted |

Log returns are used because they add up over time and treat up and down moves symmetrically.

Average annualised volatility, 2025–26: **GBP/EUR 3.7%, GBP/USD 6.6%, GBP/JPY 7.6%**. The ordering matches expectations: sterling moves least against the euro.

## 6. Data quality (`notebooks/dq_fx`)

Each check is a query that returns the **failing** rows; no rows means a pass. Every run appends one row per check to `fx.dq.dq_results` (check name, table, severity, pass/fail, failing count, up to 5 example rows), so there's a full history of data quality over time.

**Error**-level failures stop the job. **Warnings** are logged for investigation.

| Check | Severity | What it catches |
|---|---|---|
| `bronze_reconciliation` | error | A file only partly loaded: Bronze rows per run ≠ manifest `row_count` |
| `silver_unique_keys` | error | Duplicate currency/date pairs |
| `silver_positive_rates` | error | Zero or negative rates |
| `silver_freshness` | error | Latest data more than 5 days old: the pipeline has stopped |
| `silver_missing_working_days` | error | A currency missing on a TARGET working day while active |
| `silver_unexpected_dates` | warning | Data on a weekend or TARGET holiday |
| `silver_discontinued_currencies` | warning | A currency that has stopped being published, reported once rather than as a daily gap |
| `silver_stale_rates` | warning | The same rate three working days in a row |
| `gold_unique_keys` | error | Duplicates in the GBP rates |
| `gold_return_outliers` | warning | A daily move more than 5× the previous day's 20-day volatility (yesterday's vol is used so today's move can't inflate its own threshold) |

**TARGET calendar:** the ECB doesn't publish on weekends or TARGET closing days (1 Jan, Good Friday, Easter Monday, 1 May, 25–26 Dec). The calendar is generated in code, with Easter calculated by the anonymous Gregorian algorithm, so the gap check never flags a legitimate holiday.

**Latest results:** all error-level checks pass.

| Warning | Result | Status |
|---|---|---|
| `silver_discontinued_currencies` | 1: BGN, last published 2025-12-31 | Expected: Bulgaria adopted the euro on 1 Jan 2026 |
| `silver_stale_rates` | 319 rows | Under investigation. Most are BGN, which was pegged to the euro at a fixed rate, so the check needs to exclude pegged currencies. The remainder still to be identified |
| `gold_return_outliers` | 28 rows | Under investigation: checking whether they cluster on specific dates (real market events) or are isolated (possible data errors) |

## Data notes

**Source:** ECB Data Portal SDMX API, dataset `EXR`, series key `D..EUR.SP00.A` (daily euro reference rates, all currencies).

**Findings:**

- **Unrecognised parameters are silently ignored.** Sending `startperiod` instead of `startPeriod` returned a 200 with the full history since 1999 instead of an error. A successful status code doesn't mean the data is what was asked for.
- **Weekend and holiday ranges return 200 with only a header row**, not an error. The script treats this as "no new data" and exits 0.
- **An invalid dataset returns `<FILL IN>`**, treated as a failure without retrying.
- **The API is sometimes slow.** Requests took over 30 seconds. The script uses a 90-second read timeout and retries timeouts and 5xx errors up to 3 times with backoff (5s, then 10s). 4xx errors are not retried.
- **Published rates are stable.** Across overlapping downloads, no currency/date has ever had two different values.
- **All observations have status `A` (normal) and no rates are empty.**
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
│   ├── bronze_ecb_exr
│   ├── silver_fx_rates
│   ├── gold_fx
│   └── dq_fx
├── src/
│   └── ingest/
│       └── fetch_ecb.py
├── requirements.txt
└── README.md
```