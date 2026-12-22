# UK Rates & FX Pipeline

[![Ingest ECB FX](https://github.com/rahmanyusuf/uk-rates-fx-pipeline/actions/workflows/ingest_ecb.yml/badge.svg)](https://github.com/rahmanyusuf/uk-rates-fx-pipeline/actions/workflows/ingest_ecb.yml)
![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)
 
Work in progress: a pipeline for ECB FX reference rates and Bank of England yield curves on Databricks.
 
**Built so far:** a fully automated daily pipeline for ECB euro FX reference rates. It fetches the data, loads it through Bronze → Silver → Gold Delta tables, runs data quality checks and alerts on failure, every weekday with no manual steps. The data quality checks have their own tests.
 
## Status
 
| Part | Description | Status |
|---|---|---|
| A | Fetch script: download raw ECB data + manifest | ✅ |
| B | Databricks setup: catalog, schemas, landing Volume | ✅ |
| C | Scheduled ingestion via GitHub Actions + backfill | ✅ |
| D | Bronze: Auto Loader into Delta, with reconciliation | ✅ |
| E | Silver: typed, de-duplicated rates | ✅ |
| F | Gold: GBP cross rates, returns, volatility | ✅ |
| G | Data quality checks | ✅ |
| H | Tests for the data quality checks | ✅ |
| I | Orchestration: Databricks job defined as an Asset Bundle, triggered by GitHub Actions | ✅ |
| — | Bank of England yield curves | Planned |
 
## Architecture
 
```
ECB Data Portal API
        │
        ▼
GitHub Actions (weekdays 15:47 UTC)
  ├─ src/ingest/fetch_ecb.py  →  raw.csv + manifest.json
  ├─ databricks fs cp         →  Unity Catalog Volume
  └─ databricks jobs run-now  →  Databricks job (waits for it to finish)
                                        │
        ┌───────────────────────────────┘
        ▼
Databricks job: bronze → silver → gold → dq   (defined in databricks.yml + resources/)
        │
        ▼
BRONZE  fx.bronze.ecb_exr_raw, fx.bronze.ecb_exr_manifests   (Auto Loader)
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
 
If any step fails, including an error-level data quality check, the GitHub Actions run fails and sends a notification.
 
### Why the fetch runs outside Databricks
 
Databricks Free Edition only allows outbound requests to an allowlist of domains. From a notebook, both `data-api.ecb.europa.eu` and `www.bankofengland.co.uk` failed with DNS resolution errors. The fetch therefore runs as a plain Python script on GitHub Actions, which uploads the files into a Unity Catalog Volume and then triggers the Databricks job.
 
## 1. Fetch (`src/ingest/fetch_ecb.py`)
 
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
 
python src/ingest/fetch_ecb.py                                       # last 10 days to today
python src/ingest/fetch_ecb.py --start 2026-11-01 --end 2026-11-30   # specific range
python src/ingest/fetch_ecb.py --help
```
 
The default window is 10 days rather than 1, so a missed run or a temporary outage is picked up by the next run. The overlap is removed in Silver.
 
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
 
## 2. Orchestration (`.github/workflows/ingest_ecb.yml`)
 
GitHub Actions runs the whole pipeline **Monday–Friday at 15:47 UTC**, after the ECB publishes at around 16:00 CET:
 
1. Run the fetch script
2. Upload the run folder to `/Volumes/fx/bronze/landing/ecb_exr/` with the Databricks CLI
3. Trigger the Databricks job and **wait for it to finish**, so a failure anywhere in the pipeline fails the workflow
 
Details:
- Can be run manually from the Actions tab with optional start/end dates, used for backfills
- On a weekend/holiday range nothing is uploaded and the Databricks job is skipped
- Databricks credentials are stored as GitHub repository secrets; the job ID as a repository variable
- 30-minute timeout on the whole workflow, so a hung API call or job can't run forever
 
The **Databricks job** runs four notebook tasks in sequence on serverless compute: `bronze → silver → gold → dq`. Each task only starts if the previous one succeeded, so a failed Silver can never produce a misleading Gold. Failures are emailed both by the job and by the GitHub workflow.

### Job as code (Databricks Asset Bundle)

The job is defined in the repo rather than only in the Databricks UI:

| File | Contents |
|---|---|
| `databricks.yml` | Bundle name, target workspace, and where deployed files live |
| `resources/fx_pipeline.job.yml` | The job: four notebook tasks, their dependencies, serverless compute, failure email |

```bash
databricks bundle validate   # check the definition
databricks bundle deploy     # upload the repo's files and update the job
```

The definition was generated from the original UI-built job (`databricks bundle generate job`) and then bound to it (`databricks bundle deployment bind`), so deploying updates that same job and its ID, which the GitHub workflow uses, never changes.

The job runs the copy of the notebooks that `deploy` uploads to `.bundle/uk-rates-fx-pipeline/files/`, not the Databricks Git folder. Deployment is automatic: **`.github/workflows/deploy_bundle.yml` validates and deploys the bundle on every push to `main` that touches the notebooks, `src/`, `resources/` or `databricks.yml`**, so merged code always reaches the pipeline. Deploys run one at a time, and a deploy that would delete or recreate a resource fails rather than going ahead unattended. If the job were deleted, `bundle deploy` would recreate it from the repo.
 
**Backfilled so far:** 2025-01-01 → present.
 
## 3. Bronze (`notebooks/bronze_ecb_exr`)
 
Auto Loader loads every new file from the landing Volume into two Delta tables. Its checkpoint records which files have been processed, so **each file is loaded exactly once**, however many times the job runs.
 
| Table | Contents |
|---|---|
| `fx.bronze.ecb_exr_raw` | Every row of every `raw.csv`, all columns kept as strings, untouched |
| `fx.bronze.ecb_exr_manifests` | One row per run, from `manifest.json` |
 
Lineage columns on every row: `_source_file` (exact file), `_run_id` (run folder, linking to the manifest), `_ingested_at` (when Bronze loaded it).
 
Bronze deliberately keeps duplicates: because of the 10-day window, the same day appears in several runs. De-duplication happens in Silver.
 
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
 
**Verified:** the first load turned 15,335 Bronze rows into 14,813 Silver rows (14,813 inserted, 0 updated). Re-running the whole pipeline end to end inserts and updates nothing. Spot check: AUD on 2026-12-01 = 1.640300, matching the raw file.
 
## 5. Gold (`notebooks/gold_fx`)
 
Both Gold tables are **rebuilt in full each run** (`CREATE OR REPLACE TABLE ... AS SELECT`). They're entirely derived from Silver, and rolling windows depend on neighbouring days, so recomputing is simpler than merging and can't drift out of sync.
 
**`fx.gold.gbp_rates`**: every currency quoted **per 1 GBP**.
- Cross rate: `(X per EUR) ÷ (GBP per EUR)`, computed by joining Silver to itself on date
- EUR is added as a currency: `1 ÷ (GBP per EUR)`
- 30 currencies (29 + EUR, excluding GBP itself)
 
**`fx.gold.gbp_returns`**: daily moves and volatility.
 
| Column | Meaning |
|---|---|
| `log_return` | `ln(today ÷ previous working day)`. Null on each currency's first day |
| `vol_20d` | Standard deviation of the last 20 daily log returns; null until 20 returns exist |
| `vol_20d_annualised` | `vol_20d × √252`, the standard way volatility is quoted |
 
Log returns are used because they add up over time and treat up and down moves symmetrically.
 
Average annualised volatility, 2025–26: **GBP/EUR 3.7%, GBP/USD 6.6%, GBP/JPY 7.6%**. The ordering matches expectations: sterling moves least against the euro.
 
## 6. Data quality (`src/quality/fx_checks.py`, `notebooks/dq_fx`)
 
The checks live in a Python module, so the DQ notebook and the tests run exactly the same code. Table names in each check's SQL are placeholders, filled in with either the real tables or test copies.
 
Each check is a query that returns the **failing** rows; no rows means a pass. Every run appends one row per check to `fx.dq.dq_results` (check name, table, severity, pass/fail, failing count, up to 5 example rows), building a history of data quality over time.
 
**Error**-level failures fail the job. **Warnings** are logged for investigation.
 
| Check | Severity | What it catches |
|---|---|---|
| `bronze_reconciliation` | error | A file only partly loaded: Bronze rows per run ≠ manifest `row_count` |
| `silver_unique_keys` | error | Duplicate currency/date pairs |
| `silver_positive_rates` | error | Zero or negative rates |
| `silver_freshness` | error | Latest data more than 5 days old: the pipeline has stopped |
| `silver_missing_working_days` | error | A currency missing on a TARGET working day while active |
| `silver_unexpected_dates` | warning | Data on a weekend or TARGET holiday |
| `silver_discontinued_currencies` | warning | A currency that has stopped being published, reported once rather than as a daily gap |
| `silver_stale_rates` | warning | The same rate 3 working days in a row (10 for coarsely quoted currencies; pegged currencies excluded) |
| `gold_unique_keys` | error | Duplicates in the GBP rates |
| `gold_return_outliers` | warning | A daily move more than 5× the previous day's 20-day volatility (yesterday's vol is used so today's move can't inflate its own threshold) |
 
**TARGET calendar:** the ECB doesn't publish on weekends or TARGET closing days (1 Jan, Good Friday, Easter Monday, 1 May, 25–26 Dec). The calendar is generated in code, with Easter calculated by the anonymous Gregorian algorithm, so the gap check never flags a legitimate holiday.
 
**Latest results:** all error-level checks pass, and every warning has been investigated and explained below.
 
| Warning | Result | Status |
|---|---|---|
| `silver_discontinued_currencies` | 1: BGN, last published 2025-12-31 | Expected: Bulgaria adopted the euro on 1 Jan 2026 |
| `silver_stale_rates` | ~8 rows | **BGN** (253 rows) is **excluded**: it was pegged to the euro at a fixed 1.95583, so a constant rate is expected. **ISK** (58 rows) gets a **10-day threshold** instead of 3: it's quoted to one decimal place (~0.15% steps at ~136 per euro), so small moves round to the same value for several days. It isn't excluded, because it floats and a genuinely frozen feed should still be caught. The remaining **DKK 5, RON 2, NZD 1** are isolated repeats in tightly managed currencies. Exclusions and thresholds are listed with their reasons in `fx_checks.py` |
| `gold_return_outliers` | ~28 rows | Mostly real market events, not bad data. **2025-04-03:** USD and six USD-linked Asian currencies at once, the day after the US tariff announcement. **2025-04-04:** CHF (safe-haven demand) and AUD. **2025-03-19:** TRY at 13.5σ, the lira's crash after the Istanbul mayor's detention. Remaining single-currency days sit at 5–7σ, consistent with fat-tailed FX moves |
 
## 7. Tests (`tests/tests_dq_checks`)
 
Each test copies the real tables into a separate `fx.dq_test` schema, **breaks the data in one specific way**, and checks that the matching DQ check finds **exactly one more** failure than on the clean copy. Measuring the change rather than an absolute count means the tests work even though the real data already has legitimate warnings.
 
| Check | How the test breaks the data |
|---|---|
| `bronze_reconciliation` | Manifest claims one more row than was loaded |
| `silver_unique_keys` | Duplicates one row |
| `silver_positive_rates` | Sets a rate to −1 |
| `silver_freshness` | Deletes everything after October |
| `silver_missing_working_days` | Deletes one currency on one working day |
| `silver_unexpected_dates` | Adds a rate on a Saturday |
| `silver_discontinued_currencies` | Stops one currency partway through |
| `silver_stale_rates` | Sets the same rate three working days running |
| `gold_unique_keys` | Duplicates one Gold row |
| `gold_return_outliers` | Injects a 20% one-day move in GBP/EUR |
 
**All 10 tests pass**, including after the stale-check rework (pegged-currency exclusion and per-currency thresholds).

The real tables are never modified. Tests are run before committing any change to the checks, not as part of the daily job: they test the code, while the daily DQ checks test the data.
 
## Data notes
 
**Source:** ECB Data Portal SDMX API, dataset `EXR`, series key `D..EUR.SP00.A` (daily euro reference rates, all currencies).
 
**Findings:**
 
- **Unrecognised parameters are silently ignored.** Sending `startperiod` instead of `startPeriod` returned a 200 with the full history since 1999 instead of an error. A successful status code doesn't mean the data is what was asked for.
- **Weekend and holiday ranges return 200 with only a header row**, not an error. The script treats this as "no new data" and exits 0.
- **An invalid dataset returns a 4xx client error**, treated as a failure without retrying.
- **The API is sometimes slow.** Requests took over 30 seconds. The script uses a 90-second read timeout and retries timeouts and 5xx errors up to 3 times with backoff (5s, then 10s). 4xx errors are not retried.
- **The first scheduled run failed for reasons outside the pipeline.** The GitHub Actions runner couldn't reach github.com while checking out the repo, a transient platform issue. The failure alert fired as designed, and no data was lost: the 10-day fetch window means the next run picks up the missed day automatically.
- **GitHub Actions schedules are best-effort, not exact.** The first unattended runs started 4–7 hours after their 15:30 UTC slot (one ran at 22:42). GitHub queues scheduled workflows and doesn't guarantee start times, especially on round-minute slots many workflows share, so the schedule was moved to an off-peak minute (15:47). This is acceptable for daily reference rates: the data is still the same day's, the 10-day window recovers a skipped run, and the freshness check fails the pipeline if data stops arriving.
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
│       ├── ingest_ecb.yml        # schedule, fetch, upload, trigger job
│       └── deploy_bundle.yml     # deploy the job on every push to main
├── notebooks/
│   ├── bronze_ecb_exr.ipynb
│   ├── silver_fx_rates.ipynb
│   ├── gold_fx.ipynb
│   └── dq_fx.ipynb
├── src/
│   ├── ingest/
│   │   └── fetch_ecb.py
│   └── quality/
│       └── fx_checks.py          # DQ checks + TARGET calendar
├── tests/
│   └── tests_dq_checks.ipynb
├── resources/
│   └── fx_pipeline.job.yml       # the Databricks job definition
├── databricks.yml                # Asset Bundle config
├── LICENSE
├── requirements.txt
└── README.md
```
 
## Next
 
- Add a spike-and-revert check: a large move reversed the next day is the signature of a bad data point, whereas real moves persist
- Unit tests for the fetch script (retries, exit codes, weekend handling)
- Bank of England yield curves

## License

[MIT](LICENSE)
