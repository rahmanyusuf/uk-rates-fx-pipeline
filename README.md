# UK Rates & FX Pipeline

[![Ingest market data](https://github.com/rahmanyusuf/uk-rates-fx-pipeline/actions/workflows/ingest_ecb.yml/badge.svg)](https://github.com/rahmanyusuf/uk-rates-fx-pipeline/actions/workflows/ingest_ecb.yml)
![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)
 
A daily pipeline for UK market data on Databricks: ECB FX reference rates and Bank of England yield curves.
 
**Built so far:** a fully automated daily pipeline for ECB euro FX reference rates. It fetches the data, loads it through Bronze → Silver → Gold Delta tables, runs data quality checks and alerts on failure, every weekday with no manual steps. The data quality checks have their own tests.

**New:** Bank of England yield curves (gilt nominal and real curves, implied inflation, OIS) through the same Bronze → Silver → Gold → DQ pattern, with revision tracking. Built and tested against the BoE's published files; the first live run in Databricks is still to come (see [section 8](#8-bank-of-england-yield-curves)).
 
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
| J | Bank of England yield curves: fetch, Bronze/Silver/Gold, revisions, DQ, tests | ✅ Built and tested offline; first live run pending |
 
## Architecture
 
```
ECB Data Portal API              Bank of England (zip of Excel workbooks)
        │                                   │
        ▼                                   ▼
GitHub Actions (weekdays 15:47 UTC), one job per source:
  fetch_ecb:  fetch_ecb.py → raw.csv + manifest.json  ─┐
  fetch_boe:  fetch_boe.py → raw.zip + curves.csv     ─┤  databricks fs cp → Unity Catalog Volume
              + manifest.json                          │
  run_pipeline: databricks jobs run-now  ◄─────────────┘  (runs if at least one source landed)
        │
        ▼
Databricks job (databricks.yml + resources/), two independent chains:
  ECB:  bronze → silver → gold → dq
  BoE:  boe_bronze → boe_silver → boe_gold → boe_dq

BRONZE  fx.bronze.ecb_exr_raw, ecb_exr_manifests     fx.bronze.boe_yc_raw, boe_yc_manifests   (Auto Loader)
SILVER  fx.silver.fx_rates                           fx.silver.boe_yield_curves, boe_yield_curve_revisions
GOLD    fx.gold.gbp_rates, gbp_returns               fx.gold.boe_curve_changes, uk_rates_daily
DQ      fx.dq.dq_results (both sources)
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
 
GitHub Actions runs the whole pipeline **Monday–Friday at 15:47 UTC**, after the ECB publishes at around 16:00 CET and the BoE's daily curves are out (by noon). Each source has its own fetch job, so a failure in one doesn't stop the other from being processed, but the run still turns red. The steps for ECB:
 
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
 
## 8. Bank of England yield curves

### Source
The BoE has no API: it publishes a zip of Excel workbooks. The daily file (`latest-yield-curve-data.zip`) holds the current month's curves for four series, each in a workbook with the same five sheets (forwards and spot, short end and full curve):

| Curve | What it is | Maturities in the spot curve |
|---|---|---|
| `nominal` | Government liability (gilt) nominal curve | 0.5 – 40 years |
| `real` | Index-linked gilt real curve | 2.5 – 40 years |
| `inflation` | Implied inflation (breakeven) | 2.5 – 40 years |
| `ois` | Overnight index swap curve | 0.5 – 25 years |

The pipeline uses sheet `4. spot curve`: spot yields at half-year maturities, in percent, continuously compounded.

### Fetch (`src/ingest/fetch_boe.py`)
Downloads the zip, keeps it byte-for-byte as `raw.zip`, and extracts the four spot curves into one long `curves.csv` (`rate_date, curve, tenor_years, rate_pct, source_file, source_sheet`), plus a manifest with row counts per curve and the zip's hash.

Excel is parsed in the fetch step rather than in Databricks because Auto Loader reads CSV and JSON, not Excel. The untouched zip still lands next to the CSV, so the raw source is kept for lineage.

The parser checks the layout instead of assuming it, and exits 1 (failing the workflow) if the BoE changes the format: a missing workbook or sheet, no maturity row, a non-numeric rate, or a value outside a sanity range. Blank cells are skipped, not treated as errors: the nominal curve has no 6-month point on some days because it isn't estimated there.

```bash
python src/ingest/fetch_boe.py                      # download today's file
python src/ingest/fetch_boe.py --from-file x.zip    # parse a zip already on disk
```

### Bronze, Silver, Gold (`notebooks/*_boe_yc`)
- **Bronze:** Auto Loader loads each `curves.csv` once into `fx.bronze.boe_yc_raw`, with the manifests in `fx.bronze.boe_yc_manifests`, as for the ECB.
- **Silver:** `fx.silver.boe_yield_curves`, one row per date, curve and maturity, with rates as `DECIMAL(12,8)`. The daily file repeats the whole month every day, so the latest run wins.
- **Revisions:** before the MERGE, any point whose value differs from what Silver already holds is written to `fx.silver.boe_yield_curve_revisions` (old value, new value, change in bp, both run IDs). The BoE revises history, through monthly archive updates and the data source change from 18 December 2026, and this makes every change to history visible instead of silently overwriting it.
- **Gold:** `fx.gold.boe_curve_changes` (every point with its day-on-day change in bp) and `fx.gold.uk_rates_daily` (benchmark 2/5/10/30-year gilt yields, the 10-year real yield, 5- and 10-year breakeven inflation, OIS, the 2s10s and 5s30s spreads, and the gilt–OIS spread).

### Data quality (`src/quality/boe_checks.py`, `notebooks/dq_boe`)

| Check | Severity | What it catches |
|---|---|---|
| `boe_bronze_reconciliation` | error | A file only partly loaded |
| `boe_silver_unique_keys` | error | Duplicate date/curve/maturity |
| `boe_silver_freshness` | error | No new curve for over 7 days, allowing for known BoE publication pauses |
| `boe_silver_missing_core_tenors` | error | A benchmark maturity Gold depends on is missing for a curve on a day it has data |
| `boe_silver_missing_business_days` | warning | A curve missing on a UK business day (England & Wales bank holidays) |
| `boe_silver_inflation_reconciles` | error | Implied inflation no longer equals nominal minus real |
| `boe_silver_daily_move_outliers` | warning | A move of more than 25bp in a day at one maturity |
| `boe_silver_curve_kinks` | warning | A sharp bend between neighbouring maturities (more than 25bp second difference), the usual sign of one bad value |
| `boe_silver_recent_revisions` | warning | History the BoE revised in the last day |

Thresholds were calibrated on the December 2026 data, where normal daily moves reached about 14bp and the second difference about 12bp (the steep OIS short end). The UK holiday calendar is generated in code, including substitute days and one-off holidays, and was checked against the published dates for 2020–2023 and 2026–27. The business-day check stays a warning until it has been checked against a full year of archive data.

### Tests (`tests/tests_boe_checks`)
The same break-the-data approach as the FX tests, with one test per check, each expecting a specific increase in failures. The curve-kink test expects three, because one bad point bends the curve at itself and at both neighbours. Before going into the repo, every check was run against the real December 2026 data (all pass) and against nine broken copies (each caught), using DuckDB as a stand-in for Spark. The Silver de-duplication, revision logging and MERGE were tested the same way across three simulated daily runs.

### Status and known gaps
- **Not yet run in Databricks.** Everything above was tested offline against the BoE's real files; the first scheduled run is the live test. It will also show whether the BoE lets GitHub Actions download its files. If it doesn't, the BoE fetch job fails loudly while the ECB part carries on.
- **Daily file only, for now.** The daily file holds the current month, so days published after their month has ended, and the Christmas pause (18 Dec 2026 – 3 Jan 2027, which the BoE backfills), only arrive through the monthly archive files. The archive backfill isn't built yet; until it is, those days show up as `boe_silver_missing_business_days` warnings.
- **Data source change on 18 December 2026** (Bloomberg/Tradeweb → LSEG/Tullett Prebon). The BoE reports average differences of about 0.5–2bp in testing. Worth watching for a level shift in the first January data and in the revisions table.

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
 
- **BoE implied inflation is exactly nominal minus real.** Across all 988 matching points in December 2026 the difference was 0.0, which is what makes it usable as a reconciliation check.
- **The BoE curves have gaps by design.** The nominal 6-month point is blank from 7 December 2026, and the real and inflation curves start at 2.5 years.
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
│   ├── dq_fx.ipynb
│   ├── bronze_boe_yc.ipynb
│   ├── silver_boe_yc.ipynb
│   ├── gold_boe_yc.ipynb
│   └── dq_boe.ipynb
├── src/
│   ├── ingest/
│   │   ├── fetch_ecb.py
│   │   └── fetch_boe.py
│   └── quality/
│       ├── fx_checks.py          # FX DQ checks + TARGET calendar
│       └── boe_checks.py         # BoE DQ checks + UK holiday calendar
├── tests/
│   ├── tests_dq_checks.ipynb
│   └── tests_boe_checks.ipynb
├── resources/
│   └── fx_pipeline.job.yml       # the Databricks job definition
├── databricks.yml                # Asset Bundle config
├── LICENSE
├── requirements.txt
└── README.md
```
 
## Next

- Confirm the BoE part on its first live run, and run `tests_boe_checks` in Databricks
- BoE monthly archive backfill (fills month-end days and publication pauses, and gives years of history)
- Run the DQ tests automatically before the bundle is deployed (CI)
- Unit tests for the fetch scripts (retries, exit codes, weekend handling, BoE format changes)

## License

[MIT](LICENSE)
