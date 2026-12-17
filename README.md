# UK Rates & FX Pipeline

A pipeline for ECB FX reference rates and Bank of England yield curves.

**Current stage:** a fetch script that downloads daily ECB euro FX reference rates and saves the raw response with a manifest, ready to be loaded into Databricks. Loading, transformation and data quality checks are next.

## Why the fetch runs outside Databricks

The platform I am using is Databricks Free Edition, which only allows outbound requests to a limited list of domains. Testing from a notebook, both `data-api.ecb.europa.eu` and `www.bankofengland.co.uk` failed with DNS resolution errors. The fetch is therefore a plain Python script that will run on a schedule outside Databricks and hand the files over.

## Running it

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# efault: last 10 days up to today
python src/ingest/fetch_ecb.py

#Specific range (e.g. a backfill)
python src/ingest/fetch_ecb.py --start 2026-11-01 --end 2026-11-30

#All options
python src/ingest/fetch_ecb.py --help
```

The default window is 10 days rather than 1, so a missed run or a temporary API outage is picked up by the next run.

### Exit codes

| Code | Meaning                                                                   |
| ---- | ------------------------------------------------------------------------- |
| `0`  | Data saved, or no data for the range (weekend/holiday)                    |
| `1`  | Request failed: client error, or server errors/timeouts after all retries |

## Output

Each run writes to its own folder named by UTC run time, so raw data is never overwritten:

```
out/ecb_exr/20261217T172300Z/
├── raw.csv         # exact bytes returned by the ECB API, untouched
└── manifest.json   # metadata about the fetch
```

### Manifest fields

| Field                         | Purpose                                                   |
| ----------------------------- | --------------------------------------------------------- |
| `source`                      | Dataset identifier (`ecb_exr`)                            |
| `source_url`                  | Full URL requested, including date parameters             |
| `fetched_at_utc`              | When the data was fetched (always UTC)                    |
| `http_status`                 | Response status code                                      |
| `start_period` / `end_period` | Date range requested                                      |
| `row_count`                   | Number of data rows, excluding header                     |
| `sha256`                      | Hash of the raw file, to detect duplicates and corruption |

## Data notes

**Source:** ECB Data Portal SDMX API, dataset `EXR`, series key `D..EUR.SP00.A` (daily euro reference rates, all currencies).

**Key columns:** `CURRENCY`, `TIME_PERIOD` (YYYY-MM-DD), `OBS_VALUE` (units of currency per 1 EUR), `OBS_STATUS`. The rest is series metadata.

**What I found while building it:**

- **Unrecognised parameters are silently ignored.** Sending `startperiod` instead of `startPeriod` returned a 200 with the full history since 1999 instead of an error. A successful status code doesn't mean the data is what was asked for.
- **Weekend and holiday ranges return 200 with only a header row**, not an error. The script treats this as "no new data" and exits 0.
- **An invalid dataset returns `<FILL IN>`**, which the script treats as a failure without retrying.
- **29 currencies are published in 2026.** The Bulgarian lev was removed when Bulgaria adopted the euro on 1 January 2026. Row counts match working days × 29; checked against November 2026 (21 × 29 = 609).
- **The API is sometimes slow.** Requests took over 30 seconds. The script uses a 90-second read timeout and retries timeouts and 5xx errors up to 3 times with backoff (5s, then 10s). 4xx errors are not retried.

## Project structure

```
├── src/
│   └── ingest/
│       └── fetch_ecb.py
├── requirements.txt
└── README.md
```
