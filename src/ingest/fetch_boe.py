"""Fetch the Bank of England's latest yield curve data.

The BoE has no API: it publishes a zip of Excel workbooks. This script downloads the
"latest" zip (the current month's daily curves), keeps the zip byte-for-byte, and
extracts the four full spot curves into one long CSV that Auto Loader can read.

Output, one folder per run (UTC timestamp), never overwritten:
    out/boe_yc/<run_id>/raw.zip        exact bytes downloaded
    out/boe_yc/<run_id>/curves.csv     rate_date, curve, tenor_years, rate_pct, ...
    out/boe_yc/<run_id>/manifest.json  what was fetched, when, row counts, hashes
"""

import argparse
import csv
import hashlib
import io
import json
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import openpyxl
import requests

LATEST_URL = (
    "https://www.bankofengland.co.uk/-/media/boe/files/statistics/"
    "yield-curves/latest-yield-curve-data.zip"
)
MAX_ATTEMPTS = 3
HEADERS = {"User-Agent": "uk-rates-fx-pipeline/0.1 (rahman-yusuf@outlook.com)"}

# workbook name prefix inside the zip -> curve name we store
CURVE_FILES = {
    "GLC Nominal": "nominal",
    "GLC Real": "real",
    "GLC Inflation": "inflation",
    "OIS": "ois",
}

# the full curve at half-year maturities; the other sheets are forwards and the short end
SPOT_SHEET = "4. spot curve"

CSV_COLUMNS = ["rate_date", "curve", "tenor_years", "rate_pct", "source_file", "source_sheet"]


def fail(msg):
    print(f"ERROR: {msg}")
    sys.exit(1)


def fetch(url):
    # same retry pattern as the ECB fetch: retry timeouts and 5xx, never 4xx
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, headers=HEADERS, timeout=(10, 120))
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
        else:
            if response.status_code < 500:
                return response
            print(f"Attempt {attempt}/{MAX_ATTEMPTS}: server error {response.status_code}")

        if attempt < MAX_ATTEMPTS:
            time.sleep(5 * attempt)

    fail("BoE request failed after all retries")


def parse_spot_sheet(workbook_bytes, file_name, curve):
    """Return long rows for one workbook's spot curve sheet.

    Layout (checked against the December 2026 files):
      - a row whose first cell is "years:" holds the maturities across the columns
      - data rows have a date in the first column and one rate per maturity
      - blank cells ('' or None) mean the curve wasn't estimated at that maturity
        that day (e.g. the nominal 6-month point) - skipped, not an error
      - a stray "#VALUE!" row and empty trailing rows are ignored
    """
    wb = openpyxl.load_workbook(io.BytesIO(workbook_bytes), read_only=True, data_only=True)
    if SPOT_SHEET not in wb.sheetnames:
        fail(f"{file_name}: sheet {SPOT_SHEET!r} not found (sheets: {wb.sheetnames}) - format may have changed")

    rows = list(wb[SPOT_SHEET].iter_rows(values_only=True))
    header = next((r for r in rows[:10] if r and r[0] == "years:"), None)
    if header is None:
        fail(f"{file_name}: no 'years:' maturity row in the first 10 rows - format may have changed")

    tenors = []
    for col, t in enumerate(header[1:], start=1):
        if isinstance(t, (int, float)):
            if not 0 < t <= 50:
                fail(f"{file_name}: maturity {t} outside 0-50 years - format may have changed")
            tenors.append((col, round(float(t), 4)))
    if not tenors:
        fail(f"{file_name}: maturity row has no numeric maturities")

    out = []
    for r in rows:
        if not r or not isinstance(r[0], datetime):
            continue
        rate_date = r[0].date().isoformat()
        for col, tenor in tenors:
            value = r[col] if col < len(r) else None
            if value is None or value == "":
                continue
            if not isinstance(value, (int, float)):
                fail(f"{file_name}: non-numeric rate {value!r} on {rate_date} at {tenor}y")
            # sanity bound to catch a misread column (e.g. a date serial), not a DQ rule
            if not -20 < value < 50:
                fail(f"{file_name}: rate {value} on {rate_date} at {tenor}y is outside -20%..50%")
            out.append(
                {
                    "rate_date": rate_date,
                    "curve": curve,
                    "tenor_years": f"{tenor:g}",
                    "rate_pct": repr(float(value)),
                    "source_file": file_name,
                    "source_sheet": SPOT_SHEET,
                }
            )
    if not out:
        fail(f"{file_name}: no dated rows found in {SPOT_SHEET!r}")
    return out


def extract_curves(zip_bytes):
    if not zipfile.is_zipfile(io.BytesIO(zip_bytes)):
        fail("download is not a zip file - the BoE may have returned an error page")

    rows, summary = [], {}
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        names = [n for n in z.namelist() if n.lower().endswith(".xlsx")]
        for prefix, curve in CURVE_FILES.items():
            matches = [n for n in names if Path(n).name.startswith(prefix)]
            if len(matches) != 1:
                fail(f"expected one workbook starting {prefix!r}, found {matches} (files: {names})")
            curve_rows = parse_spot_sheet(z.read(matches[0]), Path(matches[0]).name, curve)
            dates = sorted({r["rate_date"] for r in curve_rows})
            summary[curve] = {
                "file": Path(matches[0]).name,
                "rows": len(curve_rows),
                "dates": len(dates),
                "first_date": dates[0],
                "last_date": dates[-1],
            }
            rows.extend(curve_rows)
    return rows, summary


def write_outputs(zip_bytes, rows, summary, out_dir, source_url, http_status):
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    folder = Path(out_dir) / "boe_yc" / run_id
    folder.mkdir(parents=True, exist_ok=True)

    (folder / "raw.zip").write_bytes(zip_bytes)

    with open(folder / "curves.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    all_dates = sorted({r["rate_date"] for r in rows})
    manifest = {
        "source": "boe_yc",
        "source_url": source_url,
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "http_status": http_status,
        "start_period": all_dates[0],
        "end_period": all_dates[-1],
        "row_count": len(rows),
        "zip_bytes": len(zip_bytes),
        "sha256": hashlib.sha256(zip_bytes).hexdigest(),
        "curves": summary,
    }
    with open(folder / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)
    return folder, manifest


def parse_args():
    parser = argparse.ArgumentParser(description="Fetch Bank of England yield curves")
    parser.add_argument("--out-dir", type=str, default="out")
    # parse a zip already on disk instead of downloading - for testing and manual backfills
    parser.add_argument("--from-file", type=str, default=None)
    return parser.parse_args()


def main():
    args = parse_args()

    if args.from_file:
        zip_bytes = Path(args.from_file).read_bytes()
        source_url, http_status = f"file://{Path(args.from_file).name}", None
    else:
        response = fetch(LATEST_URL)
        if response.status_code != 200:
            fail(f"BoE returned {response.status_code}: {response.text[:300]}")
        zip_bytes, source_url, http_status = response.content, response.url, response.status_code

    rows, summary = extract_curves(zip_bytes)
    folder, manifest = write_outputs(zip_bytes, rows, summary, args.out_dir, source_url, http_status)

    for curve, s in summary.items():
        print(f"  {curve:<9} {s['rows']:>5} rows, {s['dates']} dates {s['first_date']}..{s['last_date']}")
    print(f"OK: saved {manifest['row_count']} rows to {folder}/curves.csv (raw zip + manifest alongside)")


if __name__ == "__main__":
    main()
