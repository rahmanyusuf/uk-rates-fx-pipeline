import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import hashlib
import json
import argparse

import requests

BASE_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A"
MAX_ATTEMPTS = 3


def fetch(start, end):
    params = {"startPeriod": start, "endPeriod": end, "format": "csvdata"}
    headers = {
        "User-Agent": "uk-rates-fx-pipeline/0.1 (rahman-yusuf@outlook.com)",
        "Accept": "text/csv",
    }

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(
                BASE_URL, params=params, headers=headers, timeout=(10, 90)
            )
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
        else:
            if response.status_code < 500:
                return response
            print(
                f"Attempt {attempt}/{MAX_ATTEMPTS}: server error {response.status_code}"
            )

        if attempt < MAX_ATTEMPTS:
            time.sleep(5 * attempt)

    print("ERROR: ECB request failed after all retries")
    sys.exit(1)


def save_raw(content, out_dir, run_date):
    folder = Path(out_dir) / "ecb_exr" / run_date
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "raw.csv"
    path.write_bytes(content)
    return path


def write_manifest(response, folder, start, end, row_count):
    manifest = {
        "source": "ecb_exr",
        "source_url": response.url,
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "http_status": response.status_code,
        "start_period": start,
        "end_period": end,
        "row_count": row_count,
        "sha256": hashlib.sha256(response.content).hexdigest(),
    }

    path = folder / "manifest.json"
    with open(path, "w") as f:
        json.dump(manifest, f, indent=2)
    return path


def parse_args():
    today = date.today()
    parser = argparse.ArgumentParser(description="Fetch ECB FX reference rates")
    parser.add_argument(
        "--start", type=str, default=(today - timedelta(days=10)).isoformat()
    )
    parser.add_argument("--end", type=str, default=today.isoformat())
    parser.add_argument("--out-dir", type=str, default="out")
    return parser.parse_args()


def main():
    args = parse_args()
    start, end = args.start, args.end
    response = fetch(start, end)

    if response.status_code != 200:
        print(f"ERROR: ECB returned {response.status_code}: {response.text[:300]}")
        sys.exit(1)

    lines = response.text.strip().splitlines()
    if len(lines) <= 1:
        #ECB returns 200 with header only when the range has no working days
        #weekends/holidays. Not a failure: missing working days are caught by DQ gap checks.
        print(f"No new data for {start} to {end}")
        sys.exit(0)

    run_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_path = save_raw(response.content, args.out_dir, run_date)
    manifest_path = write_manifest(
        response, raw_path.parent, start, end, len(lines) - 1
    )

    print(f"OK: saved {len(lines) - 1} rows to {raw_path} (manifest: {manifest_path})")


if __name__ == "__main__":
    main()
