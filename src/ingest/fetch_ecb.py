import sys
import time
from datetime import date
from pathlib import Path

import requests

BASE_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A"
MAX_ATTEMPTS = 3


def fetch(start, end):
    params = {"startPeriod": start, "endPeriod": end, "format": "csvdata"}
    headers = {"User-Agent": "uk-rates-fx-pipeline/0.1 (rahman-yusuf@outlook.com)", "Accept": "text/csv"}

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(BASE_URL, params=params, headers=headers, timeout=(10, 90))
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
        else:
            if response.status_code < 500:
                return response
            print(f"Attempt {attempt}/{MAX_ATTEMPTS}: server error {response.status_code}")
    
        if attempt < MAX_ATTEMPTS:
            time.sleep(5 * attempt)
    
    print("ERROR: ECB request failed after all retries")
    sys.exit(1)

def save_raw(content, out_dir, run_date):
    folder = Path(out_dir) / "ecb_exr" /run_date
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "raw.csv"
    path.write_bytes(content)
    return path


def main():
    response = fetch("2026-12-01", "2026-12-12")
    
    if response.status_code != 200:
        print(f"ERROR: ECB returned {response.status_code}: {response.text[:300]}")
        sys.exit(1)
        
    lines = response.text.strip().splitlines()
    if len(lines) <= 1:
        print("ERROR: ECB returned no data rows")
        sys.exit(1)

    run_date = date.today().isoformat()
    path = save_raw(response.content, "out", run_date)
    
    print(f"OK: fetched {len(lines) - 1} rows to {path}")
        
        
if __name__ == "__main__":
    main()