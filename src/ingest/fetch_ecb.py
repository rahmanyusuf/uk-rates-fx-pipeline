import requests 

BASE_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A"

def fetch(start, end):
    params = {"startPeriod": start, "endPeriod": end, "format": "csvdata"}
    headers = {"User-Agent": "uk-rates-fx-pipeline/0.1 (rahman-yusuf@outlook.com)", "Accept": "text/csv"}
    response = requests.get(BASE_URL, params=params, headers=headers, timeout=(10, 90))
    return response

def main():
    response = fetch("2026-12-01", "2026-12-12")
    print(response.status_code)
    print(response.url)
    print(response.text[:500])
    
if __name__ == "__main__":
    main()

