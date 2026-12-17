import requests 

url = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A"
params = {
    "startPeriod": "2026-12-01",
    "endPeriod": "2026-12-12",
    "format": "csvdata",
}

response = requests.get(url, params=params, timeout=30)

print(response.status_code)
print(response.url)
print(response.text[:500])