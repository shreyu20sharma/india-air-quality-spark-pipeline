# Data

Raw data is not stored in this repository. Download it as follows.

## Historical (batch layer)
CPCB hourly station-level AQI, 2017–2023 (562,878 station-days, ~17 MB compressed),
consolidated from the CPCB AQI Repository by the open project
[Vonter/india-cpcb-aqi](https://github.com/Vonter/india-cpcb-aqi) (ODbL-1.0).

```powershell
curl.exe -L --ssl-no-revoke -o cpcb-aqi.csv.gz "https://github.com/Vonter/india-cpcb-aqi/raw/refs/heads/main/data/cpcb-aqi.csv.gz"
```

## Real time (speed layer)
Open Government Data Platform India – *Real time Air Quality Index from various locations* (CPCB),
resource `3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69`. Register at https://data.gov.in, generate an API key,
and save it (key only, one line) as `D:\aqi_project\api_key.txt`. `scripts/streaming/poll_aqi.ps1` reads it from there.
