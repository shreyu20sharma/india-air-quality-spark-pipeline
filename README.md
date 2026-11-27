# Real-Time Air-Quality Intelligence for India
### A big data pipeline on Cloudera (HDFS + Apache Spark) for public-health early warning

Batch and real-time analysis of India's Central Pollution Control Board (CPCB) air-quality data:
**12.5 million hourly readings** from **529 stations in 248 cities (2017–2023)**, plus the **live hourly
government AQI feed**, processed with HDFS, Spark SQL and Spark Streaming.

> MDS582-4 Big Data project · Shreya Sharma (2548046), 4MDS, Team 17 · CHRIST (Deemed to be University)
> Full report: [`docs/AQI BigData Project Report 2548046.pdf`](docs/AQI%20BigData%20Project%20Report%202548046.pdf)

![Architecture](charts/c0_architecture.png)

## What it answers

| # | Question | Who acts on it |
|---|---|---|
| Q1 | Which cities spend the most days in unhealthy air (AQI > 200)? | Clean-air programme planners |
| Q2 | Which months are dangerous? | Seasonal action plans (GRAP) |
| Q3 | Which hours of a winter day are worst / cleanest? | Schools, outdoor workers |
| Q4 | Is air getting better, city by city? | Policy evaluation |
| Q5 | How much does Diwali spike pollution? | Firecracker regulation |
| Q6 | Do city averages hide hotspots? | Local enforcement |
| Q7 | What is "normal" AQI per city and month? | Baseline for real-time alerts |
| F | What will tomorrow's AQI be? | Advance health advisories |
| S | Is the air dangerous or abnormal *right now*? | Citizens, district administrations |

## Key findings
- **All 20 most-burdened cities are in the Indo-Gangetic Plain.** Ghaziabad had AQI > 200 on **56%** of days; Delhi on **51%**.
- **November has ~50× more unhealthy city-days than August** (36.8% vs 0.7%).
- **Winter air is worst at 22:00 (AQI 233) and cleanest at 17:00 (152)**, so afternoons are safest for outdoor activity.
- **Diwali raised next-day AQI by 26–60% in 6 of 7 years.** The exception was 2020 (−9%), during the NGT firecracker ban.
- **Delhi's stations differ by 161 AQI points on an average day.** 13 of India's 15 most polluted stations are in Delhi.
- **Validation caught a mislabelled source column** ("Station ID" is a city ID) that would have silently discarded half the data.
- **Parquet is 10–17× faster than raw CSV.** Spark scales near-linearly (1.8× on 2 cores).
- **The live system processed 20 real API snapshots.** Updates reached the dashboard within about 30 minutes of CPCB publication.

| | |
|---|---|
| ![](charts/c1_top_cities.png) | ![](charts/c4_hourly.png) |
| ![](charts/c5_diwali.png) | ![](charts/c8_storage.png) |

## Repository layout
```
scripts/batch/       01_ingest.py              ingest, validate, de-duplicate, reshape -> Parquet
                     common.py                 shared Spark setup and helpers
                     02a_health_burden.py      Q1
                     02b_season_and_hour.py    Q2, Q3
                     02c_trend_and_diwali.py   Q4, Q5
                     02d_hotspots_and_baseline.py  Q6, Q7
                     03_forecast.py            next-day forecast (distributed normal equations)
                     04_benchmark.py           storage / scalability / parallelism benchmarks
scripts/streaming/   poll_aqi.ps1              Windows: polls data.gov.in API every 5 min
                     mover.sh                  VM: shared folder -> HDFS landing (atomic)
                     05_streaming.py           Spark Streaming: live AQI, baseline comparison, alerts
results/             all output CSVs (Q1–Q7, F0–F1, B1–B2, S1–S2)
charts/              figures used in the report
docs/                project report (PDF)
data/                how to download the raw data
```

## Environment
Cloudera QuickStart 5.13 (VirtualBox, 5 GB RAM, 2 vCPU) · HDFS 2.6 · Spark 1.6.0 · Python 2.6 ·
Windows PowerShell for API polling. The code is written for Spark 1.6 / Python 2.6. Spark runs in
`local[2]` mode, which avoids YARN container contention on a single small VM.

## How to run
```bash
# 1. raw data into HDFS
hdfs dfs -mkdir -p /user/cloudera/aqi/raw
hdfs dfs -put cpcb-aqi.csv.gz /user/cloudera/aqi/raw/

# 2. batch layer (run from scripts/batch)
SUB="spark-submit --master local[2] --driver-memory 1500m --py-files common.py"
spark-submit --master local[2] --driver-memory 1500m 01_ingest.py /user/cloudera/aqi/raw/cpcb-aqi.csv.gz /user/cloudera/aqi/curated
$SUB 02a_health_burden.py          /user/cloudera/aqi/curated ~/aqi_project/results
$SUB 02b_season_and_hour.py        /user/cloudera/aqi/curated ~/aqi_project/results
$SUB 02c_trend_and_diwali.py       /user/cloudera/aqi/curated ~/aqi_project/results
$SUB 02d_hotspots_and_baseline.py  /user/cloudera/aqi/curated ~/aqi_project/results
$SUB 03_forecast.py                /user/cloudera/aqi/curated ~/aqi_project/results
$SUB 04_benchmark.py /user/cloudera/aqi/raw/cpcb-aqi.csv.gz /user/cloudera/aqi/curated ~/aqi_project/results

# 3. speed layer: three processes
spark-submit --master local[2] --driver-memory 1g 05_streaming.py \
    /user/cloudera/aqi/stream/landing /user/cloudera/aqi/stream/checkpoint \
    ~/aqi_project/results/Q7_city_month_baseline.csv ~/aqi_project/results 30   # VM terminal 1
./mover.sh                                                                     # VM terminal 2
powershell -ExecutionPolicy Bypass -File poll_aqi.ps1                          # Windows
```

## Data sources and credits
- CPCB historical AQI via [Vonter/india-cpcb-aqi](https://github.com/Vonter/india-cpcb-aqi) (ODbL-1.0)
- Live feed: [data.gov.in – Real time Air Quality Index from various locations](https://data.gov.in/resource/real-time-air-quality-index-various-locations) (Government Open Data License – India)
