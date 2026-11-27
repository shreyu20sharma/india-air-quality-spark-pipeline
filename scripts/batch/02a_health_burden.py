# 02a_health_burden.py - Q1: which cities spend the most days in unhealthy air?
# usage: spark-submit --master local[2] --driver-memory 1500m 02a_health_burden.py <curated> <results>
from __future__ import print_function
import sys
import time
from pyspark.sql import functions as F
from common import start, load, save, r1

CUR, RES = sys.argv[1], sys.argv[2]
sc, sqlc = start("AQI-02a-HealthBurden")
t0 = time.time()
daily, hourly, cityday = load(sqlc, CUR)

# per city: share of days that are Poor or worse (AQI > 200), Very Poor or worse (> 300)
q1 = (cityday.groupBy("state", "city")
      .agg(F.count(F.lit(1)).alias("days"),
           F.avg("aqi").alias("mean_aqi"),
           F.sum(F.when(cityday.aqi > 200, 1).otherwise(0)).alias("poor_plus"),
           F.sum(F.when(cityday.aqi > 300, 1).otherwise(0)).alias("vpoor_plus"),
           F.sum(F.when(cityday.aqi <= 100, 1).otherwise(0)).alias("good_sat"))
      .filter("days >= 365").collect())
rows = []
for r in q1:
    rows.append((r["city"], r["state"], r["days"], r1(r["mean_aqi"]),
                 r1(100.0 * r["poor_plus"] / r["days"]), r1(100.0 * r["vpoor_plus"] / r["days"]),
                 r1(100.0 * r["good_sat"] / r["days"])))
rows.sort(key=lambda x: -x[4])
save(RES, "Q1_city_health_burden",
     ["city", "state", "days_observed", "mean_aqi", "pct_days_poor_or_worse",
      "pct_days_very_poor_or_worse", "pct_days_good_or_satisfactory"], rows, 20)
print("Cities with >=1 year of data: %d | cities with clean air (AQI<=100) on most days: %d"
      % (len(rows), len([x for x in rows if x[6] >= 50])))

# national split of station-days across the six AQI categories
cat = daily.groupBy("category").count().collect()
counts = dict([(c["category"], c["count"]) for c in cat])
total = float(sum(counts.values()))
order = ["Good", "Satisfactory", "Moderate", "Poor", "Very Poor", "Severe"]
save(RES, "Q1b_category_distribution", ["category", "station_days", "pct"],
     [(k, counts.get(k, 0), r1(100.0 * counts.get(k, 0) / total)) for k in order])
print("\nRuntime: %.1f s" % (time.time() - t0))
sc.stop()
