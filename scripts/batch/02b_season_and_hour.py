# 02b_season_and_hour.py - Q2: which months are dangerous?  Q3: which hours of a winter day?
# Run AFTER 02a (uses its top-5 city list).
# usage: spark-submit --master local[2] --driver-memory 1500m 02b_season_and_hour.py <curated> <results>
from __future__ import print_function
import sys
import time
from pyspark.sql import functions as F
from common import start, load, save, r1, top_cities

CUR, RES = sys.argv[1], sys.argv[2]
sc, sqlc = start("AQI-02b-SeasonHour")
t0 = time.time()
daily, hourly, cityday = load(sqlc, CUR)
top = top_cities(RES)
print("Top-5 burdened cities (from Q1): %s" % ", ".join(top))

# Q2 national monthly profile + monthly profile of the top-5 cities
q2 = (cityday.groupBy("mon")
      .agg(F.avg("aqi").alias("mean_aqi"),
           F.avg(F.when(cityday.aqi > 200, 1).otherwise(0)).alias("p_poor"))
      .orderBy("mon").collect())
save(RES, "Q2_monthly_national", ["month", "mean_aqi", "pct_city_days_poor_or_worse"],
     [(r["mon"], r1(r["mean_aqi"]), r1(100 * r["p_poor"])) for r in q2], 12)
q2c = (cityday.filter(cityday.city.isin(top)).groupBy("city", "mon")
       .agg(F.avg("aqi").alias("mean_aqi")).orderBy("city", "mon").collect())
save(RES, "Q2b_monthly_top_cities", ["city", "month", "mean_aqi"],
     [(r["city"], r["mon"], r1(r["mean_aqi"])) for r in q2c], 0)

# Q3 winter (Nov-Jan) hour-of-day profile, national and top-5 cities
winter = hourly.filter(hourly.mon.isin(11, 12, 1))
q3 = winter.groupBy("hr").agg(F.avg("aqi").alias("a")).orderBy("hr").collect()
save(RES, "Q3_hourly_profile_winter_national", ["hour", "mean_aqi"],
     [(r["hr"], r1(r["a"])) for r in q3], 24)
q3c = (winter.filter(winter.city.isin(top)).groupBy("city", "hr")
       .agg(F.avg("aqi").alias("a")).collect())
prof = {}
for r in q3c:
    prof.setdefault(r["city"], []).append((r["hr"], r["a"]))
rows = []
for c in top:
    lst = sorted(prof.get(c, []), key=lambda x: x[1])
    if lst:
        rows.append((c, lst[-1][0], r1(lst[-1][1]), lst[0][0], r1(lst[0][1]),
                     r1(lst[-1][1] - lst[0][1])))
save(RES, "Q3b_worst_and_cleanest_hour_top_cities",
     ["city", "worst_hour", "worst_mean_aqi", "cleanest_hour", "cleanest_mean_aqi", "swing"], rows)
print("\nRuntime: %.1f s" % (time.time() - t0))
sc.stop()
