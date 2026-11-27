# 02d_hotspots_and_baseline.py - Q6: do city averages hide hotspots?
#                                Q7: "normal" AQI per city & month (baseline for real-time alerts)
# usage: spark-submit --master local[2] --driver-memory 1500m 02d_hotspots_and_baseline.py <curated> <results>
from __future__ import print_function
import sys
import time
from pyspark.sql import functions as F
from common import start, load, save, r1

CUR, RES = sys.argv[1], sys.argv[2]
sc, sqlc = start("AQI-02d-HotspotsBaseline")
t0 = time.time()
daily, hourly, cityday = load(sqlc, CUR)

# Q6 worst individual stations (>= 1 year of data) and spread between Delhi's stations
st = (daily.groupBy("city", "station").agg(F.avg("aqi_mean").alias("a"),
                                            F.count(F.lit(1)).alias("d"))
      .filter("d >= 365").orderBy(F.desc("a")).limit(15).collect())
save(RES, "Q6_worst_stations", ["city", "station", "mean_aqi", "days"],
     [(r["city"], r["station"], r1(r["a"]), r["d"]) for r in st], 15)
dl = (daily.filter(daily.city == "Delhi").groupBy("date")
      .agg((F.max("aqi_mean") - F.min("aqi_mean")).alias("spread"),
           F.count("station").alias("n")).filter("n >= 5"))
sp = dl.agg(F.avg("spread"), F.max("spread"), F.count(F.lit(1))).collect()[0]
save(RES, "Q6b_delhi_station_spread",
     ["avg_daily_spread_between_stations", "max_spread", "days"], [(r1(sp[0]), r1(sp[1]), sp[2])])

# Q7 baseline: mean and std-dev of daily city AQI for every city x month (>= 20 days)
bl = (cityday.groupBy("city", "mon").agg(F.avg("aqi").alias("m"), F.stddev("aqi").alias("s"),
                                         F.count(F.lit(1)).alias("n"))
      .filter("n >= 20").collect())
save(RES, "Q7_city_month_baseline", ["city", "month", "mean_aqi", "std_aqi", "days"],
     [(r["city"], r["mon"], r1(r["m"]), r1(r["s"]), r["n"]) for r in bl], 5)
print("\nRuntime: %.1f s" % (time.time() - t0))
sc.stop()
