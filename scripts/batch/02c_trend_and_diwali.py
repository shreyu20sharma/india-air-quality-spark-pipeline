# 02c_trend_and_diwali.py - Q4: is air getting better?  Q5: how much does Diwali spike pollution?
# usage: spark-submit --master local[2] --driver-memory 1500m 02c_trend_and_diwali.py <curated> <results>
from __future__ import print_function
import sys
import time
import datetime
from pyspark.sql import functions as F
from common import start, load, save, r1

CUR, RES = sys.argv[1], sys.argv[2]
sc, sqlc = start("AQI-02c-TrendDiwali")
t0 = time.time()
daily, hourly, cityday = load(sqlc, CUR)

# Q4 city trend: first vs last well-covered year (>= 300 days), cities with >= 5-year span
cy = (cityday.groupBy("city", "yr").agg(F.avg("aqi").alias("a"), F.count(F.lit(1)).alias("d"))
      .collect())
yrs = {}
for r in cy:
    if r["d"] >= 300:
        yrs.setdefault(r["city"], {})[r["yr"]] = r["a"]
rows = []
for c, d in yrs.items():
    ks = sorted(d.keys())
    if len(ks) >= 4 and ks[-1] - ks[0] >= 4:
        rows.append((c, ks[0], r1(d[ks[0]]), ks[-1], r1(d[ks[-1]]),
                     r1(100.0 * (d[ks[-1]] - d[ks[0]]) / d[ks[0]])))
rows.sort(key=lambda x: x[5])
save(RES, "Q4_city_trend", ["city", "first_year", "first_mean_aqi", "last_year",
                            "last_mean_aqi", "pct_change"], rows, 10)
if rows:
    print("Cities improved: %d | worsened: %d | (of %d with >=5 years of good coverage)"
          % (len([x for x in rows if x[5] < 0]), len([x for x in rows if x[5] >= 0]), len(rows)))
ny = (cityday.groupBy("yr").agg(F.avg("aqi").alias("a"), F.countDistinct("city").alias("c"))
      .orderBy("yr").collect())
save(RES, "Q4b_national_yearly", ["year", "mean_city_aqi", "cities_reporting"],
     [(r["yr"], r1(r["a"]), r["c"]) for r in ny], 10)

# Q5 Diwali: day after Diwali vs the week before (days -10 .. -4), per city, per year
DIWALI = ["2017-10-19", "2018-11-07", "2019-10-27", "2020-11-14",
          "2021-11-04", "2022-10-24", "2023-11-12"]
want = {}
for d in DIWALI:
    base = datetime.datetime.strptime(d, "%Y-%m-%d").date()
    for off in [1] + list(range(-10, -3)):
        want[(base + datetime.timedelta(days=off)).isoformat()] = (d, off)
win = cityday.filter(cityday.date.isin(list(want.keys()))).select("city", "date", "aqi").collect()
acc = {}
for r in win:
    d, off = want[r["date"]]
    k = (d, r["city"])
    acc.setdefault(k, {"pre": [], "post": None})
    if off == 1:
        acc[k]["post"] = r["aqi"]
    else:
        acc[k]["pre"].append(r["aqi"])
per_year = {}
for (d, c), v in acc.items():
    if v["post"] is not None and len(v["pre"]) >= 4:
        per_year.setdefault(d, []).append((sum(v["pre"]) / len(v["pre"]), v["post"]))
rows = []
for d in DIWALI:
    lst = per_year.get(d, [])
    if lst:
        pre = sum([x[0] for x in lst]) / len(lst)
        post = sum([x[1] for x in lst]) / len(lst)
        up = len([x for x in lst if x[1] > x[0]])
        rows.append((d, len(lst), r1(pre), r1(post), r1(100 * (post - pre) / pre),
                     r1(100.0 * up / len(lst))))
save(RES, "Q5_diwali_effect", ["diwali_date", "cities", "mean_aqi_week_before",
                               "mean_aqi_day_after", "pct_change", "pct_cities_worse"], rows, 10)
print("\nRuntime: %.1f s" % (time.time() - t0))
sc.stop()
