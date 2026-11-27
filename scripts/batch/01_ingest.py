# 01_ingest.py  -  Spark ingestion, reshaping and data-quality profiling
# Input : CPCB hourly AQI file (one row per station-day, 24 hourly columns)
# Output: (1) hourly long-format Parquet  (2) daily station Parquet  (3) quality report
# Runs on Spark 1.6 + Python 2.6 (Cloudera QuickStart 5.13), tuned for a 5 GB VM
from __future__ import print_function
import sys
import csv
import time

from pyspark import SparkContext, SparkConf, StorageLevel
from pyspark.sql import SQLContext, Row
from pyspark.sql import functions as F

INPUT, OUT = sys.argv[1], sys.argv[2]
conf = (SparkConf().setAppName("AQI-01-Ingest")
        .set("spark.sql.shuffle.partitions", "16")
        .set("spark.network.timeout", "600s")              # survive long GC pauses
        .set("spark.executor.heartbeatInterval", "60s"))
sc = SparkContext(conf=conf)
sc.setLogLevel("WARN")
sqlc = SQLContext(sc)
sqlc.setConf("spark.sql.shuffle.partitions", "16")
t0 = time.time()


def category(aqi):
    # National AQI (India) bands, CPCB
    if aqi <= 50:
        return "Good"
    if aqi <= 100:
        return "Satisfactory"
    if aqi <= 200:
        return "Moderate"
    if aqi <= 300:
        return "Poor"
    if aqi <= 400:
        return "Very Poor"
    return "Severe"


def parse_partition(lines):
    # csv module handles station names that contain commas inside quotes
    if sys.version_info[0] < 3:
        lines = (l.encode("utf-8") for l in lines)      # Python 2 csv needs bytes
    for rec in csv.reader(lines):
        yield rec


def to_int(v):
    v = v.strip()
    if v == "":
        return None
    try:
        return int(float(v))
    except ValueError:
        return None


def profile(rec):
    # (lines, bad_rows, station_days, readings_present, readings_out_of_range)
    if len(rec) != 29 or rec[0] == "Station ID":
        return (1, 1, 0, 0, 0)
    present, invalid = 0, 0
    for h in range(24):
        a = to_int(rec[5 + h])
        if a is not None:
            present += 1
            if a < 0 or a > 500:
                invalid += 1
    return (1, 0, 1, present, invalid)


def melt(rec):
    # one station-day row  ->  up to 24 valid hourly rows
    out = []
    if len(rec) != 29 or rec[0] == "Station ID":
        return out
    for h in range(24):
        a = to_int(rec[5 + h])
        if a is None or a < 0 or a > 500:
            continue
        out.append(Row(station_id=rec[0], state=rec[1], city=rec[2], station=rec[3],
                       date=rec[4], yr=int(rec[4][0:4]), mon=int(rec[4][5:7]),
                       hr=h, aqi=a))
    return out


def to_daily(rec):
    # one station-day row -> daily summary (CPCB: >= 16 valid hours for a 24-h value)
    vals = []
    for h in range(24):
        a = to_int(rec[5 + h])
        if a is not None and 0 <= a <= 500:
            vals.append(a)
    if len(vals) < 16:
        return None
    mean = float(sum(vals)) / len(vals)
    return Row(station_id=rec[0], state=rec[1], city=rec[2], station=rec[3],
               date=rec[4], yr=int(rec[4][0:4]), mon=int(rec[4][5:7]),
               aqi_mean=round(mean, 1), aqi_max=max(vals), n_hours=len(vals),
               category=category(mean))


# ---------------------------------------------------------------- 1. parse + profile raw
recs = sc.textFile(INPUT).repartition(8).mapPartitions(parse_partition)
recs.persist(StorageLevel.MEMORY_AND_DISK)
p = recs.map(profile).reduce(lambda a, b: tuple([a[i] + b[i] for i in range(5)]))
n_lines, n_bad, n_sd, n_present, n_invalid = p
n_bad -= 1                                                         # header line

# de-duplicate at station-day level (562k wide rows) BEFORE reshaping (12M+ rows)
# key = (station name, date): 'Station ID' in the source is a city-level ID
valid = (recs.filter(lambda r: len(r) == 29 and r[0] != "Station ID")
             .map(lambda r: ((r[3], r[4]), r))
             .reduceByKey(lambda a, b: a, 16)
             .values())
valid.persist(StorageLevel.MEMORY_AND_DISK)
n_unique_sd = valid.count()
recs.unpersist()
print("[%.0fs] raw profiled and de-duplicated" % (time.time() - t0))

# ---------------------------------------------------------------- 2. reshape + write hourly and daily (no shuffle)
hourly = sqlc.createDataFrame(valid.flatMap(melt))
hourly.write.mode("overwrite").parquet(OUT + "/hourly")
print("[%.0fs] hourly parquet written" % (time.time() - t0))

daily = sqlc.createDataFrame(valid.map(to_daily).filter(lambda d: d is not None))
daily.write.mode("overwrite").parquet(OUT + "/daily")
valid.unpersist()
print("[%.0fs] daily parquet written" % (time.time() - t0))

# ---------------------------------------------------------------- 3. statistics from the written Parquet
hp = sqlc.read.parquet(OUT + "/hourly")
n_clean = hp.count()
dates = hp.agg(F.min("date"), F.max("date")).collect()[0]
dp = sqlc.read.parquet(OUT + "/daily")
n_daily = dp.count()
n_st = dp.select("station").distinct().count()      # distinct counts on the small daily table
n_ci = dp.select("city").distinct().count()
n_sa = dp.select("state").distinct().count()

n_slots = n_sd * 24
report = [
    ("Input lines (incl. header)", n_lines),
    ("Malformed rows rejected", n_bad),
    ("Station-day records", n_sd),
    ("Duplicate station-day records", n_sd - n_unique_sd),
    ("Hourly slots (station-days x 24)", n_slots),
    ("Hourly readings present", n_present),
    ("Missing hourly readings %", round(100.0 * (n_slots - n_present) / n_slots, 2)),
    ("Out-of-range AQI (<0 or >500) removed", n_invalid),
    ("Clean hourly readings", n_clean),
    ("Valid station-days (>=16 hours)", n_daily),
    ("Date range", "%s to %s" % (dates[0], dates[1])),
    ("Stations / cities / states", "%d / %d / %d" % (n_st, n_ci, n_sa)),
    ("Runtime (s)", round(time.time() - t0, 1)),
]
print("\n========== DATA QUALITY REPORT ==========")
for k, v in report:
    print("%-42s %s" % (k, v))
sc.parallelize(["%s\t%s" % (k, v) for k, v in report], 1) \
  .saveAsTextFile(OUT + "/quality_report_%d" % int(time.time()))
sc.stop()
