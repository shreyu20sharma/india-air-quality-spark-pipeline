# 04_benchmark.py - Performance benchmarking of the pipeline design choices
#   B1 storage format : raw CSV.gz (parse on the fly) vs Parquet vs Parquet cached in memory
#   B2 scalability    : 25% / 50% / 100% of the hourly data
#   B3 parallelism    : run this script twice, with --master local[1] and local[2]
# Each timing = median of 3 runs (after 1 warm-up run). Results appended to benchmark CSVs.
from __future__ import print_function
import sys
import os
import csv
import time
from pyspark.sql import functions as F
from common import start

RAW, CUR, RES = sys.argv[1], sys.argv[2], sys.argv[3]
ONLY_B2 = len(sys.argv) > 4 and sys.argv[4] == "b2"          # optional: rerun scalability only
sc, sqlc = start("AQI-04-Benchmark")
CORES = sc.master                                    # e.g. local[1] or local[2]
RUNS = 3
if not os.path.isdir(RES):
    os.makedirs(RES)


def timed(fn):
    fn()                                              # warm-up (JVM, file cache)
    ts = []
    for _ in range(RUNS):
        t = time.time()
        fn()
        ts.append(time.time() - t)
    ts.sort()
    return ts[len(ts) // 2]


def append(name, header, row):
    path = os.path.join(RES, name + ".csv")
    new = not os.path.exists(path)
    f = open(path, "a")
    w = csv.writer(f)
    if new:
        w.writerow(header)
    w.writerow(row[:-1] + [round(row[-1], 2)])
    f.close()
    print("  %-45s %s" % (" | ".join([str(x) for x in row[:-1]]), "%.2f s" % row[-1]))


# ------------------------------------------------ the benchmark query
# "Monthly mean AQI across all hourly readings" (full scan of 12.5M values + aggregation)

def raw_query():
    def parse(lines):
        import csv as c
        if sys.version_info[0] < 3:
            lines = (l.encode("utf-8") for l in lines)
        for rec in c.reader(lines):
            if len(rec) == 29 and rec[0] != "Station ID":
                m = int(rec[4][5:7])
                for h in range(24):
                    v = rec[5 + h].strip()
                    if v:
                        a = int(float(v))
                        if 0 <= a <= 500:
                            yield (m, (a, 1))
    return (sc.textFile(RAW).mapPartitions(parse)
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])).collect())

hourly = sqlc.read.parquet(CUR + "/hourly").select("mon", "hr", "aqi")


def pq_query(df):
    return df.groupBy("mon").agg(F.avg("aqi")).collect()


if not ONLY_B2:
    print("\n=== B1 storage format (%s) ===" % CORES)
    H = ["cores", "storage", "query", "median_seconds"]
    append("B1_storage_format", H, [CORES, "raw CSV.gz (parse on the fly)", "monthly mean",
                                    timed(raw_query)])
    append("B1_storage_format", H, [CORES, "Parquet (columnar)", "monthly mean",
                                    timed(lambda: pq_query(hourly))])
    hourly.cache().count()
    append("B1_storage_format", H, [CORES, "Parquet cached in memory", "monthly mean",
                                    timed(lambda: pq_query(hourly))])
    hourly.unpersist()

print("\n=== B2 scalability (%s, Parquet) ===" % CORES)
H2 = ["cores", "fraction", "rows", "median_seconds"]
for frac in (0.25, 0.5, 1.0):
    # materialise each subset in memory FIRST, so the timed query only touches that subset
    # (sample() alone would still scan the full dataset on every run)
    sub = hourly if frac == 1.0 else hourly.sample(False, frac, 42)
    sub = sub.cache()
    n = sub.count()
    append("B2_scalability", H2, [CORES, frac, n, timed(lambda: pq_query(sub))])
    sub.unpersist()

print("\nDone. Re-run with --master local[1] (or local[2]) to add the parallelism comparison.")
sc.stop()
