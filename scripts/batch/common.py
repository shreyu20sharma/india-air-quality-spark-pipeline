# common.py - shared setup for the analysis scripts (Spark 1.6 + Python 2.6)
from __future__ import print_function
import sys
import os
import csv

from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext
from pyspark.sql import functions as F


def start(app):
    conf = (SparkConf().setAppName(app)
            .set("spark.sql.shuffle.partitions", "16")
            .set("spark.network.timeout", "600s")
            .set("spark.executor.heartbeatInterval", "60s"))
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    sqlc = SQLContext(sc)
    sqlc.setConf("spark.sql.shuffle.partitions", "16")
    return sc, sqlc


def load(sqlc, cur):
    daily = sqlc.read.parquet(cur + "/daily")
    hourly = sqlc.read.parquet(cur + "/hourly")
    # city-day AQI = mean of the city's station daily values
    cityday = (daily.groupBy("state", "city", "date", "yr", "mon")
                    .agg(F.avg("aqi_mean").alias("aqi"), F.count("station").alias("n_st")))
    cityday.cache()
    return daily, hourly, cityday


def txt(x):
    if sys.version_info[0] < 3 and isinstance(x, unicode):    # noqa: F821 (Python 2 only)
        return x.encode("utf-8")
    return str(x)


def r1(x):
    return None if x is None else round(x, 1)


def save(res, name, header, rows, show=15):
    if not os.path.isdir(res):
        os.makedirs(res)
    f = open(os.path.join(res, name + ".csv"), "w")
    w = csv.writer(f)
    w.writerow(header)
    for r in rows:
        w.writerow([txt(x) for x in r])
    f.close()
    print("\n=== %s  (%d rows -> %s.csv) ===" % (name, len(rows), name))
    print(" | ".join(header))
    for r in rows[:show]:
        print(" | ".join([txt(x) for x in r]))


def top_cities(res, n=5):
    # the most-burdened cities, as ranked by 02a (Q1)
    f = open(os.path.join(res, "Q1_city_health_burden.csv"))
    rd = csv.reader(f)
    next(rd)
    out = [row[0] for row in rd][:n]
    f.close()
    return out
