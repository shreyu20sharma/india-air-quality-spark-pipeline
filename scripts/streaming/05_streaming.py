# 05_streaming.py - Real-time air-quality early-warning with Spark Streaming
#
# Live CPCB data (data.gov.in API: one row per station x pollutant) arrives as CSV files in an
# HDFS landing folder. Every micro-batch Spark:
#   1. parses the new rows (pollutant sub-indices per station)
#   2. computes each station's AQI = max sub-index (India's National AQI rule; needs >= 3
#      pollutants including PM2.5 or PM10) and its dominant pollutant
#   3. keeps the latest reading per station across batches (stateful - duplicates overwrite)
#   4. computes city AQI, compares it with the city's historical normal for this month
#      (Q7 baseline from the batch layer) and raises alerts
#   5. prints a live dashboard and appends alerts / latest snapshot to CSV
#
# spark-submit --master local[2] --driver-memory 1g 05_streaming.py \
#     <hdfs_landing_dir> <hdfs_checkpoint_dir> <baseline_csv> <local_results_dir> [batch_seconds]
from __future__ import print_function
import sys
import os
import csv
import time

from pyspark import SparkContext, SparkConf
from pyspark.streaming import StreamingContext

LANDING, CKPT, BASELINE, RES = sys.argv[1:5]
BATCH = int(sys.argv[5]) if len(sys.argv) > 5 else 20
if not os.path.isdir(RES):
    os.makedirs(RES)

conf = (SparkConf().setAppName("AQI-05-Streaming")
        .set("spark.network.timeout", "600s")
        .set("spark.executor.heartbeatInterval", "60s"))
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")


def category(a):
    if a <= 50:
        return "Good"
    if a <= 100:
        return "Satisfactory"
    if a <= 200:
        return "Moderate"
    if a <= 300:
        return "Poor"
    if a <= 400:
        return "Very Poor"
    return "Severe"


def norm(s):
    return s.strip().lower()


# ---- historical "normal" per city and month, produced by the batch layer (Q7)
baseline = {}
f = open(BASELINE)
rd = csv.reader(f)
next(rd)
for row in rd:
    try:
        baseline[(norm(row[0]), int(row[1]))] = (float(row[2]), float(row[3]))
    except (ValueError, IndexError):
        pass
f.close()
print("Loaded historical baseline for %d city-months" % len(baseline))
b_base = sc.broadcast(baseline)


def parse(line):
    # one CSV line -> ((station), (sortable_time, city, state, pollutant, value)) or None
    if sys.version_info[0] < 3:
        line = line.encode("utf-8")
    try:
        r = next(csv.reader([line]))
    except Exception:
        return None
    if len(r) != 11 or r[0] == "country":
        return None
    try:
        v = float(r[10])
    except ValueError:
        return None                                        # "NA" readings
    ts = r[4]                                              # dd-mm-yyyy HH:MM:SS
    if len(ts) < 19:
        return None
    sortable = ts[6:10] + "-" + ts[3:5] + "-" + ts[0:2] + ts[10:19]
    return ((r[3], sortable), (r[2], r[1], r[7].upper(), v))


def station_aqi(kv):
    # all pollutant rows of one station-hour -> (station, (time, city, state, aqi, dominant))
    (station, t), rows = kv
    best = {}
    city = state = None
    for c, s, p, v in rows:
        city, state = c, s
        best[p] = max(v, best.get(p, v))
    has_pm = "PM2.5" in best or "PM10" in best
    if len(best) < 3 or not has_pm:
        return None                                        # not enough data for a valid AQI
    dom = max(best.keys(), key=lambda p: best[p])
    return (station, (t, city, state, best[dom], dom))


def keep_latest(new, old):
    # stateful: the newest reading per station wins (re-polled duplicates simply overwrite)
    cand = list(new)
    if old is not None:
        cand.append(old)
    if not cand:
        return old
    return max(cand, key=lambda x: x[0])


ssc = StreamingContext(sc, BATCH)
ssc.checkpoint(CKPT)

rows = ssc.textFileStream(LANDING).map(parse).filter(lambda x: x is not None)
stations = rows.groupByKey().map(station_aqi).filter(lambda x: x is not None)
latest = stations.updateStateByKey(keep_latest)


LAST = {"sig": None}


def dashboard(t, rdd):
    snap = rdd.collect()
    if not snap:
        print("[%s] waiting for data ..." % t.strftime("%H:%M:%S"))
        return
    sig = sorted([(st, v[0]) for st, v in snap])
    if sig == LAST["sig"]:
        print("[%s] no new readings - dashboard unchanged (%d stations)"
              % (t.strftime("%H:%M:%S"), len(snap)))
        return
    LAST["sig"] = sig
    cities = {}
    newest = max([v[0] for _, v in snap])
    for st, (ts, city, state, aqi, dom) in snap:
        c = cities.setdefault(city, {"state": state, "aqis": [], "dom": {}})
        c["aqis"].append(aqi)
        c["dom"][dom] = c["dom"].get(dom, 0) + 1
    table, alerts = [], []
    month = int(newest[5:7])
    for city, c in cities.items():
        a = sum(c["aqis"]) / len(c["aqis"])
        dom = max(c["dom"].keys(), key=lambda p: c["dom"][p])
        m, s = b_base.value.get((norm(city), month), (None, None))
        z = (a - m) / s if m is not None and s and s > 0 else None
        flags = []
        if a > 300:
            flags.append("HEALTH ALERT: %s" % category(a))
        if z is not None and z >= 2:
            flags.append("ANOMALY: %.1f std above normal" % z)
        row = (city, c["state"], len(c["aqis"]), round(a, 1), category(a), dom,
               None if m is None else round(m, 1), None if z is None else round(z, 2),
               "; ".join(flags))
        table.append(row)
        if flags:
            alerts.append(row)
    table.sort(key=lambda x: -x[3])
    counts = {}
    for r in table:
        counts[r[4]] = counts.get(r[4], 0) + 1
    order = ["Good", "Satisfactory", "Moderate", "Poor", "Very Poor", "Severe"]

    print("\n" + "=" * 100)
    print(" LIVE AIR QUALITY  |  batch %s  |  stations: %d  |  cities: %d  |  latest reading: %s"
          % (t.strftime("%H:%M:%S"), len(snap), len(table), newest))
    print(" Cities by category: " + "  ".join(["%s=%d" % (k, counts.get(k, 0)) for k in order]))
    print("-" * 100)
    print(" %-18s %-15s %4s %6s %-10s %-6s %7s %6s  %s"
          % ("city", "state", "stns", "AQI", "category", "main", "normal", "z", "alert"))
    for r in table[:12]:
        print(" %-18s %-15s %4d %6.1f %-10s %-6s %7s %6s  %s"
              % (r[0][:18], r[1][:15], r[2], r[3], r[4], r[5], r[6], r[7], r[8]))
    print(" ALERTS this batch: %d" % len(alerts))

    # outputs for the report / downstream apps
    hdr = ["batch_time", "city", "state", "stations", "aqi", "category", "dominant_pollutant",
           "normal_for_month", "z_score", "alert"]
    bt = t.strftime("%Y-%m-%d %H:%M:%S")
    f = open(os.path.join(RES, "S1_latest_city_snapshot.csv"), "w")
    w = csv.writer(f)
    w.writerow(hdr)
    for r in table:
        w.writerow([bt] + [x.encode("utf-8") if sys.version_info[0] < 3 and
                           isinstance(x, unicode) else x for x in r])   # noqa: F821
    f.close()
    path = os.path.join(RES, "S2_alert_log.csv")
    new = not os.path.exists(path)
    f = open(path, "a")
    w = csv.writer(f)
    if new:
        w.writerow(hdr)
    for r in alerts:
        w.writerow([bt] + [x.encode("utf-8") if sys.version_info[0] < 3 and
                           isinstance(x, unicode) else x for x in r])   # noqa: F821
    f.close()

latest.foreachRDD(dashboard)
print("Watching %s every %d s ... (Ctrl+C to stop)" % (LANDING, BATCH))
ssc.start()
ssc.awaitTermination()
