# 03_forecast.py - Next-day city AQI forecast: linear regression trained IN SPARK
# via distributed normal equations (each partition computes X'X and X'y, Spark sums them,
# the small 6x6 system is solved on the driver). No NumPy/MLlib needed (not on this VM).
# Train: 2017-2022   Test: 2023 (unseen future data - no shuffling across time)
# Compared with two baselines: persistence (tomorrow = today) and seasonal normal (city-month mean)
from __future__ import print_function
import sys
import time
import math
import datetime
from common import start, load, save, r1

CUR, RES = sys.argv[1], sys.argv[2]
TEST_YEAR = 2023
sc, sqlc = start("AQI-03-Forecast")
t0 = time.time()
daily, hourly, cityday = load(sqlc, CUR)


def band(a):
    return 0 if a <= 50 else 1 if a <= 100 else 2 if a <= 200 else 3 if a <= 300 else \
        4 if a <= 400 else 5


def make_rows(kv):
    # one city's daily series -> rows of (features, target) using only PAST days
    city, recs = kv
    series = dict([(d, a) for d, a in recs])
    out = []
    for d in series:
        day = datetime.datetime.strptime(d, "%Y-%m-%d").date()
        nxt = (day + datetime.timedelta(days=1)).isoformat()
        if nxt not in series:
            continue
        past = []
        for k in range(0, 7):                      # today and the 6 days before
            p = (day - datetime.timedelta(days=k)).isoformat()
            if p not in series:
                break
            past.append(series[p])
        if len(past) < 7:
            continue
        tday = day + datetime.timedelta(days=1)
        out.append((city, tday.year, tday.month, tday.isoweekday(),
                    past[0], past[1], past[2], sum(past) / 7.0, series[nxt]))
    return out

rows = (cityday.select("city", "date", "aqi").rdd
        .map(lambda r: (r[0], (r[1], r[2]))).groupByKey()
        .flatMap(make_rows))
rows.cache()
print("[%.0fs] supervised rows: %d" % (time.time() - t0, rows.count()))

# seasonal normal per city-month, from TRAINING years only (no leakage from 2023)
train_rows = rows.filter(lambda x: x[1] < TEST_YEAR)
clim = (train_rows.map(lambda x: ((x[0], x[2]), (x[8], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda s: s[0] / s[1]).collectAsMap())
bclim = sc.broadcast(clim)


FEATURES = ["intercept", "today", "yesterday", "2_days_ago", "7day_mean", "seasonal_normal"]


def to_xy(x):
    c = bclim.value.get((x[0], x[2]))
    if c is None:
        return None
    return (x[1], [1.0, x[4], x[5], x[6], x[7], c], x[8])      # (year, features, target)

data = rows.map(to_xy).filter(lambda z: z is not None)
train = data.filter(lambda z: z[0] < TEST_YEAR).cache()
test = data.filter(lambda z: z[0] == TEST_YEAR).cache()
print("[%.0fs] train rows: %d | test rows (%d): %d"
      % (time.time() - t0, train.count(), TEST_YEAR, test.count()))
K = len(FEATURES)


def part_stats(it):
    # one partition -> its own X'X (K x K) and X'y (K)
    xtx = [[0.0] * K for _ in range(K)]
    xty = [0.0] * K
    for _, f, y in it:
        for i in range(K):
            xty[i] += f[i] * y
            for j in range(K):
                xtx[i][j] += f[i] * f[j]
    yield (xtx, xty)


def add_stats(a, b):
    return ([[a[0][i][j] + b[0][i][j] for j in range(K)] for i in range(K)],
            [a[1][i] + b[1][i] for i in range(K)])

XtX, Xty = train.mapPartitions(part_stats).reduce(add_stats)


def solve(A, b):
    # Gaussian elimination with partial pivoting (tiny K x K system, on the driver)
    n = len(b)
    M = [A[i][:] + [b[i]] for i in range(n)]
    for i in range(n):
        M[i][i] += 1e-6 * M[i][i]                              # tiny ridge for stability
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(M[r][c]))
        M[c], M[p] = M[p], M[c]
        for r in range(c + 1, n):
            f = M[r][c] / M[c][c]
            for k in range(c, n + 1):
                M[r][k] -= f * M[c][k]
    w = [0.0] * n
    for i in range(n - 1, -1, -1):
        w[i] = (M[i][n] - sum([M[i][k] * w[k] for k in range(i + 1, n)])) / M[i][i]
    return w

W = solve(XtX, Xty)
print("[%.0fs] model trained (distributed normal equations)" % (time.time() - t0))
save(RES, "F0_model_coefficients", ["feature", "weight"],
     [(FEATURES[i], round(W[i], 4)) for i in range(K)], K)
bW = sc.broadcast(W)

# (actual, model, persistence, seasonal)
res = test.map(lambda z: (z[2], sum([bW.value[i] * z[1][i] for i in range(K)]),
                          z[1][1], z[1][5])).collect()


def metrics(name, idx):
    n = len(res)
    err = [r[idx] - r[0] for r in res]
    mae = sum([abs(e) for e in err]) / n
    rmse = math.sqrt(sum([e * e for e in err]) / n)
    cat = 100.0 * len([r for r in res if band(r[idx]) == band(r[0])]) / n
    # "unhealthy tomorrow" alert (AQI > 200): recall = share of real unhealthy days caught
    tp = len([r for r in res if r[0] > 200 and r[idx] > 200])
    fn = len([r for r in res if r[0] > 200 and r[idx] <= 200])
    fp = len([r for r in res if r[0] <= 200 and r[idx] > 200])
    rec = 100.0 * tp / (tp + fn) if tp + fn else 0
    prec = 100.0 * tp / (tp + fp) if tp + fp else 0
    return (name, r1(mae), r1(rmse), r1(cat), r1(rec), r1(prec))

table = [metrics("Linear regression (Spark)", 1),
         metrics("Persistence: tomorrow = today", 2),
         metrics("Seasonal normal (city-month)", 3)]
save(RES, "F1_forecast_accuracy_2023",
     ["model", "MAE", "RMSE", "category_accuracy_pct",
      "unhealthy_alert_recall_pct", "unhealthy_alert_precision_pct"],
     table)
mae_m, mae_p = table[0][1], table[1][1]
print("Model MAE is %.1f%% lower than persistence"
      % (100.0 * (mae_p - mae_m) / mae_p))
print("\nRuntime: %.1f s" % (time.time() - t0))
sc.stop()
