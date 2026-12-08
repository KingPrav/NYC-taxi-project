"""Split-conformal prediction intervals for trip duration.

On calibration days (never used for training) we measure residuals
r = actual_log - predicted_log. The alpha/2 and 1 - alpha/2 quantiles of r give an
interval [pred + q_lo, pred + q_hi] that contains the actual duration for about
1 - alpha of new trips, whatever the model. Intervals are asymmetric because delays
are larger than speed-ups.

Quantiles are taken per group (service x distance band, "Mondrian" conformal):
a 1-mile trip varies far more, relatively, than a 10-mile trip, so one width for all
trips would be too wide for some and too narrow for others.
"""

from __future__ import annotations

import math
from typing import Dict

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from crisp.features import LABEL

PRED = "pred_log"
DISTANCE_BANDS = [1.0, 3.0, 7.0]  # miles: <1, 1-3, 3-7, 7+
MIN_GROUP = 200                   # smaller groups fall back to the overall quantiles


def group_key() -> Column:
    band = F.when(F.col("trip_miles") < DISTANCE_BANDS[0], F.lit("lt1"))
    for low, high in zip(DISTANCE_BANDS, DISTANCE_BANDS[1:]):
        band = band.when(F.col("trip_miles") < high, F.lit(f"{low:g}-{high:g}"))
    band = band.otherwise(F.lit(f"{DISTANCE_BANDS[-1]:g}plus"))
    return F.concat_ws("|", F.col("service"), band)


def fit(calib: DataFrame, alpha: float) -> dict:
    """Residual quantiles per group from calibration predictions."""
    lo_q, hi_q = alpha / 2, 1 - alpha / 2

    def quantiles(df: DataFrame, keys):
        return df.groupBy(*keys).agg(
            F.count(F.lit(1)).alias("n"),
            F.expr(f"percentile_approx({LABEL} - {PRED}, array({lo_q}, {hi_q}), 10000)").alias("q"),
        )

    with_key = calib.withColumn("_group", group_key())
    groups: Dict[str, list] = {}
    for row in quantiles(with_key, ["_group"]).collect():
        if row["n"] >= MIN_GROUP:
            groups[row["_group"]] = [float(row["q"][0]), float(row["q"][1])]
    overall = quantiles(with_key, []).collect()[0]
    if not overall["n"]:
        raise ValueError("no calibration trips: raise model.calib_fraction")
    return {
        "alpha": alpha,
        "n_calib": int(overall["n"]),
        "overall": [float(overall["q"][0]), float(overall["q"][1])],
        "groups": groups,
    }


def apply(df: DataFrame, conf: dict) -> DataFrame:
    """Add pred_lo_log and pred_hi_log (the interval on the log scale)."""
    key = group_key()
    lo = F.lit(conf["overall"][0])
    hi = F.lit(conf["overall"][1])
    for name, (q_lo, q_hi) in conf["groups"].items():
        lo = F.when(key == name, F.lit(q_lo)).otherwise(lo)
        hi = F.when(key == name, F.lit(q_hi)).otherwise(hi)
    return df.withColumn("pred_lo_log", F.col(PRED) + lo).withColumn("pred_hi_log", F.col(PRED) + hi)


def coverage(df: DataFrame) -> dict:
    """Share of trips inside, below and above their interval, overall."""
    y = F.col(LABEL)
    row = df.agg(
        F.avg(((y >= F.col("pred_lo_log")) & (y <= F.col("pred_hi_log"))).cast("double")).alias("inside"),
        F.avg((y < F.col("pred_lo_log")).cast("double")).alias("faster"),
        F.avg((y > F.col("pred_hi_log")).cast("double")).alias("slower"),
        F.avg(F.exp("pred_hi_log") - F.exp("pred_lo_log")).alias("mean_width_min"),
    ).collect()[0]
    return {k: (None if row[k] is None or math.isnan(row[k]) else round(row[k], 4)) for k in row.asDict()}
