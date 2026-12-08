"""Score trips with the pre-toll model and compute the travel-time gap.

    python -m crisp.score --config configs/local.yaml

For every trip in model.score_months:
  pred_log   what the pre-toll model expects log(duration) to be
  gap_log    label_log - pred_log; negative means faster than expected
  gap_pct    exp(gap_log) - 1, e.g. -0.10 = 10% faster than expected
  pred_lo_log / pred_hi_log   80% prediction interval (see crisp.conformal)
  faster_than_interval        actual time below the interval: unusually fast.
                              Without a toll about alpha/2 (10%) of trips are.

Periods: "post" = pickup on or after analysis.event_start (the toll start, or a fake
date for the placebo), "pre_heldout" = held-out days of the training months (the model
never saw them), "pre" = other months before the event.

The model runs once. Its output is summed into day-level cells
(service x date x period x toll status x pickup zone x hour), saved as
data/scored/<model>/cells; every summary and the DiD are built from those sums.
Outputs:
  data/scored/<model>/cells               day-level sums (~30 MB a month)
  data/scored/<model>/trips               per-trip rows, only if model.write_trips
  results/gaps/<model>_summary.csv        by service x month x period x toll status
  results/gaps/<model>_zone_hour.csv      by service x month x pickup zone x hour x toll status
"""

from __future__ import annotations

import sys
import time
from typing import List

import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from crisp import conformal, schema
from crisp.config import base_parser, load_config
from crisp.features import LABEL, PairStats, add_basic_features, load_clean, split_by_day
from crisp.spark import get_spark
from crisp.storage import models_path, read_json, results_path, write_text

CELL_KEYS = ["service", "year", "month", "pickup_date", "period", "crz_trip", "pu_zone", "hour"]
SUMS = [
    "trips", "sum_gap_log", "sum_gap_log_sq", "sum_gap_min", "sum_duration_min",
    "sum_pred_min", "n_faster", "n_slower",
]
TRIP_COLUMNS = [
    "company", "pickup_ts", "pickup_date", "hour", "dow", "pu_zone", "do_zone", "trip_miles",
    "duration_min", "crz_trip", "within_crz", "fee_charged", "pred_min", "pred_lo_min",
    "pred_hi_min", "gap_min", "gap_pct", "faster_than_interval", "period", "service", "year", "month",
]


def event_start(cfg: dict) -> str:
    return (cfg.get("analysis") or {}).get("event_start") or cfg["toll_start"]


def score_trips(trips: DataFrame, model: PipelineModel, stats: PairStats, smear: float, conf: dict) -> DataFrame:
    scored = conformal.apply(model.transform(stats.apply(add_basic_features(trips))), conf)
    y = F.col(LABEL)
    return (
        scored.withColumn("gap_log", y - F.col("pred_log"))
        .withColumn("gap_pct", F.exp("gap_log") - 1)
        .withColumn("pred_min", F.exp("pred_log") * F.lit(smear))
        .withColumn("gap_min", F.col("duration_min") - F.col("pred_min"))
        .withColumn("pred_lo_min", F.exp("pred_lo_log"))
        .withColumn("pred_hi_min", F.exp("pred_hi_log"))
        .withColumn("faster_than_interval", y < F.col("pred_lo_log"))
        .withColumn("slower_than_interval", y > F.col("pred_hi_log"))
    )


def to_cells(scored: DataFrame) -> DataFrame:
    """Sums per day-level cell. Means, standard deviations and shares of any coarser
    grouping can be rebuilt exactly from these sums."""
    return scored.groupBy(*CELL_KEYS).agg(
        F.count(F.lit(1)).alias("trips"),
        F.sum("gap_log").alias("sum_gap_log"),
        F.sum(F.col("gap_log") ** 2).alias("sum_gap_log_sq"),
        F.sum("gap_min").alias("sum_gap_min"),
        F.sum("duration_min").alias("sum_duration_min"),
        F.sum("pred_min").alias("sum_pred_min"),
        F.sum(F.col("faster_than_interval").cast("long")).alias("n_faster"),
        F.sum(F.col("slower_than_interval").cast("long")).alias("n_slower"),
    )


def summarize(cells: DataFrame, keys: List[str]) -> pd.DataFrame:
    """Re-aggregate cells. gap_pct comes from the mean log gap (a geometric mean), so a
    few extreme trips cannot dominate it."""
    g = cells.groupBy(*keys).agg(*[F.sum(c).alias(c) for c in SUMS]).orderBy(*keys).toPandas()
    n = g["trips"].astype(float)
    mean = g["sum_gap_log"] / n
    out = g[keys].copy()
    out["trips"] = g["trips"]
    out["mean_gap_log"] = mean.round(6)
    out["sd_gap_log"] = np.sqrt(((g["sum_gap_log_sq"] - n * mean**2) / (n - 1).clip(lower=1)).clip(lower=0)).round(6)
    out["gap_pct"] = (100 * np.expm1(mean)).round(3)
    out["mean_gap_min"] = (g["sum_gap_min"] / n).round(3)
    out["mean_duration_min"] = (g["sum_duration_min"] / n).round(3)
    out["mean_pred_min"] = (g["sum_pred_min"] / n).round(3)
    out["pct_faster_than_interval"] = (100 * g["n_faster"] / n).round(2)
    out["pct_slower_than_interval"] = (100 * g["n_slower"] / n).round(2)
    return out


def cells_path(cfg: dict, name: str) -> str:
    return f"{cfg['paths']['scored'].rstrip('/')}/{name}/cells"


def run(spark, cfg: dict) -> pd.DataFrame:
    """Score trips, write the day-level cells and the summary tables; returns the summary."""
    model_cfg = cfg["model"]
    name = model_cfg["name"]
    start = time.time()
    root = models_path(cfg, name)
    meta = read_json(spark, f"{root}/meta.json")
    model = PipelineModel.load(f"{root}/gbt")
    stats = PairStats.load(spark, f"{root}/pair_stats", meta["global_med_log"], meta["min_trips"])

    trips = load_clean(spark, cfg, model_cfg["score_months"])
    # Training months: keep only held-out test days (same deterministic split as training).
    in_training = F.lit(False)
    for m in meta["train_months"]:
        in_training = in_training | ((F.col("year") == int(m[:4])) & (F.col("month") == int(m[5:7])))
    trips = split_by_day(trips, meta["test_fraction"], meta["seed"], meta.get("calib_fraction", 0.0))
    after = F.col("pickup_ts") >= F.lit(event_start(cfg)).cast("timestamp")
    trips = trips.where(~in_training | F.col("is_test")).withColumn(
        "period", F.when(after, F.lit("post")).when(in_training, F.lit("pre_heldout")).otherwise(F.lit("pre"))
    )

    scored = score_trips(trips, model, stats, meta["smear"]["gbt"], meta["conformal"])
    write_trips = bool(model_cfg.get("write_trips", False))
    if write_trips:
        scored = scored.persist()
        trips_root = f"{cfg['paths']['scored'].rstrip('/')}/{name}/trips"
        scored.select(*TRIP_COLUMNS).write.mode("overwrite").partitionBy(*schema.PARTITION_COLUMNS).parquet(trips_root)
    to_cells(scored).write.mode("overwrite").parquet(cells_path(cfg, name))
    if write_trips:
        scored.unpersist()

    cells = spark.read.parquet(cells_path(cfg, name))
    summary = summarize(cells, ["service", "year", "month", "period", "crz_trip"])
    zone_hour = summarize(cells, ["service", "year", "month", "pu_zone", "hour", "crz_trip"])
    write_text(spark, results_path(cfg, "gaps", f"{name}_summary.csv"), summary.to_csv(index=False))
    write_text(spark, results_path(cfg, "gaps", f"{name}_zone_hour.csv"), zone_hour.to_csv(index=False))

    print_summary(summary)
    print(f"[done] cells in {cells_path(cfg, name)}, summaries in {results_path(cfg, 'gaps')} ({time.time() - start:.0f}s)")
    return summary


def print_summary(summary: pd.DataFrame) -> None:
    print(f"{'service':8} {'month':8} {'period':12} {'CRZ':5} {'trips':>11} {'gap':>8} {'faster than 80% PI':>19}")
    for r in summary.to_dict("records"):
        print(
            f"{r['service']:8} {int(r['year'])}-{int(r['month']):02d}  {r['period']:12} {str(r['crz_trip']):5} "
            f"{int(r['trips']):>11,} {r['gap_pct']:>7.2f}% {r['pct_faster_than_interval']:>18.1f}%"
        )


def main(argv=None) -> int:
    parser = base_parser("Score trips with the pre-toll model and compute travel-time gaps.")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.set)
    spark = get_spark(cfg, "crisp-score")
    try:
        run(spark, cfg)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
