"""Score trips with the pre-toll model and compute the travel-time gap.

    python -m crisp.score --config configs/local.yaml

For every trip in model.score_months:
  pred_log  what the pre-toll model expects log(duration) to be
  gap_log   label_log - pred_log; negative means faster than expected
  gap_pct   exp(gap_log) - 1, e.g. -0.10 = 10% faster than expected
  pred_min / gap_min  the same in minutes

Training months are scored on their held-out days only, so their gap shows the model's
normal error when there was no toll. Outputs:
  data/scored/service=../year=../month=..     one row per trip
  results/gaps/<model>_summary.csv            by service x month x CRZ status
  results/gaps/<model>_zone_hour.csv          by service x month x pickup zone x hour x CRZ status
"""

from __future__ import annotations

import sys
import time

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from crisp import schema
from crisp.config import base_parser, load_config
from crisp.features import LABEL, PairStats, add_basic_features, load_clean, load_months, split_by_day
from crisp.spark import get_spark
from crisp.storage import models_path, read_json, results_path, write_text

SCORED_COLUMNS = [
    "company", "pickup_ts", "pickup_date", "hour", "dow", "is_weekend",
    "pu_zone", "do_zone", "trip_miles", "duration_min",
    "crz_trip", "within_crz", "fee_charged", "post_toll",
    "pred_log", "pred_min", "gap_log", "gap_min", "gap_pct",
    "period", "service", "year", "month",
]


def score_trips(trips: DataFrame, model: PipelineModel, stats: PairStats, smear: float) -> DataFrame:
    scored = model.transform(stats.apply(add_basic_features(trips)))
    return (
        scored.withColumn("gap_log", F.col(LABEL) - F.col("pred_log"))
        .withColumn("gap_pct", F.exp("gap_log") - 1)
        .withColumn("pred_min", F.exp("pred_log") * F.lit(smear))
        .withColumn("gap_min", F.col("duration_min") - F.col("pred_min"))
    )


def summarize(scored: DataFrame, keys) -> DataFrame:
    """Average gap per group. The mean of gap_log turned back into a percentage is a
    geometric mean, so a few extreme trips cannot dominate it."""
    return (
        scored.groupBy(*keys)
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.avg("gap_log").alias("mean_gap_log"),
            F.stddev("gap_log").alias("sd_gap_log"),
            F.expr("percentile_approx(gap_min, 0.5)").alias("median_gap_min"),
            F.avg("duration_min").alias("mean_duration_min"),
            F.avg("pred_min").alias("mean_pred_min"),
        )
        .withColumn("gap_pct", F.round(100 * (F.exp("mean_gap_log") - 1), 3))
        .orderBy(*keys)
    )


def run(spark, cfg: dict) -> dict:
    """Score trips and write gap tables; returns the summary as pandas."""
    model_cfg = cfg["model"]
    name = model_cfg["name"]
    start = time.time()
    root = models_path(cfg, name)
    meta = read_json(spark, f"{root}/meta.json")
    model = PipelineModel.load(f"{root}/gbt")
    stats = PairStats.load(spark, f"{root}/pair_stats", meta["global_med_log"], meta["min_trips"])

    trips = load_clean(spark, cfg, model_cfg["score_months"])
    # Training months: keep only held-out days (same deterministic split as training).
    trained = [(int(m[:4]), int(m[5:7])) for m in meta["train_months"]]
    in_training = F.lit(False)
    for year, month in trained:
        in_training = in_training | ((F.col("year") == year) & (F.col("month") == month))
    trips = split_by_day(trips, meta["test_fraction"], meta["seed"])
    trips = trips.where(~in_training | F.col("is_test")).withColumn(
        "period",
        F.when(F.col("post_toll"), F.lit("post_toll"))
        .when(in_training, F.lit("pre_toll_heldout"))
        .otherwise(F.lit("pre_toll")),
    )

    scored = score_trips(trips, model, stats, meta["smear"]["gbt"]).select(*SCORED_COLUMNS)
    scored_root = cfg["paths"]["scored"].rstrip("/")
    scored.write.mode("overwrite").partitionBy(*schema.PARTITION_COLUMNS).parquet(scored_root)

    # Aggregate from the written table so the model is not run twice.
    written = load_months(spark, scored_root, model_cfg["score_months"])
    summary = summarize(written, ["service", "year", "month", "period", "crz_trip"])
    zone_hour = summarize(written, ["service", "year", "month", "pu_zone", "hour", "crz_trip"])
    summary_pd = summary.toPandas()
    write_text(spark, results_path(cfg, "gaps", f"{name}_summary.csv"), summary_pd.to_csv(index=False))
    write_text(spark, results_path(cfg, "gaps", f"{name}_zone_hour.csv"), zone_hour.toPandas().to_csv(index=False))

    print_summary(summary_pd)
    print(f"[done] scored trips in {scored_root}, summaries in {results_path(cfg, 'gaps')} ({time.time() - start:.0f}s)")
    return summary_pd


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


def print_summary(summary) -> None:
    rows = summary.to_dict("records")
    print(f"{'service':8} {'month':8} {'period':17} {'CRZ':5} {'trips':>11} {'gap':>8} {'median gap':>11}")
    for r in rows:
        print(
            f"{r['service']:8} {int(r['year'])}-{int(r['month']):02d}  {r['period']:17} {str(r['crz_trip']):5} "
            f"{r['trips']:>11,} {r['gap_pct']:>7.2f}% {r['median_gap_min']:>8.2f} min"
        )


if __name__ == "__main__":
    sys.exit(main())
