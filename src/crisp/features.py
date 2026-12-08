"""Model inputs: the day-based split, zone-pair statistics, and feature columns.

The target is log(duration in minutes). Errors on the log scale are relative, so a
2-minute miss on a 5-minute trip counts more than on a 60-minute trip, and the
travel-time gap exp(actual_log - predicted_log) - 1 reads directly as a percentage.

Zone-pair statistics are computed from training trips only and joined onto any set
of trips (train, test or 2025). They carry the "how long does A to B usually take"
knowledge that trees would otherwise need hundreds of splits to learn.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LABEL = "label_log"

# Columns handed to the learners. Categorical ones get indexed / one-hot encoded.
CATEGORICAL = ["pu_zone", "do_zone", "hour", "dow", "company_idx"]
CONTINUOUS = ["log_miles", "pair_med_log", "baseline_log"]


def load_months(spark, root: str, months: List[str]) -> DataFrame:
    """Rows of a service/year/month partitioned table for the given YYYY-MM months.
    Filtering on partition columns means Spark only opens those months' folders."""
    cond = F.lit(False)
    for m in months:
        cond = cond | ((F.col("year") == int(m[:4])) & (F.col("month") == int(m[5:7])))
    return spark.read.parquet(root).where(cond)


def load_clean(spark, cfg: dict, months: List[str]) -> DataFrame:
    from crisp.storage import clean_root

    return load_months(spark, clean_root(cfg), months)


def add_basic_features(df: DataFrame) -> DataFrame:
    return df.withColumn(LABEL, F.log("duration_min")).withColumn("log_miles", F.log("trip_miles"))


def split_by_day(df: DataFrame, test_fraction: float, seed: int, calib_fraction: float = 0.0) -> DataFrame:
    """Add is_test and is_calib. Whole days go to each set, so correlated same-day trips
    never sit on both sides of a split (a random row split would leak and flatter R²).
    Calibration days are used only to size the prediction intervals."""
    bucket = F.abs(F.hash(F.col("pickup_date").cast("string"), F.lit(seed))) % 1000
    test_cut = int(round(test_fraction * 1000))
    calib_cut = test_cut + int(round(calib_fraction * 1000))
    return df.withColumn("is_test", bucket < test_cut).withColumn(
        "is_calib", (bucket >= test_cut) & (bucket < calib_cut)
    )


@dataclass
class PairStats:
    """Median log duration per zone pair and per zone pair x hour, from training trips."""

    pair: DataFrame          # pu_zone, do_zone, pair_med_log, pair_n
    pair_hour: DataFrame     # pu_zone, do_zone, hour, ph_med_log, ph_n
    global_med_log: float
    min_trips: int

    @classmethod
    def fit(cls, train: DataFrame, min_trips: int) -> "PairStats":
        median = lambda c: F.expr(f"percentile_approx({c}, 0.5, 1000)")  # noqa: E731
        pair = train.groupBy("pu_zone", "do_zone").agg(
            median(LABEL).alias("pair_med_log"), F.count(F.lit(1)).alias("pair_n")
        )
        pair_hour = train.groupBy("pu_zone", "do_zone", "hour").agg(
            median(LABEL).alias("ph_med_log"), F.count(F.lit(1)).alias("ph_n")
        )
        global_med = train.agg(median(LABEL)).collect()[0][0]
        return cls(pair, pair_hour, float(global_med), min_trips)

    def apply(self, df: DataFrame) -> DataFrame:
        """Add pair_med_log and baseline_log, falling back to coarser medians when a
        pair (or pair x hour) has fewer than min_trips training trips."""
        g = F.lit(self.global_med_log)
        pair = F.broadcast(self.pair)
        pair_hour = F.broadcast(self.pair_hour)
        out = df.join(pair, ["pu_zone", "do_zone"], "left").join(pair_hour, ["pu_zone", "do_zone", "hour"], "left")
        pair_ok = F.col("pair_n") >= self.min_trips
        ph_ok = F.col("ph_n") >= self.min_trips
        pair_med = F.when(pair_ok, F.col("pair_med_log")).otherwise(g)
        baseline = F.when(ph_ok, F.col("ph_med_log")).otherwise(pair_med)
        return (
            out.withColumn("pair_med_log", pair_med)
            .withColumn("baseline_log", baseline)
            .drop("pair_n", "ph_med_log", "ph_n")
        )

    def save(self, path: str) -> None:
        self.pair.write.mode("overwrite").parquet(f"{path}/pair")
        self.pair_hour.write.mode("overwrite").parquet(f"{path}/pair_hour")

    @classmethod
    def load(cls, spark, path: str, global_med_log: float, min_trips: int) -> "PairStats":
        return cls(spark.read.parquet(f"{path}/pair"), spark.read.parquet(f"{path}/pair_hour"), global_med_log, min_trips)


def feature_columns() -> List[str]:
    return CATEGORICAL + CONTINUOUS
