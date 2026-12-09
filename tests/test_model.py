"""Phase 2: training and scoring must recover a known toll effect from synthetic trips.

Synthetic world: four zone pairs (two touch the toll zone), rush-hour slowdowns and
random noise. In March 2025 toll-zone trips are 10% faster (or unchanged, for the
no-effect case); everything else is unchanged. The pipeline should report about -10%
for toll-zone trips, about 0% for the rest and on held-out pre-toll days, 80% intervals
that cover about 80% of trips, and a DiD whose CI excludes zero only when there is an
effect.
"""

import math
import random
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from crisp import did, score, train
from crisp.features import split_by_day
from crisp.schema import CLEAN_COLUMNS, PARTITION_COLUMNS
from crisp.zones import crz_zone_ids

PAIRS = {  # (pickup, drop-off): (minutes off-peak, miles)
    (161, 231): (20.0, 3.1),   # Midtown -> TriBeCa, toll zone
    (161, 7): (25.0, 5.0),     # Midtown -> Astoria, leaves the toll zone
    (7, 138): (12.0, 3.4),     # Astoria -> LaGuardia
    (132, 138): (15.0, 10.0),  # JFK -> LaGuardia
}


def synthetic_month(year, month, rng, toll_effect):
    crz = crz_zone_ids()
    rows = []
    for day in range(1, 32):
        for hour in range(24):
            rush = 1.3 if hour in (7, 8, 9, 16, 17, 18, 19) else 1.0
            for (pu, do), (minutes, miles) in PAIRS.items():
                for _ in range(2):
                    crz_trip = pu in crz or do in crz
                    effect = toll_effect if (year == 2025 and crz_trip) else 1.0
                    duration = minutes * rush * effect * math.exp(rng.gauss(0, 0.1))
                    pickup = datetime(year, month, day, hour, rng.randrange(60))
                    dow = (pickup.isoweekday() % 7) + 1  # Spark: 1 = Sunday
                    rows.append({
                        "company": "uber",
                        "pickup_ts": pickup,
                        "dropoff_ts": pickup + timedelta(minutes=duration),
                        "pickup_date": pickup.date(),
                        "hour": hour,
                        "dow": dow,
                        "is_weekend": dow in (1, 7),
                        "pu_zone": pu,
                        "do_zone": do,
                        "trip_miles": miles * (1 + rng.uniform(-0.05, 0.05)),
                        "duration_min": duration,
                        "speed_mph": miles / (duration / 60),
                        "fare": 20.0,
                        "congestion_surcharge": 2.75,
                        "cbd_fee": 1.5 if (year == 2025 and crz_trip) else 0.0,
                        "pu_crz": pu in crz,
                        "do_crz": do in crz,
                        "crz_trip": crz_trip,
                        "within_crz": pu in crz and do in crz,
                        "fee_charged": year == 2025 and crz_trip,
                        "post_toll": year == 2025,
                        "service": "hvfhv",
                        "year": year,
                        "month": month,
                    })
    return rows


def build_world(spark, cfg, tmp_path, toll_effect, test_fraction=0.25):
    rng = random.Random(7)
    rows = synthetic_month(2024, 3, rng, toll_effect) + synthetic_month(2025, 3, rng, toll_effect)
    df = spark.createDataFrame(rows).select(*CLEAN_COLUMNS)
    for c in ("hour", "dow", "pu_zone", "do_zone", "year", "month"):
        df = df.withColumn(c, F.col(c).cast("int"))
    df.write.mode("overwrite").partitionBy(*PARTITION_COLUMNS).parquet(cfg["paths"]["clean"])

    cfg["paths"]["models"] = str(tmp_path / "models")
    cfg["paths"]["scored"] = str(tmp_path / "scored")
    cfg["model"] = {
        "name": "test",
        "train_months": ["2024-03"],
        "score_months": ["2024-03", "2025-03"],
        "train_fraction": 1.0,
        "test_fraction": test_fraction,
        "calib_fraction": 0.2,
        "interval_alpha": 0.2,
        "min_group_trips": 3,
        "gbt": {"maxDepth": 4, "maxIter": 20, "stepSize": 0.2, "maxBins": 300},
        "linear": {"regParam": 0.001},
        "tune": False,
    }
    cfg["analysis"] = {"event_start": "2025-01-05 00:00:00", "bootstrap_reps": 300}
    return cfg


@pytest.fixture
def model_cfg(cfg, tmp_path, spark):
    return build_world(spark, cfg, tmp_path, toll_effect=0.90)


def test_split_keeps_whole_days_together(spark):
    df = spark.createDataFrame(
        [(date(2024, 3, d), i) for d in range(1, 32) for i in range(5)], ["pickup_date", "i"]
    )
    split = split_by_day(df, 0.25, 42)
    per_day = split.groupBy("pickup_date").agg(
        F.countDistinct("is_test").alias("n"), F.countDistinct("is_calib").alias("c")
    ).collect()
    assert all(r["n"] == 1 and r["c"] == 1 for r in per_day)
    split = split_by_day(df, 0.25, 42, calib_fraction=0.2)
    assert split.where("is_test AND is_calib").count() == 0
    assert split.where("is_calib").count() > 0
    test_days = split.where("is_test").select("pickup_date").distinct().count()
    assert 3 <= test_days <= 14
    # Deterministic: the same seed gives the same days.
    again = split_by_day(df, 0.25, 42).where("is_test").select("pickup_date").distinct().count()
    assert again == test_days


def test_train_and_score_recover_the_toll_effect(spark, model_cfg):
    summary = train.run(spark, model_cfg)
    m = summary["metrics"]
    assert set(m) == {"median", "linear", "gbt"}
    assert m["gbt"]["r2_log"] > 0.8
    assert m["linear"]["r2_log"] > 0.5
    assert summary["test_days"]
    coverage = summary["prediction_interval"]["overall"]["inside"]
    assert 0.72 < coverage < 0.88

    gaps = score.run(spark, model_cfg)
    gap = {(r["period"], bool(r["crz_trip"])): r["gap_pct"] for r in gaps.to_dict("records")}

    # No toll yet: held-out 2024 days look like the model's normal error.
    assert abs(gap[("pre_heldout", True)]) < 3
    assert abs(gap[("pre_heldout", False)]) < 3
    # Toll: zone trips 10% faster, others unchanged.
    assert -13 < gap[("post", True)] < -7
    assert abs(gap[("post", False)]) < 3
    # A 10% speed-up pushes far more than the usual 10% of zone trips below their interval.
    faster = {(r["period"], bool(r["crz_trip"])): r["pct_faster_than_interval"] for r in gaps.to_dict("records")}
    assert faster[("post", True)] > 20 and faster[("post", False)] < 15

    # 2024 is scored on held-out test days only.
    cells = spark.read.parquet(score.cells_path(model_cfg, "test"))
    days_2024 = {str(r[0]) for r in cells.where("year = 2024").select("pickup_date").distinct().collect()}
    assert days_2024 == set(summary["test_days"])

    result = did.run(spark, model_cfg)
    row = result[result["basis"] == "pooled_pre"].set_index("service").loc["hvfhv"]
    assert -13 < row["did_pct"] < -7
    assert row["ci_high_pct"] < 0        # the effect is clearly not zero
    assert row["ci_low_pct"] < row["did_pct"] < row["ci_high_pct"]


def test_did_finds_nothing_when_there_is_no_effect(spark, cfg, tmp_path):
    # Hold out half the days: a day-clustered bootstrap needs enough days before the
    # event to give honest intervals (with ~7 days they come out too narrow).
    world = build_world(spark, cfg, tmp_path, toll_effect=1.0, test_fraction=0.5)
    train.run(spark, world)
    score.run(spark, world)
    result = did.run(spark, world)
    row = result[result["basis"] == "pooled_pre"].set_index("service").loc["hvfhv"]
    assert abs(row["did_pct"]) < 2.5
    assert row["ci_low_pct"] < 0 < row["ci_high_pct"]
