"""Phase 2: training and scoring must recover a known toll effect from synthetic trips.

Synthetic world: four zone pairs (two touch the toll zone), rush-hour slowdowns and
random noise. In March 2025 toll-zone trips are exactly 10% faster; everything else is
unchanged. The pipeline should report about -10% for toll-zone trips, about 0% for the
rest, and about 0% on held-out pre-toll days.
"""

import math
import random
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from crisp import score, train
from crisp.features import split_by_day
from crisp.schema import CLEAN_COLUMNS, PARTITION_COLUMNS
from crisp.zones import crz_zone_ids

PAIRS = {  # (pickup, drop-off): (minutes off-peak, miles)
    (161, 231): (20.0, 3.1),   # Midtown -> TriBeCa, toll zone
    (161, 7): (25.0, 5.0),     # Midtown -> Astoria, leaves the toll zone
    (7, 138): (12.0, 3.4),     # Astoria -> LaGuardia
    (132, 138): (15.0, 10.0),  # JFK -> LaGuardia
}
TOLL_EFFECT = 0.90


def synthetic_month(year, month, rng):
    crz = crz_zone_ids()
    rows = []
    for day in range(1, 32):
        for hour in range(24):
            rush = 1.3 if hour in (7, 8, 9, 16, 17, 18, 19) else 1.0
            for (pu, do), (minutes, miles) in PAIRS.items():
                for _ in range(2):
                    crz_trip = pu in crz or do in crz
                    effect = TOLL_EFFECT if (year == 2025 and crz_trip) else 1.0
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


@pytest.fixture
def model_cfg(cfg, tmp_path, spark):
    rng = random.Random(7)
    rows = synthetic_month(2024, 3, rng) + synthetic_month(2025, 3, rng)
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
        "test_fraction": 0.25,
        "min_group_trips": 3,
        "gbt": {"maxDepth": 4, "maxIter": 20, "stepSize": 0.2, "maxBins": 300},
        "linear": {"regParam": 0.001},
        "tune": False,
    }
    return cfg


def test_split_keeps_whole_days_together(spark):
    df = spark.createDataFrame(
        [(date(2024, 3, d), i) for d in range(1, 32) for i in range(5)], ["pickup_date", "i"]
    )
    split = split_by_day(df, 0.25, 42)
    per_day = split.groupBy("pickup_date").agg(F.countDistinct("is_test").alias("n")).collect()
    assert all(r["n"] == 1 for r in per_day)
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

    gaps = score.run(spark, model_cfg)
    gap = {(r["period"], bool(r["crz_trip"])): r["gap_pct"] for r in gaps.to_dict("records")}

    # No toll yet: held-out 2024 days look like the model's normal error.
    assert abs(gap[("pre_toll_heldout", True)]) < 3
    assert abs(gap[("pre_toll_heldout", False)]) < 3
    # Toll: zone trips 10% faster, others unchanged.
    assert -13 < gap[("post_toll", True)] < -7
    assert abs(gap[("post_toll", False)]) < 3

    # 2024 is scored on held-out days only.
    scored = spark.read.parquet(model_cfg["paths"]["scored"])
    days_2024 = {str(r[0]) for r in scored.where("year = 2024").select("pickup_date").distinct().collect()}
    assert days_2024 == set(summary["test_days"])
