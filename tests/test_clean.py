"""End-to-end test of the cleaning job on tiny synthetic TLC files."""

import json
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from crisp.clean import clean_month
from crisp.storage import raw_path
from crisp.zones import crz_zone_ids

HVFHV_SCHEMA = StructType(
    [
        StructField("hvfhs_license_num", StringType()),
        StructField("pickup_datetime", TimestampType()),
        StructField("dropoff_datetime", TimestampType()),
        StructField("PULocationID", LongType()),   # some real months use int64
        StructField("DOLocationID", LongType()),
        StructField("trip_miles", DoubleType()),
        StructField("base_passenger_fare", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("cbd_congestion_fee", DoubleType()),
    ]
)


def trip(name, license, pickup, minutes, pu, do, miles, fare=20.0, fee=0.0):
    return name, (license, pickup, pickup + timedelta(minutes=minutes), pu, do, miles, fare, 2.75, fee)


T = datetime(2025, 3, 11, 8, 15)  # a Tuesday morning after the toll started

HVFHV_ROWS = dict(
    [
        trip("in_zone_uber", "HV0003", T, 21.2, 161, 231, 3.1, fee=1.5),
        trip("outer_lyft", "HV0005", T, 12.7, 7, 138, 3.4),
        trip("other_company", "HV9999", T, 10.0, 7, 161, 2.0, fee=1.5),
        trip("unknown_zone", "HV0003", T, 10.0, 264, 161, 2.0),
        trip("wrong_month", "HV0003", datetime(2025, 2, 28, 23, 50), 10.0, 7, 138, 2.0),
        trip("backwards_time", "HV0003", T, -5.0, 7, 138, 2.0),
        trip("zero_miles", "HV0003", T, 10.0, 7, 138, 0.0),
        trip("too_fast", "HV0003", T, 5.0, 7, 138, 10.0),        # 120 mph
        trip("too_long", "HV0003", T, 200.0, 7, 138, 20.0),      # 6 mph but 3h20m
        trip("too_slow", "HV0003", T, 60.0, 7, 138, 0.2),        # 0.2 mph
        trip("negative_fare", "HV0003", T, 10.0, 7, 138, 2.0, fare=-5.0),
    ]
)


def write_raw(spark, cfg, service, month, rows, schema):
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(raw_path(cfg, service, month))


def test_hvfhv_month_is_cleaned_counted_and_labelled(spark, cfg):
    write_raw(spark, cfg, "hvfhv", "2025-03", list(HVFHV_ROWS.values()), HVFHV_SCHEMA)

    report = clean_month(spark, cfg, "hvfhv", "2025-03", crz_zone_ids())

    assert report["rows_raw"] == 11
    assert report["rows_kept"] == 3
    # Each broken trip is counted once, under its own rule.
    assert report["dropped_by_rule"] == {
        "bad_zone": 1,
        "outside_month": 1,
        "nonpositive_time": 1,
        "nonpositive_distance": 1,
        "too_long": 1,
        "too_fast": 1,
        "too_slow": 1,
        "negative_fare": 1,
    }

    saved = json.loads(open(f"{cfg['paths']['results']}/quality/hvfhv_2025-03.json").read())
    assert saved["rows_kept"] == 3

    clean = spark.read.parquet(cfg["paths"]["clean"])
    rows = {r["company"]: r for r in clean.collect()}
    assert set(rows) == {"uber", "lyft", "other"}

    uber = rows["uber"]
    assert (uber.service, uber.year, uber.month) == ("hvfhv", 2025, 3)
    assert uber.crz_trip and uber.within_crz and uber.fee_charged and uber.post_toll
    assert abs(uber.duration_min - 21.2) < 1e-6
    assert uber.hour == 8 and uber.dow == 3 and not uber.is_weekend  # Tuesday

    lyft = rows["lyft"]
    assert not lyft.crz_trip and not lyft.fee_charged

    # Drop-off in Midtown only: touches the zone but is not entirely inside it.
    other = rows["other"]
    assert other.crz_trip and other.do_crz and not other.pu_crz and not other.within_crz


def test_pre_toll_yellow_file_without_fee_column(spark, cfg):
    """2024 files have no cbd_congestion_fee column; it must become 0, not fail."""
    schema = StructType(
        [
            StructField("tpep_pickup_datetime", TimestampType()),
            StructField("tpep_dropoff_datetime", TimestampType()),
            StructField("PULocationID", LongType()),
            StructField("DOLocationID", LongType()),
            StructField("trip_distance", DoubleType()),
            StructField("fare_amount", DoubleType()),
            StructField("congestion_surcharge", DoubleType()),
        ]
    )
    pickup = datetime(2024, 3, 12, 8, 15)
    rows = [(pickup, pickup + timedelta(minutes=24.6), 161, 231, 3.1, 18.0, None)]
    write_raw(spark, cfg, "yellow", "2024-03", rows, schema)

    report = clean_month(spark, cfg, "yellow", "2024-03", crz_zone_ids())

    assert report["rows_kept"] == 1
    row = spark.read.parquet(cfg["paths"]["clean"]).where(F.col("service") == "yellow").collect()[0]
    assert row.company == "yellow"
    assert row.cbd_fee == 0.0 and row.congestion_surcharge == 0.0
    assert row.crz_trip and not row.fee_charged and not row.post_toll


def test_rerunning_a_month_replaces_only_that_month(spark, cfg):
    first = [HVFHV_ROWS["in_zone_uber"][:]]
    write_raw(spark, cfg, "hvfhv", "2025-03", first, HVFHV_SCHEMA)
    clean_month(spark, cfg, "hvfhv", "2025-03", crz_zone_ids())

    april = datetime(2025, 4, 5, 14, 5)
    write_raw(spark, cfg, "hvfhv", "2025-04", [trip("x", "HV0005", april, 12.7, 7, 138, 3.4)[1]], HVFHV_SCHEMA)
    clean_month(spark, cfg, "hvfhv", "2025-04", crz_zone_ids())

    # Re-run March with the same data: March is replaced, April untouched.
    clean_month(spark, cfg, "hvfhv", "2025-03", crz_zone_ids())
    counts = {
        r["month"]: r["count"]
        for r in spark.read.parquet(cfg["paths"]["clean"]).groupBy("month").count().collect()
    }
    assert counts == {3: 1, 4: 1}


def test_missing_raw_file_is_skipped(spark, cfg):
    assert clean_month(spark, cfg, "hvfhv", "2023-01", crz_zone_ids()) is None
