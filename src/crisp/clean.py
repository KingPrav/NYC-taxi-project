"""Clean raw TLC monthly files and label every trip by toll status.

    python -m crisp.clean --config configs/local.yaml
    python -m crisp.clean --config configs/local.yaml --services hvfhv --set sample_fraction=0.1

For each service and month it:
  1. reads that month's raw file on its own and maps it onto one standard schema,
  2. flags invalid trips with named rules and counts how many each rule catches,
  3. labels trips by Congestion Relief Zone (CRZ) status,
  4. writes the kept trips to the clean table, partitioned by service/year/month,
  5. writes a data-quality report to results/quality/<service>_<month>.json.

Toll labels
  pu_crz / do_crz   pickup / drop-off zone is inside the CRZ
  crz_trip          the trip starts or ends inside the CRZ. Built from zones only, so it
                    means the same thing in 2024 and 2025; this is the treatment group.
  within_crz        both ends inside the CRZ
  fee_charged       cbd_congestion_fee > 0 (2025 only). Also catches trips that only pass
                    through the zone, which zone IDs cannot see.
  post_toll         pickup at or after toll_start
"""

from __future__ import annotations

import sys
import time
from functools import reduce
from typing import Dict, Iterable, Optional, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from crisp import schema
from crisp.config import base_parser, load_config, next_month
from crisp.spark import get_spark
from crisp.storage import clean_root, path_exists, raw_path, results_path, write_json
from crisp.zones import crz_zone_ids


def standardize(df: DataFrame, service: str) -> DataFrame:
    """Map one raw monthly file onto the standard columns with fixed types."""
    cols = schema.RAW_COLUMNS[service]
    present = set(df.columns)

    def money(name: Optional[str]) -> Column:
        # Missing column (e.g. cbd_congestion_fee before 2025) or missing value means no charge.
        if name and name in present:
            return F.coalesce(F.col(name).cast("double"), F.lit(0.0))
        return F.lit(0.0)

    if cols["license"]:
        mapping = F.create_map(*[F.lit(x) for pair in schema.LICENSE_TO_COMPANY.items() for x in pair])
        company = F.coalesce(mapping[F.col(cols["license"])], F.lit("other"))
    else:
        company = F.lit(service)

    return df.select(
        F.lit(service).alias("service"),
        company.alias("company"),
        F.col(cols["pickup"]).cast("timestamp").alias("pickup_ts"),
        F.col(cols["dropoff"]).cast("timestamp").alias("dropoff_ts"),
        F.col(cols["pu_zone"]).cast("int").alias("pu_zone"),
        F.col(cols["do_zone"]).cast("int").alias("do_zone"),
        F.col(cols["miles"]).cast("double").alias("trip_miles"),
        F.col(cols["fare"]).cast("double").alias("fare"),
        money(cols["congestion_surcharge"]).alias("congestion_surcharge"),
        money(cols["cbd_fee"]).alias("cbd_fee"),
    )


def add_duration(df: DataFrame) -> DataFrame:
    seconds = F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")
    duration = seconds / 60.0
    # Speed only exists when both time and distance are positive; otherwise it is null
    # and the trip is already caught by nonpositive_time / nonpositive_distance.
    has_speed = (duration > 0) & (F.col("trip_miles") > 0)
    return df.withColumn("duration_min", duration).withColumn(
        "speed_mph", F.when(has_speed, F.col("trip_miles") / (duration / 60.0))
    )


def rule_flags(cfg: dict, month: str) -> Dict[str, Column]:
    """Named cleaning rules. Each column is True when the trip breaks that rule.

    Basic rules treat a null input as broken. Limit rules only judge trips whose
    duration or speed exists, so each problem is counted under one name.
    """
    limits = cfg.get("cleaning") or {}
    month_start = F.lit(f"{month}-01 00:00:00").cast("timestamp")
    month_end = F.lit(f"{next_month(month)}-01 00:00:00").cast("timestamp")
    zone_ok = lambda c: F.col(c).between(schema.MIN_ZONE, schema.MAX_ZONE)  # noqa: E731

    basic = {
        # 264/265 (unknown, outside NYC) and anything else outside 1-263
        "bad_zone": ~(zone_ok("pu_zone") & zone_ok("do_zone")),
        # TLC files contain stray trips dated outside the file's month
        "outside_month": ~((F.col("pickup_ts") >= month_start) & (F.col("pickup_ts") < month_end)),
        "nonpositive_time": ~(F.col("duration_min") > 0),
        "nonpositive_distance": ~(F.col("trip_miles") > 0),
    }
    limit = {
        "too_long": F.col("duration_min") > limits.get("max_duration_min", 180),
        "too_fast": F.col("speed_mph") > limits.get("max_speed_mph", 80),
        "too_slow": F.col("speed_mph") < limits.get("min_speed_mph", 1.0),
        "negative_fare": F.col("fare") < 0,
    }
    flags = {name: F.coalesce(expr, F.lit(True)) for name, expr in basic.items()}
    flags.update({name: F.coalesce(expr, F.lit(False)) for name, expr in limit.items()})
    return flags


def add_labels(df: DataFrame, cfg: dict, crz_ids: Iterable[int]) -> DataFrame:
    crz = sorted(crz_ids)
    toll_start = F.lit(cfg["toll_start"]).cast("timestamp")
    dow = F.dayofweek("pickup_ts")  # 1 = Sunday ... 7 = Saturday
    return (
        df.withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("hour", F.hour("pickup_ts"))
        .withColumn("dow", dow)
        .withColumn("is_weekend", dow.isin(1, 7))
        .withColumn("pu_crz", F.col("pu_zone").isin(crz))
        .withColumn("do_crz", F.col("do_zone").isin(crz))
        .withColumn("crz_trip", F.col("pu_crz") | F.col("do_crz"))
        .withColumn("within_crz", F.col("pu_crz") & F.col("do_crz"))
        .withColumn("fee_charged", F.col("cbd_fee") > 0)
        .withColumn("post_toll", F.col("pickup_ts") >= toll_start)
    )


def clean_frame(raw: DataFrame, service: str, month: str, cfg: dict, crz_ids: Iterable[int]) -> Tuple[DataFrame, DataFrame]:
    """Return (flagged, clean). flagged keeps every row with its rule flags, for the report."""
    flags = rule_flags(cfg, month)
    flagged = add_duration(standardize(raw, service))
    for name, expr in flags.items():
        flagged = flagged.withColumn(f"_bad_{name}", expr)
    any_bad = reduce(lambda a, b: a | b, [F.col(f"_bad_{name}") for name in flags])
    flagged = flagged.withColumn("_bad_any", any_bad)

    clean = add_labels(flagged.where(~F.col("_bad_any")), cfg, crz_ids)
    clean = clean.withColumn("year", F.lit(int(month[:4]))).withColumn("month", F.lit(int(month[5:7])))
    return flagged, clean.select(*schema.CLEAN_COLUMNS)


def quality_report(flagged: DataFrame, service: str, month: str) -> dict:
    """One pass over the flagged rows: total, kept, and how many rows each rule catches.

    Rules overlap (a trip can break several), so rule counts can sum to more than dropped.
    """
    rule_cols = [c for c in flagged.columns if c.startswith("_bad_") and c != "_bad_any"]
    aggs = [F.count(F.lit(1)).alias("rows_raw"), F.sum(F.col("_bad_any").cast("long")).alias("rows_dropped")]
    aggs += [F.sum(F.col(c).cast("long")).alias(c[len("_bad_"):]) for c in rule_cols]
    row = flagged.agg(*aggs).collect()[0].asDict()
    raw_rows = row.pop("rows_raw") or 0
    dropped = row.pop("rows_dropped") or 0
    return {
        "service": service,
        "month": month,
        "rows_raw": raw_rows,
        "rows_kept": raw_rows - dropped,
        "rows_dropped": dropped,
        "pct_kept": round(100.0 * (raw_rows - dropped) / raw_rows, 3) if raw_rows else None,
        "dropped_by_rule": {k: v or 0 for k, v in row.items()},
    }


def label_summary(spark: SparkSession, cfg: dict, service: str, month: str) -> dict:
    """Shares of written trips by toll label: a quick check the labels look sensible."""
    year, mon = int(month[:4]), int(month[5:7])
    df = spark.read.parquet(clean_root(cfg)).where(
        (F.col("service") == service) & (F.col("year") == year) & (F.col("month") == mon)
    )
    row = df.agg(
        F.count(F.lit(1)).alias("trips"),
        F.avg(F.col("crz_trip").cast("double")).alias("share_crz_trip"),
        F.avg(F.col("within_crz").cast("double")).alias("share_within_crz"),
        F.avg(F.col("fee_charged").cast("double")).alias("share_fee_charged"),
        F.avg(F.col("post_toll").cast("double")).alias("share_post_toll"),
        F.expr("percentile_approx(duration_min, 0.5)").alias("median_duration_min"),
        F.expr("percentile_approx(speed_mph, 0.5)").alias("median_speed_mph"),
    ).collect()[0].asDict()
    return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in row.items()}


def clean_month(spark: SparkSession, cfg: dict, service: str, month: str, crz_ids: Iterable[int]) -> Optional[dict]:
    source = raw_path(cfg, service, month)
    if not path_exists(spark, source):
        print(f"[skip] {service} {month}: no raw file at {source}")
        return None

    start = time.time()
    raw = spark.read.parquet(source)
    fraction = float(cfg.get("sample_fraction", 1.0))
    if fraction < 1.0:
        raw = raw.sample(withReplacement=False, fraction=fraction, seed=int(cfg.get("seed", 42)))

    flagged, clean = clean_frame(raw, service, month, cfg, crz_ids)
    report = quality_report(flagged, service, month)
    clean.write.mode("overwrite").partitionBy(*schema.PARTITION_COLUMNS).parquet(clean_root(cfg))

    report["labels"] = label_summary(spark, cfg, service, month)
    report["sample_fraction"] = fraction
    report["cleaning_rules"] = cfg.get("cleaning") or {}
    report["seconds"] = round(time.time() - start, 1)
    write_json(spark, results_path(cfg, "quality", f"{service}_{month}.json"), report)
    print(
        f"[done] {service} {month}: kept {report['rows_kept']:,} of {report['rows_raw']:,} "
        f"({report['pct_kept']}%), {report['labels']['share_crz_trip']:.1%} touch the CRZ, "
        f"{report['seconds']}s"
    )
    return report


def main(argv=None) -> int:
    parser = base_parser("Clean raw TLC files into the standard partitioned table.")
    parser.add_argument("--services", nargs="+", choices=schema.SERVICES, help="default: services in the config")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.set)
    services = args.services or cfg["services"]

    spark = get_spark(cfg, "crisp-clean")
    crz_ids = crz_zone_ids()
    reports = []
    try:
        for service in services:
            for month in cfg["months"]:
                report = clean_month(spark, cfg, service, month, crz_ids)
                if report:
                    reports.append(report)
    finally:
        spark.stop()
    if not reports:
        print("Nothing was cleaned. Download data first: python -m crisp.download --config ...")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
