"""Iceberg path of the clean table (what EMR uses), on a local Hadoop catalog.

Opt-in because the first run downloads the Iceberg Spark runtime (~40 MB) from Maven
Central:  CRISP_ICEBERG_TEST=1 pytest tests/test_iceberg.py
It runs in a subprocess: jars must be set before a JVM starts, and the other tests'
SparkSession may already be running in this process.
"""

import os
import subprocess
import sys
import textwrap

import pytest

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"  # EMR 7.5 ships Iceberg 1.6.1

SCRIPT = textwrap.dedent(
    """
    import sys
    from pyspark.sql import functions as F
    from crisp.spark import get_spark
    from crisp.storage import read_clean, write_clean
    from crisp.features import load_clean

    warehouse, package = sys.argv[1], sys.argv[2]
    cfg = {
        "paths": {"clean": "unused", "clean_table": "local.crisp.trips"},
        "spark": {"master": "local[1]", "shuffle_partitions": 2, "conf": {
            "spark.jars.packages": package,
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "spark.sql.catalog.local": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.local.type": "hadoop",
            "spark.sql.catalog.local.warehouse": warehouse,
        }},
    }
    spark = get_spark(cfg, "iceberg-test")

    def month(service, year, mon, n, tag):
        return spark.range(n).select(
            F.lit(service).alias("service"), F.lit(year).alias("year"), F.lit(mon).alias("month"),
            F.col("id"), F.lit(tag).alias("tag"))

    write_clean(spark, month("hvfhv", 2024, 3, 5, "first"), cfg)      # creates the table
    write_clean(spark, month("hvfhv", 2025, 3, 7, "first"), cfg)      # adds a partition
    write_clean(spark, month("hvfhv", 2024, 3, 2, "rerun"), cfg)      # replaces only 2024-03

    counts = {(r.year, r.month, r.tag): r.n for r in
              read_clean(spark, cfg).groupBy("year", "month", "tag").agg(F.count("*").alias("n")).collect()}
    assert counts == {(2024, 3, "rerun"): 2, (2025, 3, "first"): 7}, counts
    assert load_clean(spark, cfg, ["2025-03"]).count() == 7
    parts = spark.sql("SELECT partition FROM local.crisp.trips.partitions").collect()
    assert sorted(tuple(r.partition) for r in parts) == [("hvfhv", 2024, 3), ("hvfhv", 2025, 3)], parts
    snapshots = spark.sql("SELECT count(*) AS n FROM local.crisp.trips.snapshots").collect()[0].n
    assert snapshots == 3, snapshots                                   # one atomic commit per write
    print("iceberg ok")
    """
)


@pytest.mark.skipif(os.environ.get("CRISP_ICEBERG_TEST") != "1", reason="set CRISP_ICEBERG_TEST=1 (downloads the Iceberg jar)")
def test_clean_table_round_trips_through_iceberg(tmp_path):
    env = dict(os.environ, TZ="UTC")
    result = subprocess.run(
        [sys.executable, "-c", SCRIPT, str(tmp_path / "warehouse"), ICEBERG_PACKAGE],
        capture_output=True, text=True, env=env, timeout=600,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    assert "iceberg ok" in result.stdout
