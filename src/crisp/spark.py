"""SparkSession creation, the same for laptop and EMR runs."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(cfg: dict, app_name: str) -> SparkSession:
    settings = cfg.get("spark") or {}
    builder = SparkSession.builder.appName(app_name)
    if settings.get("master"):
        builder = builder.master(settings["master"])
    if settings.get("driver_memory"):
        builder = builder.config("spark.driver.memory", settings["driver_memory"])
    builder = (
        builder
        # TLC timestamps are NYC wall-clock times with no zone. Running the session in
        # UTC keeps them exactly as written (no daylight-saving shifts on hour of day).
        .config("spark.sql.session.timeZone", "UTC")
        # Rewriting one month replaces only that month's partition, so a failed run
        # can be resumed month by month.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", str(settings.get("shuffle_partitions", 200)))
    )
    for key, value in (settings.get("conf") or {}).items():
        builder = builder.config(key, str(value))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(settings.get("log_level", "WARN"))
    return spark
