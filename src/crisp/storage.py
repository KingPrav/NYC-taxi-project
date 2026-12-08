"""Where files live. Paths are plain strings so local folders and s3:// work the same."""

from __future__ import annotations

import json
import os
from typing import Any, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from crisp.schema import FILE_PREFIX, PARTITION_COLUMNS


def tlc_file_name(service: str, month: str) -> str:
    return f"{FILE_PREFIX[service]}_{month}.parquet"


def raw_path(cfg: dict, service: str, month: str) -> str:
    return f"{cfg['paths']['raw'].rstrip('/')}/{service}/{tlc_file_name(service, month)}"


def clean_root(cfg: dict) -> str:
    return cfg["paths"]["clean"].rstrip("/")


def clean_table(cfg: dict) -> Optional[str]:
    """Catalog name of the clean Iceberg table (e.g. glue.crisp.trips), or None for
    plain Parquet under paths.clean. Local runs use Parquet; EMR runs use Iceberg."""
    return (cfg.get("paths") or {}).get("clean_table") or None


def read_clean(spark: SparkSession, cfg: dict) -> DataFrame:
    table = clean_table(cfg)
    return spark.table(table) if table else spark.read.parquet(clean_root(cfg))


def write_clean(spark: SparkSession, df: DataFrame, cfg: dict) -> None:
    """Write cleaned trips, replacing only the service/year/month partitions in df.

    Parquet relies on dynamic partition overwrite (set in get_spark); Iceberg's
    overwritePartitions does the same in one atomic commit, so a failed month never
    leaves a half-written partition behind.
    """
    table = clean_table(cfg)
    if not table:
        df.write.mode("overwrite").partitionBy(*PARTITION_COLUMNS).parquet(clean_root(cfg))
    elif spark.catalog.tableExists(table):
        df.writeTo(table).overwritePartitions()
    else:
        (
            df.writeTo(table)
            .using("iceberg")
            .partitionedBy(*[F.col(c) for c in PARTITION_COLUMNS])
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .create()
        )


def results_path(cfg: dict, *parts: str) -> str:
    return "/".join([cfg["paths"]["results"].rstrip("/"), *parts])


def is_remote(path: str) -> bool:
    return "://" in path


def path_exists(spark: SparkSession, path: str) -> bool:
    """Check a local or S3 path through Hadoop, the same way Spark will read it."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hadoop_path)


def models_path(cfg: dict, name: str) -> str:
    return f"{cfg['paths']['models'].rstrip('/')}/{name}"


def write_text(spark: SparkSession, path: str, text: str) -> None:
    """Write a small text file (JSON, CSV) locally or to S3."""
    if is_remote(path):
        jvm = spark.sparkContext._jvm
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        stream = fs.create(hadoop_path, True)
        try:
            stream.write(bytearray(text.encode("utf-8")))
        finally:
            stream.close()
    else:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as f:
            f.write(text)


def read_text(spark: SparkSession, path: str) -> str:
    if is_remote(path):
        return "\n".join(spark.sparkContext.textFile(path).collect())
    with open(path) as f:
        return f.read()


def write_json(spark: SparkSession, path: str, payload: Any) -> None:
    write_text(spark, path, json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")


def read_json(spark: SparkSession, path: str) -> Any:
    return json.loads(read_text(spark, path))
