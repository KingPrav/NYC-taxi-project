"""Where files live. Paths are plain strings so local folders and s3:// work the same."""

from __future__ import annotations

import json
import os
from typing import Any

from pyspark.sql import SparkSession

from crisp.schema import FILE_PREFIX


def tlc_file_name(service: str, month: str) -> str:
    return f"{FILE_PREFIX[service]}_{month}.parquet"


def raw_path(cfg: dict, service: str, month: str) -> str:
    return f"{cfg['paths']['raw'].rstrip('/')}/{service}/{tlc_file_name(service, month)}"


def clean_root(cfg: dict) -> str:
    return cfg["paths"]["clean"].rstrip("/")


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
