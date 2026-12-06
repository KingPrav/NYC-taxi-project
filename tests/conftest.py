import os
import time

import pytest
from pyspark.sql import SparkSession

# PySpark turns naive Python datetimes into timestamps using the *process* time zone.
# Pin it to UTC (the Spark session zone) so test timestamps stay exactly as written,
# like the NYC wall-clock times in real TLC files.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("crisp-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def cfg(tmp_path):
    return {
        "paths": {
            "raw": str(tmp_path / "raw"),
            "clean": str(tmp_path / "clean"),
            "results": str(tmp_path / "results"),
        },
        "services": ["hvfhv", "yellow"],
        "months": ["2025-03"],
        "sample_fraction": 1.0,
        "seed": 42,
        "toll_start": "2025-01-05 00:00:00",
        "cleaning": {"max_duration_min": 180, "max_speed_mph": 80, "min_speed_mph": 1.0},
    }
