import os
import time

import pytest

# The tests build timestamps from plain Python datetimes, and Python converts those to Spark
# timestamps using the machine's LOCAL time zone, while the Spark session below is pinned to UTC.
# On a machine that is not on UTC every timestamp shifted by the UTC offset (e.g. +5:30 in India)
# and landed on the wrong day. Run the whole test process in UTC, before the JVM starts, so the
# tests behave the same on every machine and in CI.
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()

from pyspark.sql import SparkSession  # noqa: E402  (must come after the TZ is set)


@pytest.fixture(scope="session")
def spark():
    """Small local Spark session shared by all tests (no cluster, no Iceberg)."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("gdelt-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
