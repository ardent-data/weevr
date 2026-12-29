"""Shared helper functions for Spark-based tests.

These are plain functions (not fixtures) so they can be imported directly by
test modules that need programmatic DataFrame setup or comparison.
"""

import os
import sys
from typing import Any

import pyspark
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

# PySpark workers must run the test runner's interpreter. Overwrite, not
# setdefault: a shell that exports PYSPARK_PYTHON for one environment (the
# devcontainer does) would otherwise start workers on the wrong Python when
# the tests run from another, such as the Runtime 2.0 stack.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

ANSI_VARIABLE = "WEEVR_TEST_ANSI"


def ansi_on() -> bool:
    """Whether this run's sessions have ANSI mode on: ``WEEVR_TEST_ANSI=true``.

    Raises:
        ValueError: The variable holds anything but ``true``, ``false`` or nothing.
    """
    value = os.environ.get(ANSI_VARIABLE) or "false"
    if value not in ("true", "false"):
        raise ValueError(f"{ANSI_VARIABLE} takes true or false, not {value!r}")
    return value == "true"


def build_session(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Build the local SparkSession with Delta Lake support that the Spark tests share.

    Uses configure_spark_with_delta_pip to handle Delta JAR loading automatically.

    Test tables hold a handful of rows, so default parallelism only adds
    scheduling overhead: Delta alone replays the transaction log across 50
    snapshot partitions per read. Everything is pinned to one partition.
    Whole-stage code generation is off for the same reason: compiling
    generated code costs more than it saves on a handful of rows.

    Under pytest-xdist each worker gets its own session, so each also gets
    its own warehouse directory to keep default-catalog tables apart.

    The session lasts for the whole run and every test makes tables of its own.
    Delta caches each table's state for an hour, which filled the heap, so the
    cache holds only a few. Spark keeps few past queries for the same reason; its
    job history stays, as the ``job_counter`` fixture reads it.

    ANSI mode is off, as on Fabric Runtime 2.0; Spark 4 itself defaults to on.
    ``WEEVR_TEST_ANSI=true`` turns it on for the whole run: weevr's own
    operations must give the same results either way. A test about ANSI mode
    itself sets it, and puts the previous value back.
    """
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")  # type: ignore[attr-defined]
        .appName("weevr-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", str(ansi_on()).lower())
        .config("spark.driver.memory", "3g")
        .config("spark.databricks.delta.delta.log.cacheSize", "5")
        .config("spark.sql.ui.retainedExecutions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )
    if os.environ.get("PYTEST_XDIST_WORKER"):
        warehouse = tmp_path_factory.mktemp("spark-warehouse")
        builder = builder.config("spark.sql.warehouse.dir", str(warehouse))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def create_delta_table(
    spark: SparkSession,
    path: str,
    data: list[dict[str, Any]],
    schema: StructType | None = None,
) -> None:
    """Create a Delta table from Python data for test setup.

    Args:
        spark: Active SparkSession.
        path: Filesystem path where the Delta table will be written.
        data: List of row dicts (column name -> value).
        schema: Optional explicit schema; inferred from data when omitted.
    """
    if schema is not None:
        df = spark.createDataFrame(data, schema=schema)
    else:
        df = spark.createDataFrame(data)
    df.write.format("delta").mode("overwrite").save(path)


def assert_dataframes_equal(actual: DataFrame, expected: DataFrame) -> None:
    """Assert two DataFrames contain the same rows, regardless of order.

    Sorts both DataFrames by all columns before comparing so that row order
    does not affect the result.

    Args:
        actual: DataFrame produced by the system under test.
        expected: DataFrame with expected content.
    """
    actual_sorted = actual.orderBy(actual.columns)  # type: ignore[arg-type]
    expected_sorted = expected.orderBy(expected.columns)  # type: ignore[arg-type]
    assert actual_sorted.collect() == expected_sorted.collect(), (
        f"DataFrames differ.\nActual:\n{actual.collect()}\nExpected:\n{expected.collect()}"
    )


def dataframe_class() -> type[DataFrame]:
    """Return the DataFrame class whose methods Spark sessions actually run.

    Spark 4 turned ``pyspark.sql.DataFrame`` into an abstract base; sessions
    return ``pyspark.sql.classic.dataframe.DataFrame``, so a monkeypatch on
    the base never fires. Spark 3.5 has only the one class. Patch DataFrame
    methods on the class this returns.

    Raises:
        ImportError: On Spark 4 or later when the classic class is missing,
            so patches can't silently land on the abstract base.
    """
    try:
        from pyspark.sql.classic.dataframe import DataFrame as ClassicDataFrame
    except ImportError:
        if pyspark.__version__.startswith("3."):
            return DataFrame
        raise
    return ClassicDataFrame
