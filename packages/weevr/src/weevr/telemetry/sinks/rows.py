"""Flat row models as Delta rows: their Spark schema, and appending them to a table."""

from __future__ import annotations

import types
from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, get_args

from weevr.model.base import FrozenBase
from weevr.telemetry.sinks.file import check_lakehouse_mounted

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType


def row_schema(model: type[FrozenBase]) -> StructType:
    """The Spark schema of a flat row model: one nullable column per field, in order.

    Args:
        model: A row model whose fields are ``str``, ``int``, ``float``,
            ``bool`` or ``datetime``, each optionally ``None``.

    Returns:
        The schema, every column nullable.
    """
    from pyspark.sql.types import (
        BooleanType,
        DataType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    spark_types: dict[type, DataType] = {
        str: StringType(),
        int: LongType(),
        float: DoubleType(),
        bool: BooleanType(),
        datetime: TimestampType(),
    }
    fields = []
    for name, info in model.model_fields.items():
        annotation = info.annotation
        kinds = get_args(annotation) if isinstance(annotation, types.UnionType) else ()
        (kind,) = [k for k in kinds if k is not type(None)] or [annotation]
        fields.append(StructField(name, spark_types[kind], nullable=True))
    return StructType(fields)


def append_rows(spark: SparkSession, path: str, rows: Sequence[FrozenBase]) -> None:
    """Append rows of one flat model to the Delta table at ``path``, creating it if absent.

    The rows go in one commit and one file. New columns merge into an
    existing table (``mergeSchema``).

    Args:
        spark: The Spark session.
        path: The table's path.
        rows: The rows, at least one.

    Raises:
        FileNotFoundError: ``path`` is under an unmounted ``/lakehouse/``
            (the session names no lakehouse to rewrite it to).
    """
    check_lakehouse_mounted(path)
    values = [tuple(row.model_dump().values()) for row in rows]
    frame = spark.createDataFrame(values, row_schema(type(rows[0]))).coalesce(1)
    frame.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
