"""The Spark schema of a flat row model, shared by the sinks that append rows to Delta."""

from __future__ import annotations

import types
import typing
from datetime import datetime
from typing import TYPE_CHECKING

from weevr.model.base import FrozenBase

if TYPE_CHECKING:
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
        kinds = typing.get_args(annotation) if isinstance(annotation, types.UnionType) else ()
        (kind,) = [k for k in kinds if k is not type(None)] or [annotation]
        fields.append(StructField(name, spark_types[kind], nullable=True))
    return StructType(fields)
