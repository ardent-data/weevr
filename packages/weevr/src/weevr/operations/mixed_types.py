"""Values of different types, compared or put in one column the same way in any session.

Left to itself, Spark picks the common type by the session's ANSI mode: text beside a
number is text with it off and a number with it on, where text that is no number then
fails the query. These functions make the ANSI-off choice explicit, and a value that
doesn't convert matches nothing.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import types as T

_INTEGERS = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_TEXT = (T.StringType, T.CharType, T.VarcharType)
_NESTED = (T.StructType, T.ArrayType, T.MapType)


def types_of(df: DataFrame, *values: Column) -> list[T.DataType]:
    """The types of values read from ``df``."""
    named = [value.alias(f"v{at}") for at, value in enumerate(values)]
    return [field.dataType for field in df.select(*named).schema]


def alike(
    left: Column, left_type: T.DataType, right: Column, right_type: T.DataType
) -> tuple[Column, Column]:
    """Two values converted so that comparing them gives one result in any session.

    Text is read as the other value's type (``01`` equals 1); text that isn't one
    becomes null, which equals nothing.

    Args:
        left: One value.
        left_type: Its type.
        right: The other.
        right_type: Its type.

    Returns:
        Both, each unchanged when the session makes no difference.
    """
    return _to_meet(left, left_type, right_type), _to_meet(right, right_type, left_type)


def equal(df: DataFrame, left: Column, right: Column) -> Column:
    """Whether two values read from ``df`` are equal, by :func:`alike`."""
    left_type, right_type = types_of(df, left, right)
    ours, theirs = alike(left, left_type, right, right_type)
    return ours == theirs


def _to_meet(value: Column, own: T.DataType, other: T.DataType) -> Column:
    """``value`` as it is compared with a value of type ``other``."""
    if isinstance(own, _NESTED) or isinstance(other, (*_NESTED, T.NullType)):
        return value
    if isinstance(own, _TEXT) and not isinstance(other, _TEXT):
        return value.try_cast(T.DoubleType() if isinstance(other, T.DecimalType) else other)
    if isinstance(own, T.DecimalType) and isinstance(other, _TEXT):
        return value.try_cast("double")
    if isinstance(own, _INTEGERS) and isinstance(other, T.FloatType):
        return value.try_cast("float")
    if isinstance(own, T.BooleanType) and isinstance(other, T.NumericType):
        return value.try_cast(other)
    return value


def one_type(values: Sequence[tuple[Column, T.DataType]]) -> list[Column]:
    """Values for one column, converted so that its type is the same in any session.

    Text beside anything else makes the column text. Whole numbers beside a
    ``float`` make it ``float``.

    Args:
        values: Each value with its type.

    Returns:
        The values in order, unchanged when the session makes no difference.
    """
    kinds = [kind for _, kind in values if not isinstance(kind, T.NullType)]
    if any(isinstance(kind, _NESTED) for kind in kinds):
        return [value for value, _ in values]
    if any(isinstance(kind, _TEXT) for kind in kinds):
        return [v if isinstance(kind, _TEXT) else v.try_cast("string") for v, kind in values]
    if any(isinstance(kind, T.FloatType) for kind in kinds) and all(
        isinstance(kind, (*_INTEGERS, T.FloatType)) for kind in kinds
    ):
        return [value.try_cast("float") for value, _ in values]
    return [value for value, _ in values]
