"""Whether an incoming type fits a stored one, and the cast that makes it match.

A type fits when the stored type holds every value of it without loss, whatever this
batch's values are.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T

_INTEGER_DIGITS: dict[type[T.DataType], int] = {
    T.ByteType: 3,
    T.ShortType: 5,
    T.IntegerType: 10,
    T.LongType: 19,
}
"""The integer types, narrowest first, with the most decimal digits each can hold."""

_INTEGERS = tuple(_INTEGER_DIGITS)

_EXACT_IN: dict[type[T.DataType], tuple[type[T.DataType], ...]] = {
    T.FloatType: (T.ByteType, T.ShortType),
    T.DoubleType: (T.ByteType, T.ShortType, T.IntegerType, T.FloatType),
    T.TimestampType: (T.DateType,),
    T.TimestampNTZType: (T.DateType,),
    T.StringType: (T.CharType, T.VarcharType),
}
"""For a stored type, the other types whose every value it holds exactly."""


@dataclass(frozen=True)
class TypeMismatch:
    """An incoming type the stored one can't hold.

    Attributes:
        path: The column, or the path of a nested field (``address.zip``,
            ``items[].price``, ``tags{value}``).
        incoming: The output's type there.
        stored: The table's type there, or None for a nested field it lacks.
    """

    path: str
    incoming: str
    stored: str | None


def type_mismatches(
    incoming: T.DataType, stored: T.DataType, path: str, *, new_fields: bool = False
) -> list[TypeMismatch]:
    """Where ``incoming`` doesn't fit ``stored``.

    Struct fields are matched by name, whatever their order or case; for a
    field only the stored struct has, see :func:`missing_fields`.

    Args:
        incoming: The output's type.
        stored: The table's type.
        path: The column's name.
        new_fields: Accept struct fields the stored type lacks, for a write
            that adds them.

    Returns:
        The mismatches, outermost first; empty when the type fits.
    """
    if isinstance(incoming, T.StructType) and isinstance(stored, T.StructType):
        fields = {field.name.lower(): field.dataType for field in stored}
        found: list[TypeMismatch] = []
        for field in incoming:
            at = f"{path}.{field.name}"
            if field.name.lower() in fields:
                found += type_mismatches(
                    field.dataType, fields[field.name.lower()], at, new_fields=new_fields
                )
            elif not new_fields:
                found.append(TypeMismatch(at, field.dataType.simpleString(), None))
        return found
    if isinstance(incoming, T.ArrayType) and isinstance(stored, T.ArrayType):
        return type_mismatches(
            incoming.elementType, stored.elementType, f"{path}[]", new_fields=new_fields
        )
    if isinstance(incoming, T.MapType) and isinstance(stored, T.MapType):
        return [
            *type_mismatches(
                incoming.keyType, stored.keyType, f"{path}{{key}}", new_fields=new_fields
            ),
            *type_mismatches(
                incoming.valueType, stored.valueType, f"{path}{{value}}", new_fields=new_fields
            ),
        ]
    if _atom_fits(incoming, stored):
        return []
    return [TypeMismatch(path, incoming.simpleString(), stored.simpleString())]


def missing_fields(incoming: T.DataType, stored: T.DataType, path: str) -> list[str]:
    """The paths of struct fields the stored type has and the incoming one lacks.

    Args:
        incoming: The output's type.
        stored: The table's type.
        path: The column's name.

    Returns:
        The paths, in the stored type's order.
    """
    if isinstance(incoming, T.StructType) and isinstance(stored, T.StructType):
        arriving = {field.name.lower(): field.dataType for field in incoming}
        found: list[str] = []
        for field in stored:
            at = f"{path}.{field.name}"
            if field.name.lower() in arriving:
                found += missing_fields(arriving[field.name.lower()], field.dataType, at)
            else:
                found.append(at)
        return found
    if isinstance(incoming, T.ArrayType) and isinstance(stored, T.ArrayType):
        return missing_fields(incoming.elementType, stored.elementType, f"{path}[]")
    if isinstance(incoming, T.MapType) and isinstance(stored, T.MapType):
        return [
            *missing_fields(incoming.keyType, stored.keyType, f"{path}{{key}}"),
            *missing_fields(incoming.valueType, stored.valueType, f"{path}{{value}}"),
        ]
    return []


def _atom_fits(incoming: T.DataType, stored: T.DataType) -> bool:
    if incoming == stored or isinstance(incoming, T.NullType):
        return True
    if isinstance(stored, T.DecimalType):
        whole = stored.precision - stored.scale
        if isinstance(incoming, T.DecimalType):
            fewer_digits = incoming.precision - incoming.scale <= whole
            return incoming.scale <= stored.scale and fewer_digits
        return _INTEGER_DIGITS.get(type(incoming), whole + 1) <= whole
    if type(incoming) in _INTEGERS and type(stored) in _INTEGERS:
        return _INTEGERS.index(type(incoming)) < _INTEGERS.index(type(stored))
    return type(incoming) in _EXACT_IN.get(type(stored), ())


def conformed(column: Column, incoming: T.DataType, stored: T.DataType) -> Column:
    """Cast a column whose type fits to the stored type.

    Nested fields are taken by name, not by position as a plain struct cast
    does, so a struct whose fields arrive in another order keeps its values
    under the right names. Struct fields the stored type lacks come last.

    Args:
        column: The column.
        incoming: Its type.
        stored: The table's type, which ``incoming`` fits.

    Returns:
        The column with the stored type, unchanged when it already has it.
    """
    if same_type(incoming, stored):
        return column
    if isinstance(incoming, T.StructType) and isinstance(stored, T.StructType):
        arriving = {field.name.lower(): field for field in incoming}

        def taken(field: T.StructField) -> Column:
            source = arriving.get(field.name.lower())
            if source is None:
                return F.lit(None).cast(field.dataType)
            value = column.getField(source.name)
            return conformed(value, source.dataType, field.dataType)

        known = [taken(field).alias(field.name) for field in stored]
        stored_names = {name.lower() for name in stored.names}
        new = [
            column.getField(name).alias(name)
            for name in incoming.names
            if name.lower() not in stored_names
        ]
        return F.when(column.isNotNull(), F.struct(*known, *new))
    if isinstance(incoming, T.ArrayType) and isinstance(stored, T.ArrayType):
        source, target = incoming.elementType, stored.elementType
        return F.transform(column, lambda item: conformed(item, source, target))
    if isinstance(incoming, T.MapType) and isinstance(stored, T.MapType):
        keys, values = incoming, stored
        with_keys = F.transform_keys(
            column, lambda key, _: conformed(key, keys.keyType, values.keyType)
        )
        return F.transform_values(
            with_keys, lambda _, value: conformed(value, keys.valueType, values.valueType)
        )
    return column.cast(stored)


def same_type(incoming: T.DataType, stored: T.DataType) -> bool:
    """Whether two types match, field order included, whatever their nullability."""
    if isinstance(incoming, T.StructType) and isinstance(stored, T.StructType):
        return incoming.names == stored.names and all(
            same_type(a.dataType, b.dataType) for a, b in zip(incoming, stored, strict=True)
        )
    if isinstance(incoming, T.ArrayType) and isinstance(stored, T.ArrayType):
        return same_type(incoming.elementType, stored.elementType)
    if isinstance(incoming, T.MapType) and isinstance(stored, T.MapType):
        return same_type(incoming.keyType, stored.keyType) and same_type(
            incoming.valueType, stored.valueType
        )
    return incoming == stored
