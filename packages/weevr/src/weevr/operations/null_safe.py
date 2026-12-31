"""Null-safe comparison of a merge's source and target columns, nested ones included."""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    DataType,
    MapType,
    StructField,
    StructType,
    VariantType,
)

from weevr.delta import quote_identifier


def same_sql(column: str, source: StructType, target: StructType) -> str:
    """SQL that is true when ``source.<column>`` and ``target.<column>`` hold the same value.

    Two nulls are the same. Spark can't compare maps or variants, nor structs with
    different fields, so a column that has one is compared in a common form: a map by its
    entries in key order, a variant by its JSON text, and a struct field by field, matched
    by name, where one that only one side has is null on the other.

    Args:
        column: The column; matched without regard to case.
        source: The schema of the merge's source.
        target: The target table's schema.

    Returns:
        A boolean expression, never null, over the ``source`` and ``target`` aliases.
    """
    name = quote_identifier(column)
    left, right = _type_of(column, source), _type_of(column, target)
    if not _incomparable(left) and _same_fields(left, right):
        return f"source.{name} <=> target.{name}"
    both = _union(left, right)
    return f"{_common(f'source.{name}', left, both)} <=> {_common(f'target.{name}', right, both)}"


def stored_sql(column: str, source: StructType, target: StructType) -> str:
    """``target.<column>`` in the type of ``source.<column>``, so one can stand in for the other.

    Only the shape changes: a struct has the source's fields in its order, and
    one that the table lacks is null.

    Args:
        column: The column; matched without regard to case.
        source: The schema of the merge's source.
        target: The target table's schema.

    Returns:
        An expression over the ``target`` alias.
    """
    kind, shape = _type_of(column, target), _type_of(column, source)
    return _shaped(f"target.{quote_identifier(column)}", kind, shape)


def _shaped(value: str, kind: DataType, shape: DataType, depth: int = 0) -> str:
    """``value``, of type ``kind``, with the struct fields of ``shape`` at every depth."""
    if kind.simpleString().lower() == shape.simpleString().lower():
        return value
    item = f"x{depth}"
    if isinstance(kind, ArrayType) and isinstance(shape, ArrayType):
        return (
            f"transform({value}, {item} -> "
            f"{_shaped(item, kind.elementType, shape.elementType, depth + 1)})"
        )
    if isinstance(kind, MapType) and isinstance(shape, MapType):
        key = _shaped(f"{item}.key", kind.keyType, shape.keyType, depth + 1)
        entry = _shaped(f"{item}.value", kind.valueType, shape.valueType, depth + 1)
        pairs = f"transform(map_entries({value}), {item} -> struct({key}, {entry}))"
        return f"map_from_entries({pairs})"
    if isinstance(kind, StructType) and isinstance(shape, StructType):
        mine = {field.name.lower(): field for field in kind.fields}
        parts = []
        for field in shape.fields:
            own = mine.get(field.name.lower())
            part = (
                f"CAST(NULL AS {field.dataType.simpleString()})"
                if own is None
                else _shaped(
                    f"{value}.{quote_identifier(own.name)}", own.dataType, field.dataType, depth
                )
            )
            name = field.name.replace("\\", "\\\\").replace("'", "\\'")
            parts.append(f"'{name}', {part}")
        return f"IF({value} IS NULL, NULL, named_struct({', '.join(parts)}))"
    return value


def _type_of(column: str, schema: StructType) -> DataType:
    return next(f.dataType for f in schema.fields if f.name.lower() == column.lower())


def _incomparable(kind: DataType) -> bool:
    """Whether a type is, or holds, one that Spark can't compare."""
    if isinstance(kind, StructType):
        return any(_incomparable(field.dataType) for field in kind.fields)
    return isinstance(kind, MapType | VariantType) or (
        isinstance(kind, ArrayType) and _incomparable(kind.elementType)
    )


def _same_fields(left: DataType, right: DataType) -> bool:
    """Whether every struct in two types has the same fields in the same order."""
    if isinstance(left, StructType) and isinstance(right, StructType):
        return len(left.fields) == len(right.fields) and all(
            mine.name.lower() == theirs.name.lower()
            and _same_fields(mine.dataType, theirs.dataType)
            for mine, theirs in zip(left.fields, right.fields, strict=True)
        )
    if isinstance(left, ArrayType) and isinstance(right, ArrayType):
        return _same_fields(left.elementType, right.elementType)
    return True


def _union(left: DataType, right: DataType) -> DataType:
    """``left`` with the struct fields only ``right`` has, at any depth."""
    if isinstance(left, StructType) and isinstance(right, StructType):
        theirs = {field.name.lower(): field for field in right.fields}
        fields = []
        for field in left.fields:
            other = theirs.pop(field.name.lower(), field)
            fields.append(StructField(field.name, _union(field.dataType, other.dataType)))
        return StructType([*fields, *theirs.values()])
    if isinstance(left, ArrayType) and isinstance(right, ArrayType):
        return ArrayType(_union(left.elementType, right.elementType))
    if isinstance(left, MapType) and isinstance(right, MapType):
        keys = _union(left.keyType, right.keyType)
        return MapType(keys, _union(left.valueType, right.valueType))
    return left


def _common(value: str, kind: DataType, both: DataType, depth: int = 0) -> str:
    """``value``, of type ``kind``, in the common form of ``both`` (:func:`_common_type`)."""
    item = f"x{depth}"
    if isinstance(kind, VariantType):
        # Spark writes an object's keys in order and a number without trailing zeros.
        return f"to_json({value})"
    if isinstance(kind, MapType) and isinstance(both, MapType):
        key = _common(f"{item}.key", kind.keyType, both.keyType, depth + 1)
        entry = _common(f"{item}.value", kind.valueType, both.valueType, depth + 1)
        pairs = f"named_struct('key', {key}, 'value', {entry})"
        return f"sort_array(transform(map_entries({value}), {item} -> {pairs}))"
    if isinstance(kind, ArrayType) and isinstance(both, ArrayType):
        element = _common(item, kind.elementType, both.elementType, depth + 1)
        return f"transform({value}, {item} -> {element})"
    if isinstance(kind, StructType) and isinstance(both, StructType):
        mine = {field.name.lower(): field for field in kind.fields}
        parts = []
        for at, field in enumerate(both.fields):
            own = mine.get(field.name.lower())
            if own is None:
                part = f"CAST(NULL AS {_common_type(field.dataType)})"
            else:
                path = f"{value}.{quote_identifier(own.name)}"
                part = _common(path, own.dataType, field.dataType, depth)
            parts.append(f"'c{at}', {part}")
        return f"IF({value} IS NULL, NULL, named_struct({', '.join(parts)}))"
    return value


def _common_type(kind: DataType) -> str:
    """The SQL type of the common form: positional fields, maps as entries, variants as text."""
    if isinstance(kind, MapType):
        key, value = _common_type(kind.keyType), _common_type(kind.valueType)
        return f"array<struct<key: {key}, value: {value}>>"
    if isinstance(kind, ArrayType):
        return f"array<{_common_type(kind.elementType)}>"
    if isinstance(kind, StructType):
        fields = (f"c{at}: {_common_type(f.dataType)}" for at, f in enumerate(kind.fields))
        return f"struct<{', '.join(fields)}>"
    return "string" if isinstance(kind, VariantType) else kind.simpleString()
