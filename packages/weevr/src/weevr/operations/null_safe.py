"""Null-safe comparison of a merge's source and target columns, maps included."""

from __future__ import annotations

from pyspark.sql.types import ArrayType, DataType, MapType, StructType

from weevr.operations.writers import quote_identifier


def same_sql(column: str, source: StructType, target: StructType) -> str:
    """SQL that is true when ``source.<column>`` and ``target.<column>`` hold the same value.

    Two nulls are the same. Spark can't compare maps, so a map, at any depth, is
    compared by its entries in key order.

    Args:
        column: The column; matched without regard to case.
        source: The schema of the merge's source.
        target: The target table's schema.

    Returns:
        A boolean expression, never null, over the ``source`` and ``target`` aliases.
    """
    name = quote_identifier(column)
    left = _comparable(f"source.{name}", _type_of(column, source))
    return f"{left} <=> {_comparable(f'target.{name}', _type_of(column, target))}"


def _type_of(column: str, schema: StructType) -> DataType:
    return next(f.dataType for f in schema.fields if f.name.lower() == column.lower())


def _holds_map(kind: DataType) -> bool:
    if isinstance(kind, StructType):
        return any(_holds_map(field.dataType) for field in kind.fields)
    return isinstance(kind, MapType) or (
        isinstance(kind, ArrayType) and _holds_map(kind.elementType)
    )


def _comparable(value: str, kind: DataType, depth: int = 0) -> str:
    """``value`` with every map in it replaced by its sorted array of entries."""
    if not _holds_map(kind):
        return value
    item = f"x{depth}"
    if isinstance(kind, MapType):
        entry = _comparable(f"{item}.value", kind.valueType, depth + 1)
        entries = f"transform(map_entries({value}), {item} -> struct({item}.key, {entry}))"
        return f"sort_array({entries})"
    if isinstance(kind, ArrayType):
        return f"transform({value}, {item} -> {_comparable(item, kind.elementType, depth + 1)})"
    assert isinstance(kind, StructType)
    fields = ", ".join(
        _comparable(f"{value}.{quote_identifier(field.name)}", field.dataType, depth)
        for field in kind.fields
    )
    return f"IF({value} IS NULL, NULL, struct({fields}))"
