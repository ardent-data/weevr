"""Stops a thread whose table holds keys made from another type than its columns have.

Keys are made from the types the table stores. A table filled when they were made from
the type its source sent holds other keys for the same values, and every row of the next
batch would look new to it. A few stored keys, made again from their stored values, tell.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.keys import GeneratedKey, HashEncoding
from weevr.model.target import ColumnMapping
from weevr.model.thread import Thread
from weevr.operations.hashing import compute_generated_key
from weevr.operations.key_types import KeyInput, KeyInputs, copies_value, generated_keys, is_cdc
from weevr.operations.seeding import system_members
from weevr.operations.type_fit import conformed, same_type, type_mismatches

_SAMPLE = 100
_STORED, _FROM_TABLE = "__stored_key__", "__table_key__"
_LITERALS = (str, bool, int, float, Decimal, dt.date)


@dataclass(frozen=True)
class _Suspect:
    """A key whose stored values may have come from the arriving types."""

    key: GeneratedKey
    inputs: Mapping[str, KeyInput]

    @property
    def lossy(self) -> bool:
        """Whether the stored value can't show what an old key was made from.

        A declared type can drop detail, and text has many forms for one value of
        another type: ``01`` and ``1`` are both the number 1.
        """
        return any(
            (
                source.declared is not None
                and type_mismatches(source.arriving, source.cast, source.home)
            )
            or (
                isinstance(source.arriving, T.StringType)
                and not isinstance(source.stored, T.StringType)
            )
            for source in self.inputs.values()
        )


def check_stored_keys(
    thread: Thread, inputs: KeyInputs, table_columns: Sequence[str], read: Callable[[], DataFrame]
) -> None:
    """Fail when stored keys were made from the types the inputs arrive in.

    Up to 100 rows per key are read, in one Spark action, and only when a key's
    input arrives in a type that can read differently from its column's.

    Args:
        thread: Thread configuration.
        inputs: How the target stores the keys' inputs.
        table_columns: The existing table's columns.
        read: Returns the table's rows; called only when they are needed.

    Raises:
        ExecutionError: ``E136`` when a stored key matches the arriving types and
            not the table's, or when the stored values can't show what the keys were
            made from and none matches the table's.
    """
    if _replaces_table(thread):
        return
    columns = {name.lower() for name in table_columns}
    for key in generated_keys(thread):
        if key.output_column.lower() not in columns:
            continue
        suspect = _suspect(thread, key, inputs)
        if suspect is not None:
            _check(thread, suspect, read())


def _replaces_table(thread: Thread) -> bool:
    """Whether the write keeps none of the stored rows."""
    if thread.target.dimension is not None or is_cdc(thread):
        return False
    return thread.write is None or thread.write.mode == "overwrite"


def _suspect(thread: Thread, key: GeneratedKey, inputs: KeyInputs) -> _Suspect | None:
    """The key with its inputs, when their types leave open what it was made from."""
    if copies_value(key):
        return None
    sources = {name: inputs[name] for name in key.input_columns if name in inputs}
    if len(sources) < len(set(key.input_columns)):
        return None
    if any(source.stored is None or source.stops for source in sources.values()):
        return None
    exact = key.algorithm == "copy" or (key.algorithm != "concat" and _encoding(thread) == "legacy")
    if all(_reads_alike(source, exact) for source in sources.values()):
        return None
    return _Suspect(key, sources)


def _encoding(thread: Thread) -> HashEncoding:
    block = thread.target.dimension or thread.keys
    return block.hash_encoding if block is not None else "canonical"


def _reads_alike(source: KeyInput, exact: bool) -> bool:
    """Whether every type the value goes through gives a key the same text.

    Integers always do. The canonical text drops a decimal's trailing zeros, so
    there decimals do too, unless ``exact`` text is hashed or the declared type
    has fewer decimal places.
    """
    types = [source.arriving, source.cast, source.mapped, source.stored]
    if all(kind is not None and same_type(source.arriving, kind) for kind in types):
        return True
    if _decimal_places(source.cast) < _decimal_places(source.arriving):
        return False  # The declared type rounds the value.
    alike = (T.IntegralType,) if exact else (T.IntegralType, T.DecimalType)
    return all(isinstance(kind, alike) for kind in types)


def _decimal_places(kind: T.DataType) -> int:
    """A decimal's scale; 0 for any other type."""
    return kind.scale if isinstance(kind, T.DecimalType) else 0


def _check(thread: Thread, suspect: _Suspect, table: DataFrame) -> None:
    """Make a sample of stored keys again, from both types, and compare."""
    key, encoding = suspect.key, _encoding(thread)
    rows = _telling_rows(thread, suspect, table).limit(_SAMPLE)
    made = compute_generated_key(rows, key, encoding)
    made = made.withColumnRenamed(key.output_column, _FROM_TABLE)
    arriving = {name: _as_arrived(made, name, source) for name, source in suspect.inputs.items()}
    made = compute_generated_key(made.withColumns(arriving), key, encoding)
    from_table = F.col(_FROM_TABLE).eqNullSafe(F.col(_STORED))
    from_arriving = F.col(quote_identifier(key.output_column)).eqNullSafe(F.col(_STORED))
    found = made.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count(F.when(from_table, 1)).alias("table"),
        F.count(F.when(from_arriving & ~from_table, 1)).alias("arriving"),
    ).collect()[0]
    if found["arriving"]:
        raise _error(thread, suspect, neither=False)
    if suspect.lossy and found["rows"] and not found["table"]:
        raise _error(thread, suspect, neither=True)


def _telling_rows(thread: Thread, suspect: _Suspect, table: DataFrame) -> DataFrame:
    """The inputs, named as the key names them, and the key, of rows the thread keyed itself.

    Left out are nulls, which read the same in every type; rows weevr seeds, whose
    keys are given; and rows whose input is the mapping's default, whose key is the
    null's.
    """
    key = suspect.key
    stored = F.col(quote_identifier(key.output_column))
    rows = table.filter(stored.isNotNull())
    dimension = thread.target.dimension
    surrogate = dimension.surrogate_key.output_column if dimension is not None else ""
    if dimension is not None and surrogate.lower() in {name.lower() for name in table.columns}:
        given = [str(member.sk) for member in system_members(dimension)]
        text = F.col(quote_identifier(surrogate)).cast("string")
        rows = rows.filter(~F.coalesce(text.isin(given), F.lit(False)))
    seeds = thread.target.seed.rows if thread.target.seed is not None else []
    seeded = [str(row[key.output_column]) for row in seeds if key.output_column in row]
    if seeded:
        rows = rows.filter(~stored.cast("string").isin(seeded))
    for source in suspect.inputs.values():
        home = F.col(quote_identifier(source.home))
        rows = rows.filter(home.isNotNull())
        default = _default(thread, source)
        if default is not None:
            rows = rows.filter(~home.eqNullSafe(default))
    homes = [
        F.col(quote_identifier(source.home)).alias(name) for name, source in suspect.inputs.items()
    ]
    return rows.select(*homes, stored.alias(_STORED))


def _default(thread: Thread, source: KeyInput) -> Column | None:
    """The value the mapping stores for a null input, in the column's type."""
    mappings: Mapping[str, ColumnMapping] = {} if is_cdc(thread) else thread.target.columns or {}
    for name, mapping in mappings.items():
        value: Any = mapping.default
        if name.lower() == source.home and isinstance(value, _LITERALS) and source.stored:
            return F.lit(value).try_cast(source.stored)
    return None


def _as_arrived(rows: DataFrame, name: str, source: KeyInput) -> Column:
    """A stored value in the type its source sends; null when it has no such value."""
    stored = rows.schema[name].dataType
    if _changes_map_keys(stored, source.arriving):
        # Two keys can become one, or null, which fails when the query runs.
        return F.lit(None).cast(source.arriving)
    value = conformed(F.col(name), stored, source.arriving, attempt=True)
    try:
        rows.select(value)
    except AnalysisException:
        return F.lit(None).cast(source.arriving)
    return value


def _changes_map_keys(stored: T.DataType, arriving: T.DataType) -> bool:
    """Whether a map, at any depth, has keys of another type."""
    if isinstance(stored, T.MapType) and isinstance(arriving, T.MapType):
        return not same_type(stored.keyType, arriving.keyType) or _changes_map_keys(
            stored.valueType, arriving.valueType
        )
    if isinstance(stored, T.ArrayType) and isinstance(arriving, T.ArrayType):
        return _changes_map_keys(stored.elementType, arriving.elementType)
    if isinstance(stored, T.StructType) and isinstance(arriving, T.StructType):
        fields = {field.name.lower(): field.dataType for field in arriving}
        return any(
            _changes_map_keys(field.dataType, fields[field.name.lower()])
            for field in stored
            if field.name.lower() in fields
        )
    return False


def _error(thread: Thread, suspect: _Suspect, *, neither: bool) -> ExecutionError:
    """The ``E136`` error, with the ways out that this thread has."""
    key = suspect.key.output_column
    sources = suspect.inputs.values()
    types = "; ".join(
        f"{s.column} arrives as {s.arriving.simpleString()}, "
        f"{s.home} is {s.stored.simpleString() if s.stored else 'new'}"
        for s in sources
    )
    if neither:
        what = f"the target's stored values of key '{key}' match neither type of its inputs"
    else:
        what = f"the target's stored values of key '{key}' were made from another type"
    changed = [s for s in sources if s.stored and not same_type(s.arriving, s.stored)]
    casts = ", ".join(
        f"{s.column} to {s.arriving.simpleString()}" for s in changed or list(sources)
    )
    message = (
        f"{what} ({types}), and stored rows would no longer match. To keep the stored keys, "
        f"cast {casts} in a step, under a new name, make the key from that column, and "
        f"{_left_out(thread)}"
    )
    load = thread.load.mode if thread.load is not None else "full"
    if thread.target.dimension is None and load == "full":
        message += ". Or rebuild the table with new keys: run once with write.mode: overwrite"
    problem = diagnostic("E136", message, expected=[key])
    return ExecutionError(message, diagnostics=[problem])


def _left_out(thread: Thread) -> str:
    """How the extra key column stays out of the target."""
    if not is_cdc(thread):
        return "leave it out of the target with discard: true in target.columns"
    if thread.target.drift.columns == "abort":
        return "set drift.columns: discard, which leaves it out of the target"
    if thread.target.drift.columns == "add":
        return "let drift.columns: add put it in the target"
    return "let drift.columns: discard leave it out of the target"
