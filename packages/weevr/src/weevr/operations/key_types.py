"""Which type a key or change-hash input is read as: the one its target column stores.

Keys are computed before the output is mapped and cast, and outlive the run that wrote
them. Reading each input as the value the target will hold gives one value one key,
whatever type a source sends it in.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

from pyspark.errors import AnalysisException, ParseException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.model.keys import GeneratedKey
from weevr.model.target import ColumnMapping
from weevr.model.thread import Thread
from weevr.operations.drift import DriftBaseline, folded, new_columns
from weevr.operations.safe_cast import CastChecks, with_default
from weevr.operations.type_fit import conformed, same_type, type_mismatches
from weevr.operations.value_fit import fits_type

_VALUE_BY_VALUE = ("set_null", "quarantine", "discard_row")
_NESTED = (T.StructType, T.ArrayType, T.MapType)


@dataclass(frozen=True)
class InputValue:
    """One key input as the target stores it.

    Attributes:
        value: The value, null where the target's type can't hold it.
        kind: Its type.
        unfit: True where the target's type can't hold the value; None when it
            holds every value.
        arrived: The value before it was brought to the target's type.
        arrived_kind: That value's type.
    """

    value: Column
    kind: T.DataType
    unfit: Column | None
    arrived: Column
    arrived_kind: T.DataType


@dataclass(frozen=True)
class KeyInput:
    """How the target stores a column that keys or change hashes are made from.

    Attributes:
        column: The frame's column that holds the value.
        home: The target column that stores it.
        arriving: The type the column arrives in.
        declared: The ``type:`` that ``target.columns`` gives ``home``, if any.
        cast: The type after that cast; ``arriving`` without one.
        mapped: The type after that cast and the mapping's ``default:``, which can
            widen it; ``arriving`` without either.
        stored: ``home``'s type in the existing table; None when the table
            doesn't have it yet.
        judged: Whether ``stored`` can't hold every value of ``mapped``, and
            ``drift.data_type`` settles the values one by one.
        typed: The value after that cast, by the expression the mapping uses.
    """

    column: str
    home: str
    arriving: T.DataType
    declared: str | None
    cast: T.DataType
    mapped: T.DataType
    stored: T.DataType | None
    judged: bool
    typed: Column = field(compare=False)

    @property
    def stops(self) -> bool:
        """Whether the type doesn't fit and no option settles its values."""
        return (
            self.stored is not None
            and not self.judged
            and bool(type_mismatches(self.mapped, self.stored, self.home, new_fields=True))
        )

    def as_mapped(self) -> Column:
        """The value ``target.columns`` gives the column, before the table's type.

        A null stays null: the mapping's default changes the type a key is made
        from, never the key.
        """
        return self.typed if self.mapped == self.cast else self.typed.try_cast(self.mapped)

    def read(self) -> InputValue:
        """The value as the target stores it."""
        return self.settled(self.as_mapped())

    def settled(self, value: Column) -> InputValue:
        """``value``, which has the mapped type, as the table stores it.

        A type that doesn't fit is kept when nothing settles its values: the
        thread stops before the write, or widens the column to it.
        """
        if self.stored is None or self.stops:
            return InputValue(value, self.mapped, None, value, self.mapped)
        if not self.judged:
            held = conformed(value, self.mapped, self.stored)
            return InputValue(held, self.stored, None, value, self.mapped)
        fits = fits_type(value, self.mapped, self.stored)
        held = F.when(fits, value.try_cast(self.stored))
        return InputValue(held, self.stored, ~fits, value, self.mapped)


KeyInputs = Mapping[str, KeyInput]
"""By the name a key uses for the column; a column that isn't in it keeps its own type."""


def read_input(df: DataFrame, column: str, inputs: KeyInputs) -> InputValue:
    """One input of a key or change hash, as the target stores it."""
    if column in inputs:
        return inputs[column].read()
    value, kind = F.col(column), df.schema[column].dataType
    return InputValue(value, kind, None, value, kind)


def key_inputs(
    df: DataFrame, thread: Thread, baseline: DriftBaseline, casts: CastChecks | None = None
) -> dict[str, KeyInput]:
    """How the target stores each column of the output that a key could be made from.

    A column is stored in the target column of its own name, or in the first one
    that ``target.columns`` only renames it to. A cast under another name makes
    another value, so it doesn't count. A CDC thread skips the mapping. Columns
    weevr generates, audit columns, and columns no target column stores are
    left out: they keep their own type.

    Args:
        df: The output, before keys are computed.
        thread: Thread configuration.
        baseline: The existing table's schema, and the warp's columns.
        casts: The thread's casts, to trace a Spark error to the one behind it.

    Returns:
        The columns that are stored. A key that copies its input's value is
        listed with that input, so a key made from it reads the same value.
    """
    if thread.target.dimension is None and thread.keys is None:
        return {}
    casts = casts if casts is not None else CastChecks()
    table = {f.name.lower(): f.dataType for f in baseline.table or ()}
    by_value = thread.target.drift.data_type in _VALUE_BY_VALUE
    mappings = _mappings(thread)
    stored_names = _stored_columns(df, thread, baseline, mappings)
    managed = _managed(thread)
    inputs: dict[str, KeyInput] = {}
    for source in df.schema:
        name = source.name
        if name.lower() in managed:
            continue
        home = _home(name.lower(), mappings, stored_names)
        if home is None:
            continue
        typed = _typed(df, source, mappings.get(home), home, casts)
        stored = table.get(home)
        inputs[name] = KeyInput(
            column=name,
            home=home,
            arriving=source.dataType,
            declared=typed.declared,
            cast=typed.cast,
            mapped=typed.mapped,
            stored=stored,
            judged=by_value and stored is not None and _judged(df, name, typed.mapped, stored),
            typed=typed.value,
        )
    for key in generated_keys(thread):
        if copies_value(key) and key.input_columns[0] in inputs:
            inputs[key.output_column] = inputs[key.input_columns[0]]
    return inputs


def copied_value(key: GeneratedKey, source: KeyInput, kept_as: T.DataType | None) -> Column:
    """What a key that copies its column's own value holds.

    A value its column might not hold is left as it is: it is settled together
    with the column (:func:`settle_copies`).

    Args:
        key: The key.
        source: Its input.
        kept_as: The key column's type in the existing table, if it is there.
            A table filled before the input's column got its type can have a
            narrower one, which takes the value as it arrives.
    """
    if source.judged:
        return source.as_mapped()
    read = source.read()
    if (
        kept_as is not None
        and type_mismatches(read.kind, kept_as, key.output_column, new_fields=True)
        and not type_mismatches(source.arriving, kept_as, key.output_column, new_fields=True)
    ):
        return F.col(source.column)
    return read.value


def settle_copies(df: DataFrame, thread: Thread, inputs: KeyInputs) -> DataFrame:
    """Null each copied key whose value its input's column can't hold, and cast the others."""
    settled = {
        name: source.settled(F.col(name)).value
        for name, source in judged_copies(thread, inputs).items()
        if name in df.columns and same_type(df.schema[name].dataType, source.mapped)
    }
    return df.withColumns(settled) if settled else df


def judged_copies(thread: Thread, inputs: KeyInputs) -> dict[str, KeyInput]:
    """The keys that copy a value the target's type might not hold, with their inputs."""
    return {
        key.output_column: inputs[key.output_column]
        for key in generated_keys(thread)
        if copies_value(key) and key.output_column in inputs and inputs[key.output_column].judged
    }


def with_key_inputs(columns: Collection[str], thread: Thread, inputs: KeyInputs) -> set[str]:
    """``columns``, folded, with the target columns generated keys among them are made from."""
    made_from = {key.output_column.lower(): key.input_columns for key in generated_keys(thread)}
    homes = {name.lower(): source.home for name, source in inputs.items()}
    found: set[str] = set()
    waiting = list(columns)
    while waiting:
        name = waiting.pop().lower()
        if name in found:
            continue
        found.add(name)
        if name in homes:
            found.add(homes[name])
        waiting += made_from.get(name, [])
    return found


def generated_keys(thread: Thread) -> list[GeneratedKey]:
    """The thread's surrogate and additional keys that weevr computes, in that order."""
    block = thread.target.dimension or thread.keys
    if block is None:
        return []
    surrogate = [block.surrogate_key] if block.surrogate_key is not None else []
    keys = [*surrogate, *(block.additional_keys or {}).values()]
    return [key for key in keys if key.algorithm != "none"]


def copies_value(key: GeneratedKey) -> bool:
    """Whether a key is its column's own value, in the column's own type."""
    return key.algorithm == "copy" and key.output != "string"


def generated_columns(thread: Thread) -> list[str]:
    """Columns the thread's keys and dimension settings generate.

    A key with ``algorithm: none`` isn't one: it is the data's own column.
    """
    dimension, keys = thread.target.dimension, thread.keys
    generated: list[str] = []
    if dimension is not None:
        generated += [name for name, how in dimension.key_strategies().items() if how != "none"]
        generated += dimension.change_hash_columns()
        generated += dimension.previous_columns or {}
        if dimension.track_history:
            scd = dimension.columns
            generated += [scd.valid_from, scd.valid_to, scd.is_current]
    elif keys is not None:
        generated += keys.key_strategies()
        if keys.change_detection is not None:
            generated.append(keys.change_detection.name)
    return generated


def is_cdc(thread: Thread) -> bool:
    """Whether the thread applies a change feed, which skips ``target.columns``."""
    return thread.load is not None and thread.load.mode == "cdc"


def source_column(name: str, mapping: Any) -> str:
    """The column a mapping takes its value from, folded; any other expression as its text."""
    if mapping is None or mapping.expr is None:
        return name.lower()
    return str(mapping.expr).strip().strip("`").lower()


def _managed(thread: Thread) -> set[str]:
    return folded([*generated_columns(thread), *(thread.target.audit_columns or {})])


def _mappings(thread: Thread) -> dict[str, ColumnMapping]:
    """``target.columns`` by folded name; empty for a CDC thread."""
    if is_cdc(thread):
        return {}
    return {name.lower(): mapping for name, mapping in (thread.target.columns or {}).items()}


def _stored_columns(
    df: DataFrame, thread: Thread, baseline: DriftBaseline, mappings: Mapping[str, ColumnMapping]
) -> set[str]:
    """The target columns, folded, that the output's values are written to."""
    explicit = thread.target.mapping_mode == "explicit" and bool(mappings)
    sent = folded(mappings if explicit else [*df.columns, *mappings])
    sent -= {name for name, mapping in mappings.items() if mapping.discard}
    sent -= _managed(thread)
    if thread.target.drift.columns != "add":
        sent -= folded(new_columns(sorted(sent), thread.target.drift, baseline))
    return sent


def _home(
    column: str, mappings: Mapping[str, ColumnMapping], stored: Collection[str]
) -> str | None:
    """The target column that stores ``column``'s own value."""
    if column in stored and source_column(column, mappings.get(column)) == column:
        return column
    for name, mapping in mappings.items():
        if (
            name in stored
            and mapping.type is None
            and mapping.expr is not None
            and source_column(name, mapping) == column
        ):
            return name
    return None


@dataclass(frozen=True)
class _Typed:
    """A column after its mapping's cast, and the types that and the ``default:`` give it."""

    value: Column
    declared: str | None
    cast: T.DataType
    mapped: T.DataType


def _typed(
    df: DataFrame,
    source: T.StructField,
    mapping: ColumnMapping | None,
    home: str,
    casts: CastChecks,
) -> _Typed:
    """What the mapping of ``home``, the target column that stores it, makes of a column."""
    value = F.col(source.name)
    as_it_is = _Typed(value, None, source.dataType, source.dataType)
    if mapping is None or (mapping.type is None and mapping.default is None):
        return as_it_is
    try:
        if mapping.type is not None:
            value = casts.checked(df, value, mapping.type, home, on_error=mapping.on_error)
        filled = with_default(df, value, mapping.default)
        cast, mapped = df.select(value.alias("cast"), filled.alias("mapped")).schema
        return _Typed(value, mapping.type, cast.dataType, mapped.dataType)
    except (AnalysisException, ParseException):
        # The mapping itself fails on it, with the message for that.
        return as_it_is


def _judged(df: DataFrame, column: str, mapped: T.DataType, stored: T.DataType) -> bool:
    """Whether ``stored`` can't hold every value of ``mapped``, and each can be tested."""
    if isinstance(mapped, _NESTED) or isinstance(stored, _NESTED):
        return False
    if not type_mismatches(mapped, stored, column):
        return False
    try:
        df.select(fits_type(F.lit(None).cast(mapped), mapped, stored))
    except AnalysisException:
        return False
    return True
