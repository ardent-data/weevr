"""Steps that take nested columns apart."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.pipeline import ExplodeParams, FlattenParams


@dataclass(frozen=True)
class StepPlace:
    """Where a step is in its thread, for its errors.

    Attributes:
        index: The step's index in its pipeline.
        type: Its key in the config.
        scope: The ``with`` block it is in, if any.
    """

    index: int
    type: str
    scope: str | None = None

    def error(
        self, code: str, message: str, columns: Sequence[str], hint: str | None = None
    ) -> ExecutionError:
        """The error that stops the thread at this step."""
        inside = f" of with block '{self.scope}'" if self.scope else ""
        message = f"Step {self.index} ({self.type}){inside}: {message}"
        return ExecutionError(
            message,
            step_index=self.index,
            step_type=self.type,
            diagnostics=[
                diagnostic(
                    code,
                    message,
                    expected=list(columns),
                    step_index=self.index,
                    step_type=self.type,
                    hint=hint,
                )
            ],
        )


def input_field(df: DataFrame, name: str) -> T.StructField:
    """The frame's column of this name, whatever its case.

    Raises:
        AnalysisException: Spark's own error when there is none.
    """
    for field in df.schema:
        if field.name.lower() == name.lower():
            return field
    return df.select(quote_identifier(name)).schema[0]


def require_new_names(place: StepPlace, names: Iterable[str], others: Iterable[str]) -> None:
    """Stop when a step's new columns repeat a name, among themselves or in the frame.

    Args:
        place: The step.
        names: The columns the step makes.
        others: The frame's columns that stay.

    Raises:
        ExecutionError: With ``E141``.
    """
    seen = {name.lower() for name in others}
    taken: list[str] = []
    for name in names:
        if name.lower() in seen:
            taken.append(name)
        seen.add(name.lower())
    if taken:
        listed = ", ".join(f"'{name}'" for name in dict.fromkeys(taken))
        raise place.error(
            "E141",
            f"it would make a second column named {listed}",
            list(dict.fromkeys(taken)),
            hint="Give the new column another name, or rename or drop the other one first.",
        )


def apply_explode(df: DataFrame, params: ExplodeParams, place: StepPlace) -> DataFrame:
    """Turn each item of an array column into a row.

    The item takes the array's place among the columns, and its position comes
    right after it.

    Args:
        df: Input DataFrame.
        params: Explode parameters.
        place: The step, for its errors.

    Returns:
        DataFrame with one row per item.

    Raises:
        ExecutionError: With ``E140`` when the column isn't an array, ``E141``
            when another column has a new column's name.
    """
    field = input_field(df, params.column)
    if not isinstance(field.dataType, T.ArrayType):
        hint = "Explode takes an array column."
        if isinstance(field.dataType, T.MapType):
            hint += " A map isn't supported; map_entries(<column>) in a derive step makes an array."
        raise place.error(
            "E140",
            f"column '{params.column}' is {field.dataType.simpleString()}, not an array",
            [params.column],
            hint=hint,
        )
    item = params.as_ or field.name
    made = [item, params.position] if params.position else [item]
    require_new_names(place, made, (name for name in df.columns if name != field.name))

    df, own_names = _told_apart(df, [field.name])
    array = F.col(quote_identifier(field.name))
    if params.position:
        items = F.posexplode_outer(array) if params.outer else F.posexplode(array)
        items = items.alias(params.position, item)
    else:
        items = (F.explode_outer(array) if params.outer else F.explode(array)).alias(item)
    if not params.position:
        return df.select(*_replacing(df, {field.name: [items]}, own_names))
    rows = df.select(*_replacing(df, {field.name: [items]}))
    # Spark puts the position first.
    order = {field.name: [F.col(quote_identifier(name)) for name in made]}
    return rows.select(*_replacing(df, order, own_names))


def apply_flatten(df: DataFrame, params: FlattenParams, place: StepPlace) -> DataFrame:
    """Replace struct columns with one column per field, in the struct's place.

    A null struct gives null fields.

    Args:
        df: Input DataFrame.
        params: Flatten parameters.
        place: The step, for its errors.

    Returns:
        DataFrame with the struct columns replaced.

    Raises:
        ExecutionError: With ``E140`` when a column isn't a struct, ``E141``
            when two columns would have the same name.
    """
    made: dict[str, list[tuple[str, Column]]] = {}
    for name in params.columns:
        field = input_field(df, name)
        if not isinstance(field.dataType, T.StructType):
            hint = "Flatten takes struct columns."
            if isinstance(field.dataType, T.VariantType):
                hint += " Use a variant_extract step to take fields out of a variant."
            elif isinstance(field.dataType, T.ArrayType):
                hint += " Use an explode step first to make a row of each item."
            raise place.error(
                "E140",
                f"column '{name}' is {field.dataType.simpleString()}, not a struct",
                [name],
                hint=hint,
            )
        made[field.name] = _fields(
            F.col(quote_identifier(field.name)),
            field.dataType,
            (field.name,) if params.prefix else (),
            params,
        )
    # In the frame's order, so a clash is reported on the later column.
    new_names = [new for name in df.columns for new, _ in made.get(name, [])]
    require_new_names(place, new_names, (name for name in df.columns if name not in made))
    df, own_names = _told_apart(df, made)
    fields = {name: [c.alias(new) for new, c in found] for name, found in made.items()}
    return df.select(*_replacing(df, fields, own_names))


def _fields(
    value: Column, kind: T.StructType, path: tuple[str, ...], params: FlattenParams
) -> list[tuple[str, Column]]:
    """The new columns a struct gives, by name."""
    found: list[tuple[str, Column]] = []
    for field in kind:
        inner = value.getField(field.name)
        at = (*path, field.name)
        if params.recursive and isinstance(field.dataType, T.StructType):
            found += _fields(inner, field.dataType, at, params)
        else:
            found.append((params.separator.join(at), inner))
    return found


def _told_apart(df: DataFrame, used: Collection[str]) -> tuple[DataFrame, dict[str, str]]:
    """The frame with a name of its own for each column that shares one, and their names.

    A join can leave two columns of one name, which can't be selected by it. The
    columns a step uses keep theirs, so Spark reports it when one is ambiguous.
    """
    names = [name.lower() for name in df.columns]
    kept = {name.lower() for name in used}
    own_names = {
        f"__weevr_column_{at}": df.columns[at]
        for at, name in enumerate(names)
        if names.count(name) > 1 and name not in kept
    }
    if not own_names:
        return df, {}
    renamed = [
        f"__weevr_column_{at}" if f"__weevr_column_{at}" in own_names else name
        for at, name in enumerate(df.columns)
    ]
    return df.toDF(*renamed), own_names


def _replacing(
    df: DataFrame, new: Mapping[str, Sequence[Column]], own_names: Mapping[str, str] | None = None
) -> list[Column]:
    """The frame's columns in order, with the ``new`` ones in place of those they are keyed by.

    Args:
        df: The frame.
        new: The columns to put in, by the name of the column they replace.
        own_names: Names to give back, from :func:`_told_apart`.
    """
    chosen: list[Column] = []
    for name in df.columns:
        if name in new:
            chosen += new[name]
        else:
            column = F.col(quote_identifier(name))
            own = (own_names or {}).get(name)
            chosen.append(column if own is None else column.alias(own))
    return chosen
