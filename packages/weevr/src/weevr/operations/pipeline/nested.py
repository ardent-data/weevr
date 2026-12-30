"""Steps that take nested columns apart."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.pipeline import ExplodeParams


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

    array = F.col(quote_identifier(field.name))
    if params.position:
        items = F.posexplode_outer(array) if params.outer else F.posexplode(array)
        items = items.alias(params.position, item)
    else:
        items = (F.explode_outer(array) if params.outer else F.explode(array)).alias(item)
    rows = df.select(*_replacing(df, field.name, [items]))
    if not params.position:
        return rows
    # Spark puts the position first.
    order = _replacing(df, field.name, [F.col(quote_identifier(name)) for name in made])
    return rows.select(*order)


def _replacing(df: DataFrame, name: str, columns: Sequence[Column]) -> list[Column]:
    """The frame's columns in order, with ``columns`` in place of one of them."""
    chosen: list[Column] = []
    for each in df.columns:
        chosen += columns if each == name else [F.col(quote_identifier(each))]
    return chosen
