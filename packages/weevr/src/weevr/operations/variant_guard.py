"""What to say about a VARIANT column that reaches a target.

In Fabric, Power BI Direct Lake can't load a table that has one, even for a model that
doesn't use it, and the SQL analytics endpoint leaves the column out. A model that had
loaded the table before keeps answering with its old rows, so the first such column of an
existing table is stopped unless the config allows it.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import types as T

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import ExecutionError

_HINT = (
    "Extract typed columns with variant_extract and drop the variant, or set "
    "target.allow_variant: true when no Direct Lake model reads the table."
)


def variant_columns(schema: T.StructType) -> list[str]:
    """The columns that are VARIANT, or hold one inside a struct, an array or a map."""
    return [field.name for field in schema if _holds_variant(field.dataType)]


def _holds_variant(kind: T.DataType) -> bool:
    if isinstance(kind, T.StructType):
        return any(_holds_variant(field.dataType) for field in kind)
    if isinstance(kind, T.ArrayType):
        return _holds_variant(kind.elementType)
    if isinstance(kind, T.MapType):
        return _holds_variant(kind.keyType) or _holds_variant(kind.valueType)
    return isinstance(kind, T.VariantType)


def variant_in_target(thread: str, target: str, columns: Sequence[str], node: str) -> Diagnostic:
    """The ``E142`` warning for VARIANT columns a thread writes.

    Args:
        thread: The thread's name.
        target: The target's path or alias.
        columns: The columns, from :func:`variant_columns`.
        node: The node the warning belongs to.
    """
    listed = ", ".join(f"'{name}'" for name in columns)
    noun = "column" if len(columns) == 1 else "columns"
    return diagnostic(
        "E142",
        f"Thread '{thread}': target '{target}' gets the variant {noun} {listed}. In "
        f"Fabric, Direct Lake can't load a table with one, and the SQL analytics endpoint leaves "
        f"the column out",
        node=node,
        expected=list(columns),
        hint=_HINT,
    )


def variant_upgrade_blocked(thread: str, target: str, columns: Sequence[str]) -> ExecutionError:
    """The ``E143`` error for a thread that would give an existing table its first one.

    Args:
        thread: The thread's name.
        target: The target's path or alias.
        columns: The columns, from :func:`variant_columns`.
    """
    listed = ", ".join(f"'{name}'" for name in columns)
    message = (
        f"Thread '{thread}': target '{target}' exists without variant columns, and writing "
        f"{listed} would add the first. In Fabric, Direct Lake models on it would stop refreshing "
        f"and keep their old rows, and the SQL analytics endpoint leaves the column out; none of "
        f"the thread's rows were written"
    )
    return ExecutionError(
        message,
        thread_name=thread,
        diagnostics=[
            diagnostic(
                "E143",
                message,
                expected=list(columns),
                hint=_HINT,
            )
        ],
    )
