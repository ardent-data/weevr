"""What to say about a VARIANT column that reaches a target.

In Fabric only Spark reads a table that has one: the SQL analytics endpoint and Power BI
Direct Lake can't. Writing the first such column to an existing table is a permanent
change of the table, so that is stopped unless the config allows it.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import types as T

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import ExecutionError

VARIANT_FEATURE = "variantType"
"""The Delta table feature a table gets with its first VARIANT column, and keeps."""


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
        f"Thread '{thread}': target '{target}' gets the variant {noun} {listed}; the SQL "
        f"analytics endpoint and Direct Lake can't read a table with one",
        node=node,
        expected=list(columns),
        hint="Extract typed columns with variant_extract and drop the variant, or set "
        "target.allow_variant: true when only Spark reads the table.",
    )


def variant_upgrade_blocked(thread: str, target: str, columns: Sequence[str]) -> ExecutionError:
    """The ``E143`` error for a thread that would change an existing table for good.

    Args:
        thread: The thread's name.
        target: The target's path or alias.
        columns: The columns, from :func:`variant_columns`.
    """
    listed = ", ".join(f"'{name}'" for name in columns)
    message = (
        f"Thread '{thread}': target '{target}' exists without variant columns, and writing "
        f"{listed} would add the first. That is permanent, and readers without variant support, "
        f"such as the SQL analytics endpoint and Direct Lake, could no longer read the table; "
        f"none of the thread's rows were written"
    )
    return ExecutionError(
        message,
        thread_name=thread,
        diagnostics=[
            diagnostic(
                "E143",
                message,
                expected=list(columns),
                hint="Extract typed columns with variant_extract and drop the variant, or set "
                "target.allow_variant: true when only Spark reads the table.",
            )
        ],
    )
