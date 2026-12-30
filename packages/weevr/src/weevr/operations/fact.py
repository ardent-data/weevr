"""Fact target validation operations."""

import logging
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import failure_reason
from weevr.model.fact import FactConfig
from weevr.operations.mixed_types import equal

logger = logging.getLogger(__name__)


def validate_fact_schema(df: DataFrame, fact_config: FactConfig) -> list[Diagnostic]:
    """Validate FK column existence against the output DataFrame.

    Driver-side only — inspects the schema and triggers no Spark actions.

    Args:
        df: Output DataFrame after transforms.
        fact_config: Fact target configuration with FK column names.

    Returns:
        One ``E104`` diagnostic per missing FK column.
    """
    diagnostics: list[Diagnostic] = []
    df_columns = set(df.columns)
    for fk_col in fact_config.foreign_keys:
        if fk_col not in df_columns:
            diagnostics.append(
                diagnostic(
                    "E104",
                    f"FK column '{fk_col}' not found in output DataFrame",
                    expected=[fk_col],
                )
            )
    return diagnostics


def sentinel_check_failed(exc: Exception) -> Diagnostic:
    """The ``E124`` advisory for a sentinel check that raised.

    Args:
        exc: What the check raised.

    Returns:
        The diagnostic, with the exception class in ``expected``.
    """
    return diagnostic(
        "E124",
        f"FK sentinel advisory check could not run: {failure_reason(exc)}",
        expected=[type(exc).__name__],
    )


def check_fact_sentinels(df: DataFrame, fact_config: FactConfig) -> list[Diagnostic]:
    """Warn when FK columns contain no sentinel values.

    Evaluates all present FK columns in a single aggregation pass, so the
    cost does not scale with FK count. The check is exact — every row is
    considered, not a sample. FK columns absent from the DataFrame are
    skipped (existence is ``validate_fact_schema``'s job). Advisory only:
    a failing check never raises; it is recorded as an ``E124`` warning
    (exception class in ``expected``) and logged with its traceback.

    Args:
        df: DataFrame to check — the pipeline output or the written table.
        fact_config: Fact target configuration with FK column names and
            sentinel value conventions.

    Returns:
        One advisory ``E114`` diagnostic per FK column with no sentinel values,
        or one ``E124`` when the check could not run.
    """
    diagnostics: list[Diagnostic] = []
    df_columns = set(df.columns)
    present_fks = [c for c in fact_config.foreign_keys if c in df_columns]
    if not present_fks:
        return diagnostics

    sentinel_vals = {
        fact_config.sentinel_values.invalid,
        fact_config.sentinel_values.missing,
    }
    logger.debug(
        "Fact target validation: %d FK columns present, %d missing",
        len(present_fks),
        len(fact_config.foreign_keys) - len(present_fks),
    )
    try:
        # The max is True when any sentinel exists, False when none do, and
        # NULL for all-null or empty columns — only True clears the advisory.
        exprs = [
            F.max(
                reduce(lambda a, b: a | b, [equal(df, F.col(fk), F.lit(v)) for v in sentinel_vals])
            ).alias(fk)
            for fk in dict.fromkeys(present_fks)
        ]
        sentinel_row = df.agg(*exprs).collect()[0]
        for fk_col in present_fks:
            if not sentinel_row[fk_col]:
                found = diagnostic(
                    "E114",
                    f"FK column '{fk_col}' contains no sentinel values ({sentinel_vals})",
                    expected=[fk_col],
                )
                diagnostics.append(found)
                logger.warning(found.message)
    except Exception as exc:
        failed = sentinel_check_failed(exc)
        diagnostics.append(failed)
        logger.warning(failed.message, exc_info=True)

    return diagnostics


def validate_fact_target(df: DataFrame, fact_config: FactConfig) -> list[Diagnostic]:
    """Validate fact target constraints against the output DataFrame.

    Combines the schema-only FK existence check with the sentinel
    advisory check.

    Args:
        df: Output DataFrame after transforms.
        fact_config: Fact target configuration with FK column names.

    Returns:
        Diagnostics: ``E104`` (error) is fatal; ``E114`` (warning) is advisory.
    """
    return validate_fact_schema(df, fact_config) + check_fact_sentinels(df, fact_config)
