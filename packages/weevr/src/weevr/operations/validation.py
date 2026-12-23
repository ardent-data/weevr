"""Single-pass DataFrame validation, routed by each rule's ``on_failure``."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from weevr.diagnostics import Diagnostic, diagnostic
from weevr.errors import DataValidationError, failure_reason
from weevr.model.validation import ValidationRule
from weevr.telemetry.results import ValidationResult

logger = logging.getLogger(__name__)


class ValidationOutcome:
    """Result of validating a DataFrame against a set of rules.

    Attributes:
        clean_df: Rows that passed every quarantine rule.
        quarantine_df: Rows that failed at least one quarantine rule,
            exploded by failed rule with metadata columns. None when no
            quarantine rules exist or when an aborting rule failed.
        validation_results: Per-rule pass/fail counts.
        must_abort: True if any row failed an ``on_failure: abort`` rule.
        diagnostics: One ``Q202`` warning per ``on_failure: warn`` rule
            that Spark could not evaluate, naming the rule and the reason.
            The rule was not applied.
        rows_quarantined: Source rows that failed at least one quarantine
            rule. A row failing several rules counts once, while
            ``quarantine_df`` holds one row per failed rule. 0 when results
            were not computed.
    """

    __slots__ = (
        "clean_df",
        "quarantine_df",
        "validation_results",
        "must_abort",
        "diagnostics",
        "rows_quarantined",
    )

    def __init__(
        self,
        clean_df: DataFrame,
        quarantine_df: DataFrame | None,
        validation_results: list[ValidationResult],
        must_abort: bool,
        rows_quarantined: int = 0,
        diagnostics: list[Diagnostic] | None = None,
    ) -> None:
        """Initialize with clean/quarantine splits and validation results."""
        self.clean_df = clean_df
        self.quarantine_df = quarantine_df
        self.validation_results = validation_results
        self.must_abort = must_abort
        self.rows_quarantined = rows_quarantined
        self.diagnostics = diagnostics if diagnostics is not None else []


def validate_dataframe(
    df: DataFrame,
    rules: list[ValidationRule],
    compute_results: bool = True,
) -> ValidationOutcome:
    """Evaluate all validation rules in a single pass, routed by ``on_failure``.

    Rules are evaluated as boolean Spark SQL expressions. Each row is tagged
    with pass/fail per rule, then routed by its rule's action:
    - warn: reported only, rows stay in clean_df
    - quarantine: rows moved to quarantine_df (one row per failed rule)
    - abort: must_abort=True, no split performed (caller should abort)

    A rule whose expression Spark cannot analyse (an unknown column or
    function, a syntax error) is never skipped silently: when it
    quarantines or aborts it raises before any Spark job runs; under ``warn`` it is
    logged, reported as not applied, and listed in ``diagnostics`` (``Q202``).

    Args:
        df: Input DataFrame to validate.
        rules: Validation rules to evaluate.
        compute_results: When False, skip the per-rule results aggregation
            (a collect job) for callers that discard it — preview mode.
            ``validation_results`` comes back empty and, with no computed
            counts, ``must_abort`` stays False: the quarantine split
            always runs. Execute-mode callers must keep the default.

    Returns:
        ValidationOutcome with clean/quarantine split and per-rule results.

    Raises:
        DataValidationError: A rule that quarantines or aborts cannot be
            evaluated; it carries that rule's result. Raised in preview
            (``compute_results=False``) too.
    """
    if not rules:
        return ValidationOutcome(
            clean_df=df,
            quarantine_df=None,
            validation_results=[],
            must_abort=False,
        )

    # Step 1: Tag each row with pass/fail per rule
    tagged = df
    applied: list[tuple[int, str, ValidationRule]] = []
    unapplied: list[tuple[int, ValidationRule]] = []

    # Probe each rule's expression individually (driver-side analysis via a
    # no-action select — same construction the application uses), then apply
    # every valid rule in ONE plan mutation. Preserves per-rule
    # applied=False granularity without a per-rule analyzer pass on the
    # growing plan.
    tag_exprs: dict[str, Column] = {}
    unapplied_diagnostics: list[Diagnostic] = []
    for i, rule in enumerate(rules):
        col_name = f"__vr_{i}"
        try:
            # Built inside the probe: some Spark versions parse eagerly.
            expr = F.coalesce(F.expr(str(rule.expr)).cast("boolean"), F.lit(False))
            tagged.select(expr)  # analysis only — no job
        except Exception as exc:
            reason = failure_reason(exc)
            if rule.on_failure != "warn":
                text = (
                    f"Validation rule '{rule.name}' (on_failure: {rule.on_failure}) cannot be "
                    f"evaluated: {reason}"
                )
                raise DataValidationError(
                    text,
                    diagnostics=[diagnostic("Q201", text, expected=[rule.name])],
                    results=[_unapplied_result(rule)],
                ) from exc
            message = (
                f"Validation rule '{rule.name}' (on_failure: {rule.on_failure}) cannot be "
                f"evaluated and was not applied: {reason}"
            )
            logger.warning(message)
            unapplied_diagnostics.append(diagnostic("Q202", message, expected=[rule.name]))
            unapplied.append((i, rule))
            continue
        tag_exprs[col_name] = expr
        applied.append((i, col_name, rule))
    if tag_exprs:
        # Unlike the other batched sites, this ADDS columns rather than
        # replacing in place. Safe for a different reason: the __vr_* tags
        # are always dropped (or excluded from the quarantine projection)
        # before any external exposure, so their insertion order can never
        # be observed.
        tagged = tagged.withColumns(tag_exprs)

    quarantine_rules = [item for item in applied if item[2].on_failure == "quarantine"]

    # Step 2: Compute validation results (and the quarantined source-row
    # count) in a single aggregation
    validation_results: list[ValidationResult] = []
    rows_quarantined = 0
    if compute_results:
        validation_results, rows_quarantined = _compute_results(
            tagged, applied, unapplied, quarantine_rules
        )

        # Step 3: Check for failures that abort
        must_abort = any(
            vr.on_failure == "abort" and vr.rows_failed > 0 for vr in validation_results
        )
        if must_abort:
            return ValidationOutcome(
                clean_df=df,
                quarantine_df=None,
                validation_results=validation_results,
                must_abort=True,
                diagnostics=unapplied_diagnostics,
                rows_quarantined=rows_quarantined,
            )

    # Step 4: Split only on quarantine rules
    if not quarantine_rules:
        clean_df = _drop_tag_columns(tagged, applied)
        return ValidationOutcome(
            clean_df=clean_df,
            quarantine_df=None,
            validation_results=validation_results,
            must_abort=False,
            diagnostics=unapplied_diagnostics,
            rows_quarantined=rows_quarantined,
        )

    # Step 5: Split clean/quarantine on quarantine rules
    original_cols = df.columns
    all_kept = reduce(lambda a, b: a & b, [F.col(c) for _, c, _ in quarantine_rules])
    clean_df = tagged.filter(all_kept).select(*original_cols)
    quarantine_base = tagged.filter(~all_kept)

    # Step 6: Explode quarantine rows — one row per failed quarantine rule
    ts = datetime.now(UTC).isoformat()
    parts: list[DataFrame] = []
    for _, col_name, rule in quarantine_rules:
        part = quarantine_base.filter(~F.col(col_name)).select(
            *original_cols,
            F.lit(rule.name).alias("__rule_name"),
            F.lit(str(rule.expr)).alias("__rule_expression"),
            F.lit(rule.effective_severity()).alias("__severity"),
            F.lit(ts).alias("__quarantine_ts"),
        )
        parts.append(part)

    quarantine_df = reduce(DataFrame.unionAll, parts) if parts else None

    return ValidationOutcome(
        clean_df=clean_df,
        quarantine_df=quarantine_df,
        validation_results=validation_results,
        must_abort=False,
        diagnostics=unapplied_diagnostics,
        rows_quarantined=rows_quarantined,
    )


def _compute_results(
    tagged: DataFrame,
    applied: list[tuple[int, str, ValidationRule]],
    unapplied: list[tuple[int, ValidationRule]],
    quarantine_rules: list[tuple[int, str, ValidationRule]],
) -> tuple[list[ValidationResult], int]:
    """Aggregate pass/fail counts per rule in a single Spark action.

    Returns:
        The per-rule results, and the number of source rows that failed at
        least one quarantine rule (counted once each).
    """
    results: list[ValidationResult] = []
    rows_quarantined = 0

    if applied:
        agg_exprs = []
        for _, col_name, _ in applied:
            agg_exprs.append(F.sum(F.when(F.col(col_name), 1).otherwise(0)).alias(f"{col_name}_p"))
            agg_exprs.append(F.sum(F.when(~F.col(col_name), 1).otherwise(0)).alias(f"{col_name}_f"))
        if quarantine_rules:
            all_kept = reduce(lambda a, b: a & b, [F.col(c) for _, c, _ in quarantine_rules])
            agg_exprs.append(F.sum(F.when(~all_kept, 1).otherwise(0)).alias("__vr_quarantined"))

        counts_row = tagged.agg(*agg_exprs).collect()[0]
        if quarantine_rules:
            rows_quarantined = int(counts_row["__vr_quarantined"] or 0)

        for _, col_name, rule in applied:
            results.append(
                ValidationResult(
                    rule_name=rule.name,
                    expression=str(rule.expr),
                    on_failure=rule.on_failure,
                    severity=rule.effective_severity(),
                    rows_passed=int(counts_row[f"{col_name}_p"] or 0),
                    rows_failed=int(counts_row[f"{col_name}_f"] or 0),
                )
            )

    for _, rule in unapplied:
        results.append(_unapplied_result(rule))

    return results, rows_quarantined


def _unapplied_result(rule: ValidationRule) -> ValidationResult:
    """The result of a rule Spark could not evaluate: no rows, ``applied=False``."""
    return ValidationResult(
        rule_name=rule.name,
        expression=str(rule.expr),
        on_failure=rule.on_failure,
        severity=rule.effective_severity(),
        rows_passed=0,
        rows_failed=0,
        applied=False,
    )


def _drop_tag_columns(
    tagged: DataFrame,
    applied: list[tuple[int, str, ValidationRule]],
) -> DataFrame:
    """Remove temporary validation tag columns from a DataFrame."""
    tags = [col_name for _, col_name, _ in applied]
    return tagged.drop(*tags) if tags else tagged
