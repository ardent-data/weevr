"""Pipeline step dispatcher — routes each step to the appropriate handler."""

import logging
from collections.abc import Callable
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from weevr.errors.exceptions import ExecutionError
from weevr.model.column_set import ColumnSet
from weevr.model.pipeline import (
    AggregateStep,
    CaseWhenStep,
    CastStep,
    CoalesceStep,
    ConcatStep,
    DateOpsStep,
    DedupStep,
    DeriveStep,
    DropStep,
    ExplodeStep,
    FillNullStep,
    FilterStep,
    FlattenStep,
    FormatStep,
    JoinStep,
    MapStep,
    PivotStep,
    RenameStep,
    ResolveStep,
    SelectStep,
    SortStep,
    Step,
    StringOpsStep,
    UnionStep,
    UnpivotStep,
    VariantExtractStep,
    WindowStep,
)
from weevr.operations.pipeline._lookup_meta import LookupMeta
from weevr.operations.pipeline._observations import ObservationRegistry
from weevr.operations.pipeline._result import StepResult
from weevr.operations.pipeline.analytical import (
    apply_aggregate,
    apply_pivot,
    apply_unpivot,
    apply_window,
)
from weevr.operations.pipeline.column_ops import apply_date_ops, apply_string_ops
from weevr.operations.pipeline.concat import apply_concat
from weevr.operations.pipeline.conditional import apply_case_when
from weevr.operations.pipeline.formatting import apply_format
from weevr.operations.pipeline.joins import apply_join, apply_union
from weevr.operations.pipeline.nested import StepPlace, apply_explode, apply_flatten
from weevr.operations.pipeline.null_handling import apply_coalesce, apply_fill_null
from weevr.operations.pipeline.reshaping import apply_dedup, apply_sort
from weevr.operations.pipeline.resolve import apply_resolve, apply_resolve_batch
from weevr.operations.pipeline.transforms import (
    apply_cast,
    apply_derive,
    apply_drop,
    apply_filter,
    apply_rename,
    apply_select,
    count_nulled,
)
from weevr.operations.pipeline.value_mapping import apply_map
from weevr.operations.pipeline.variant import apply_variant_extract
from weevr.operations.safe_cast import CastChecks
from weevr.telemetry.context import (
    Attribution,
    current_attribution,
    reset_attribution,
    set_attribution,
)

__all__ = ["LookupMeta", "ObservationRegistry", "StepResult", "run_pipeline"]

_logger = logging.getLogger(__name__)

# Handler signature: (df, step, sources) -> StepResult
# All handlers receive the full step object and source dict for a uniform interface.
StepHandler = Callable[[DataFrame, Any, dict[str, DataFrame]], StepResult]

_STEP_HANDLERS: dict[type, StepHandler] = {
    # Original steps
    FilterStep: lambda df, step, _src: StepResult(apply_filter(df, step.filter)),
    DeriveStep: lambda df, step, _src: StepResult(apply_derive(df, step.derive)),
    SelectStep: lambda df, step, _src: StepResult(apply_select(df, step.select)),
    DropStep: lambda df, step, _src: StepResult(apply_drop(df, step.drop)),
    # Steps that need more than the frame and the sources are dispatched in run_pipeline: the
    # column sets for a rename, its place in the pipeline for a cast or a nested-data step
    DedupStep: lambda df, step, _src: StepResult(apply_dedup(df, step.dedup)),
    SortStep: lambda df, step, _src: StepResult(apply_sort(df, step.sort)),
    JoinStep: lambda df, step, src: StepResult(apply_join(df, step.join, src)),
    UnionStep: lambda df, step, src: StepResult(apply_union(df, step.union, src)),
    # Analytical steps
    AggregateStep: lambda df, step, _src: StepResult(apply_aggregate(df, step.aggregate)),
    WindowStep: lambda df, step, _src: StepResult(apply_window(df, step.window)),
    PivotStep: lambda df, step, _src: StepResult(apply_pivot(df, step.pivot)),
    UnpivotStep: lambda df, step, _src: StepResult(apply_unpivot(df, step.unpivot)),
    # Conditional step
    CaseWhenStep: lambda df, step, _src: StepResult(apply_case_when(df, step.case_when)),
    # Null-handling steps
    FillNullStep: lambda df, step, _src: apply_fill_null(df, step.fill_null),
    CoalesceStep: lambda df, step, _src: apply_coalesce(df, step.coalesce),
    # Column-ops steps
    StringOpsStep: lambda df, step, _src: StepResult(apply_string_ops(df, step.string_ops)),
    DateOpsStep: lambda df, step, _src: StepResult(apply_date_ops(df, step.date_ops)),
    # Transform step extensions
    ConcatStep: lambda df, step, _src: apply_concat(df, step.concat),
    FormatStep: lambda df, step, _src: apply_format(df, step.format),
}


def _step_key(step: Any) -> str:
    """A step's type key as written in config (``filter``, ``case_when``): its one field's name."""
    fields = getattr(type(step), "model_fields", None)
    if fields:
        return next(iter(fields))
    return type(step).__name__.removesuffix("Step").lower()


def run_pipeline(
    df: DataFrame,
    steps: list[Step],
    sources: dict[str, DataFrame],
    column_sets: dict[str, dict[str, str]] | None = None,
    column_set_defs: dict[str, ColumnSet] | None = None,
    lookups: dict[str, DataFrame] | None = None,
    observations: ObservationRegistry | None = None,
    lookup_meta: dict[str, LookupMeta] | None = None,
    casts: CastChecks | None = None,
    scope: str | None = None,
) -> DataFrame:
    """Execute a sequence of pipeline steps against a working DataFrame.

    Steps are applied in order. Join and union steps may reference other
    loaded source DataFrames via ``sources``. Any Spark exception raised
    during a step is wrapped in :class:`~weevr.errors.exceptions.ExecutionError`
    with step index and type context attached.

    Args:
        df: Initial working DataFrame (typically the primary source).
        steps: Ordered list of pipeline step configurations.
        sources: All loaded source DataFrames, keyed by alias. Required for
            join and union steps that reference secondary sources.
        column_sets: Pre-resolved column set mappings keyed by name. When a
            rename step references a column set, the resolved dict is looked up
            here and passed to ``apply_rename``.
        column_set_defs: Column set model instances keyed by name. Used to read
            ``on_unmapped`` and ``on_extra`` behaviour settings for rename steps
            that reference a column set.
        lookups: Cached lookup DataFrames keyed by name. Required for
            resolve steps that reference named lookups.
        observations: Registry for lazily observed step statistics. When
            provided, each step is recorded as it joins the plan, the rows
            entering the pipeline and leaving each step are counted by
            Observations when the registry's ``step_rows`` is on, and
            stat-producing handlers attach Observations
            instead of running eager aggregations; the caller harvests after
            its terminal action.
        lookup_meta: Materialization-time lookup facts keyed by lookup
            name; resolve steps reuse unique-key outcomes to skip their
            duplicate pre-check when valid.
        casts: The thread's casts; the caller uses it to trace a Spark error
            to the cast step behind it.
        scope: The ``with`` block these steps belong to, if any.

    Returns:
        Final DataFrame after all steps have been applied.

    Raises:
        ExecutionError: If any step fails, with step_index and step_type set.
    """

    def _dispatch_rename(result: DataFrame, step: RenameStep) -> StepResult:
        cs_name = step.rename.column_set
        if cs_name is not None and column_sets is not None and cs_name in column_sets:
            cs_def = (column_set_defs or {}).get(cs_name)
            return StepResult(
                apply_rename(
                    result,
                    step.rename,
                    column_set_mapping=column_sets[cs_name],
                    on_unmapped=cs_def.on_unmapped if cs_def is not None else "keep",
                    on_extra=cs_def.on_extra if cs_def is not None else "ignore",
                )
            )
        return StepResult(apply_rename(result, step.rename))

    def _dispatch_resolve(result: DataFrame, step: ResolveStep) -> StepResult:
        resolve_lookups = lookups or {}
        params = step.resolve
        if params.batch is not None:
            return apply_resolve_batch(
                result,
                params,
                resolve_lookups,
                observations=observations,
                lookup_meta=lookup_meta,
            )
        # Single mode — look up the named lookup DataFrame
        lookup_name = params.lookup
        if lookup_name is None:
            raise ExecutionError("resolve step requires 'lookup'")
        if params.name is None:
            raise ExecutionError("resolve step requires 'name'")
        lookup_df = resolve_lookups.get(lookup_name)
        if lookup_df is None:
            if params.on_failure == "warn":
                _logger.warning(
                    "Resolve '%s': lookup '%s' not found; "
                    "assigning unknown_value sentinel (%d) to all rows.",
                    params.name,
                    lookup_name,
                    params.unknown_value,
                )
                fallback_df = result.withColumn(params.name, F.lit(params.unknown_value))
                if observations is not None:
                    # Total arrives with the terminal action; every row is
                    # unknown by construction, the rest of the stats are
                    # zeros derived from it.
                    obs = observations.create(
                        step="resolve",
                        name=params.name,
                        derive=lambda v: {
                            "total": int(v.get("total") or 0),
                            "matched": 0,
                            "unknown": int(v.get("total") or 0),
                            "invalid": 0,
                            "duplicates": 0,
                            "match_rate": 0.0,
                        },
                    )
                    fallback_df = fallback_df.observe(obs, F.count(F.lit(1)).alias("total"))
                    return StepResult(fallback_df, metadata={})
                total = fallback_df.count()
                return StepResult(
                    fallback_df,
                    metadata={
                        "resolve_stats": {
                            params.name: {
                                "total": total,
                                "matched": 0,
                                "unknown": total,
                                "invalid": 0,
                                "duplicates": 0,
                                "match_rate": 0.0,
                            }
                        }
                    },
                )
            raise ExecutionError(
                f"Lookup '{lookup_name}' not found for resolve step '{params.name}'",
            )
        return apply_resolve(
            result,
            params,
            lookup_df,
            observations=observations,
            lookup_meta=(lookup_meta or {}).get(lookup_name),
        )

    result = df
    if observations is not None and steps:
        result = observations.observe_input(result)
    for i, step in enumerate(steps):
        if observations is not None:
            observations.begin_step(i, step)
        # Log records name the step while it is planned (Spark runs it later, lazily).
        step_token = set_attribution(
            (current_attribution() or Attribution()).for_step(i, _step_key(step))
        )
        try:
            if isinstance(step, RenameStep):
                step_result = _dispatch_rename(result, step)
                result = step_result.df
            elif isinstance(step, ResolveStep):
                step_result = _dispatch_resolve(result, step)
                result = step_result.df
            elif isinstance(step, CastStep):
                if observations is not None and step.cast.on_error == "set_null":
                    result = count_nulled(result, step.cast.columns, observations)
                result = apply_cast(result, step.cast, casts, step=i, scope=scope)
            elif isinstance(step, ExplodeStep):
                result = apply_explode(result, step.explode, StepPlace(i, _step_key(step), scope))
            elif isinstance(step, FlattenStep):
                result = apply_flatten(result, step.flatten, StepPlace(i, _step_key(step), scope))
            elif isinstance(step, VariantExtractStep):
                place = StepPlace(i, _step_key(step), scope)
                result = apply_variant_extract(
                    result, step.variant_extract, place, casts, observations
                )
            elif isinstance(step, MapStep):
                step_result = apply_map(result, step.map, observations=observations)
                result = step_result.df
            else:
                handler = _STEP_HANDLERS.get(type(step))
                if handler is None:
                    step_type = type(step).__name__.removesuffix("Step").lower()
                    raise ExecutionError(
                        f"Pipeline step {i}: unrecognized step type '{step_type}'",
                        step_index=i,
                        step_type=step_type,
                    )
                step_result = handler(result, step, sources)
                result = step_result.df
            if observations is not None:
                result = observations.observe_step_output(result)
        except ExecutionError:
            raise
        except Exception as exc:
            step_type = _step_key(step)
            raise ExecutionError(
                f"Pipeline step {i} ({step_type}) failed",
                cause=exc,
                step_index=i,
                step_type=step_type,
            ) from exc
        finally:
            reset_attribution(step_token)

    # Strip internal flag columns added by steps (e.g. __map_unmapped).
    # These are used within the pipeline for downstream step coordination
    # but must not surface in the output DataFrame.
    flag_cols = [c for c in result.columns if c.startswith("__map_")]
    if flag_cols:
        result = result.drop(*flag_cols)

    return result
