"""Hashing operations — surrogate key generation and change detection."""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ExecutionError
from weevr.model.dimension import ChangeDetectionGroupConfig, DimensionConfig
from weevr.model.keys import ChangeDetectionConfig, GeneratedKey, HashEncoding, KeyConfig
from weevr.operations.key_rendering import render_canonical, render_legacy
from weevr.operations.key_types import (
    InputValue,
    KeyInputs,
    copied_value,
    copies_value,
    read_input,
)

logger = logging.getLogger(__name__)

# Sentinel value substituted for NULL before hashing, ensuring consistent output.
_NULL_SENTINEL = "__NULL__"

# Separator used when concatenating multiple key columns into a single string.
_KEY_SEPARATOR = "|"

# The canonical encoding's segment for a NULL value. A non-NULL segment starts with
# a digit (its length), so the two can never be confused.
_NULL_SEGMENT = "~"

# What a value the target can't hold is marked with, so that it never gets the key of a
# value the target does hold. A canonical segment starts with a digit or the NULL segment.
_UNFIT_SEGMENT = "!"
_UNFIT_SENTINEL = "__UNFIT__"

_NO_INPUTS: KeyInputs = {}


def compute_keys(
    df: DataFrame,
    keys: KeyConfig,
    inputs: KeyInputs = _NO_INPUTS,
    table_types: Mapping[str, T.DataType] | None = None,
) -> DataFrame:
    """Apply key and hash computations declared in a :class:`KeyConfig`.

    Steps are applied in this order:
    1. Validate business key columns exist.
    2. Compute surrogate key (if configured).
    3. Compute change detection hash (if configured).
    4. Compute additional keys (if configured), in declaration order.

    Args:
        df: Input DataFrame.
        keys: Key configuration — business key columns, surrogate key spec,
            change detection spec, additional keys.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.
        table_types: The existing table's column types, by folded name.

    Returns:
        DataFrame with the surrogate key, change detection hash and additional
        key columns appended.

    Raises:
        ExecutionError: If any declared business key column is missing from ``df``.
    """
    result = df

    if keys.business_key:
        _require_columns(df, keys.business_key, "Business key columns")

    if keys.surrogate_key is not None:
        result = compute_generated_key(
            result, keys.surrogate_key, keys.hash_encoding, inputs, table_types
        )

    if keys.change_detection is not None:
        result = _compute_change_hash(result, keys.change_detection, keys.hash_encoding, inputs)

    if keys.additional_keys:
        result = compute_additional_keys(
            result, keys.additional_keys, keys.hash_encoding, inputs, table_types
        )

    return result


def _require_columns(df: DataFrame, columns: list[str], what: str) -> None:
    """Raise ``E125`` when any of ``columns`` is absent from ``df``.

    Args:
        df: The frame at the key step.
        columns: Columns the key needs.
        what: What the columns are, for the message.

    Raises:
        ExecutionError: With one ``E125`` diagnostic listing the missing columns.
    """
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        message = f"{what} not found in DataFrame: {missing}"
        raise ExecutionError(message, diagnostics=[diagnostic("E125", message, expected=missing)])


def compute_generated_key(
    df: DataFrame,
    key: GeneratedKey,
    encoding: HashEncoding = "canonical",
    inputs: KeyInputs = _NO_INPUTS,
    table_types: Mapping[str, T.DataType] | None = None,
) -> DataFrame:
    """Add one generated key column, derived by the key's strategy.

    A hash strategy hashes the input columns' pre-image (:func:`build_key_preimage`),
    so null-containing keys produce a consistent, non-null hash. ``concat`` renders
    each value as the canonical encoding does and joins them with the key's separator,
    giving NULL when any input is NULL; it ignores ``encoding``. ``copy`` passes its
    one input column through unchanged (cast to string under ``output: string``).
    ``none`` adds nothing: the key column must already be in ``df``.

    Each input is read as the target stores it. A value the target can't hold is
    marked in hashed and joined keys, so it never gets the key of a value it can hold.

    Args:
        df: Input DataFrame.
        key: The generated key, with its name and columns filled by its
            declaring block.
        encoding: The declaring block's ``hash_encoding``.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.
        table_types: The existing table's column types, by folded name.

    Returns:
        DataFrame with the key column appended.

    Raises:
        ExecutionError: ``E125`` when an input column, or a ``none`` key's
            existing column, is missing.
    """
    if key.algorithm == "none":
        _require_columns(df, [key.output_column], f"Existing key column of '{key.output_column}'")
        return df
    _require_columns(df, key.input_columns, f"Input columns of key '{key.output_column}'")
    if key.algorithm == "concat":
        parts: list[Column] = []
        for at, column in enumerate(key.input_columns):
            if at:
                parts.append(F.lit(key.separator))
            parts.append(_marked_text(df, column, inputs))
        # concat is NULL as soon as any part is: a NULL input gives a NULL key.
        return df.withColumn(key.output_column, F.concat(*parts))
    if key.algorithm == "copy":
        (source,) = key.input_columns
        if not copies_value(key):
            read = read_input(df, source, inputs)
            value = render_legacy(read.value, read.kind)
            if read.unfit is not None:
                arrived = render_legacy(read.arrived, read.arrived_kind)
                marked = F.concat(F.lit(_UNFIT_SENTINEL), arrived)
                value = F.when(read.unfit, marked).otherwise(value)
        elif source in inputs:
            kept_as = (table_types or {}).get(key.output_column.lower())
            value = copied_value(key, inputs[source], kept_as)
        else:
            value = F.col(source)
        return df.withColumn(key.output_column, value)
    preimage = build_key_preimage(df, key.input_columns, encoding, inputs)
    hash_col = _apply_hash(preimage, key.algorithm, key.output)
    return df.withColumn(key.output_column, hash_col)


def _compute_change_hash(
    df: DataFrame,
    config: ChangeDetectionConfig,
    encoding: HashEncoding = "canonical",
    inputs: KeyInputs = _NO_INPUTS,
) -> DataFrame:
    """Add a change detection hash column derived by hashing the specified columns.

    The hash is always non-null and changes only when data values change.

    Args:
        df: Input DataFrame.
        config: Change detection configuration — output column name, column list,
            and hash algorithm.
        encoding: The key block's ``hash_encoding``.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.

    Returns:
        DataFrame with the change detection hash column appended.
    """
    preimage = build_key_preimage(df, config.columns, encoding, inputs, mark_unfit=False)
    hash_col = _apply_hash(preimage, config.algorithm, config.output)
    return df.withColumn(config.name, hash_col)


@dataclass(frozen=True)
class StoredHash:
    """A change-detection hash calculated from a row as the target stores it.

    Attributes:
        config: The hash's settings.
        encoding: The key block's ``hash_encoding``.
        columns: The target columns it is made from, in order.
    """

    config: ChangeDetectionConfig
    encoding: HashEncoding
    columns: tuple[str, ...]

    def of(self, values: Mapping[str, tuple[Column, T.DataType]]) -> Column:
        """The hash of ``values``: each column's value and type, by folded name."""
        given = (values[name.lower()] for name in self.columns)
        reads = [InputValue(value, kind, None, value, kind) for value, kind in given]
        text = _preimage(reads, self.encoding, mark_unfit=False)
        return _apply_hash(text, self.config.algorithm, self.config.output)

    def on(self, df: DataFrame) -> DataFrame:
        """``df`` with the hash calculated again from its columns."""
        values = {
            field.name.lower(): (F.col(quote_identifier(field.name)), field.dataType)
            for field in df.schema
        }
        name = next((n for n in df.columns if n.lower() == self.config.name.lower()), None)
        return df if name is None else df.withColumn(name, self.of(values))


def build_key_preimage(
    df: DataFrame,
    columns: list[str],
    encoding: HashEncoding = "canonical",
    inputs: KeyInputs = _NO_INPUTS,
    *,
    mark_unfit: bool = True,
) -> Column:
    """Build the text a key or change-detection hash is computed over.

    ``canonical`` renders each value as text and encodes it as ``<length>:<text>``,
    or ``~`` for NULL, with no separator between segments: two different tuples of
    values never give the same text. ``legacy`` is the 1.x encoding: values cast to
    string, NULL replaced by ``__NULL__``, joined with ``|`` — kept byte for byte so
    tables written by 1.x keep their stored keys.

    A value the target can't hold is written as it arrived with a mark no other value
    has: ``!<length>:<text>``, or ``__UNFIT__<text>`` under ``legacy``.

    Args:
        df: The frame the columns belong to.
        columns: The input columns, in key order.
        encoding: ``canonical`` or ``legacy``.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.
        mark_unfit: False to read a value the target can't hold as the NULL
            stored for it, as change detection does.

    Returns:
        A string Column expression, never NULL.
    """
    reads = [read_input(df, column, inputs) for column in columns]
    return _preimage(reads, encoding, mark_unfit=mark_unfit)


def _preimage(reads: Sequence[InputValue], encoding: HashEncoding, *, mark_unfit: bool) -> Column:
    """The text of :func:`build_key_preimage` for values already read."""
    if encoding == "legacy":
        coerced = []
        for read in reads:
            text = F.coalesce(render_legacy(read.value, read.kind), F.lit(_NULL_SENTINEL))
            if mark_unfit and read.unfit is not None:
                arrived = render_legacy(read.arrived, read.arrived_kind)
                marked = F.concat(F.lit(_UNFIT_SENTINEL), arrived)
                text = F.when(read.unfit, marked).otherwise(text)
            coerced.append(text)
        return F.concat_ws(_KEY_SEPARATOR, *coerced)
    segments = []
    for read in reads:
        segment = F.when(read.value.isNull(), F.lit(_NULL_SEGMENT)).otherwise(
            _with_length(render_canonical(read.value, read.kind))
        )
        if mark_unfit and read.unfit is not None:
            arrived = _with_length(render_canonical(read.arrived, read.arrived_kind))
            marked = F.concat(F.lit(_UNFIT_SEGMENT), arrived)
            segment = F.when(read.unfit, marked).otherwise(segment)
        segments.append(segment)
    return F.concat(*segments)


def _with_length(text: Column) -> Column:
    """``<length>:<text>``."""
    return F.concat(F.length(text).cast("string"), F.lit(":"), text)


def _marked_text(df: DataFrame, column: str, inputs: KeyInputs) -> Column:
    """One value's canonical text, marked when the target can't hold the value."""
    read = read_input(df, column, inputs)
    text = render_canonical(read.value, read.kind)
    if read.unfit is None:
        return text
    arrived = render_canonical(read.arrived, read.arrived_kind)
    return F.when(read.unfit, F.concat(F.lit(_UNFIT_SENTINEL), arrived)).otherwise(text)


def _apply_hash(col_expr: Column, algorithm: str, output: str = "native") -> Column:
    """Apply the specified hash algorithm to a Column expression.

    Note:
        ``crc32`` has a 32-bit output space with higher collision risk.
        ``murmur3`` (Spark's ``hash()``) may vary across Spark major versions.
        Neither is recommended for high-cardinality surrogate keys.
    """
    if algorithm == "xxhash64":
        result = F.xxhash64(col_expr)
    elif algorithm == "sha1":
        result = F.sha1(col_expr)
    elif algorithm == "sha256":
        result = F.sha2(col_expr, 256)
    elif algorithm == "sha384":
        result = F.sha2(col_expr, 384)
    elif algorithm == "sha512":
        result = F.sha2(col_expr, 512)
    elif algorithm == "md5":
        result = F.md5(col_expr)
    elif algorithm == "crc32":
        result = F.crc32(col_expr)
    elif algorithm == "murmur3":
        result = F.hash(col_expr)
    else:
        raise ExecutionError(f"Unsupported hash algorithm: '{algorithm}'")

    if output == "string":
        result = result.cast("string")

    return result


# ---------------------------------------------------------------------------
# Dimension key computation
# ---------------------------------------------------------------------------


def compute_dimension_keys(
    df: DataFrame,
    dimension_config: DimensionConfig,
    audit_columns: set[str] | None = None,
    discarded_columns: set[str] | None = None,
    inputs: KeyInputs = _NO_INPUTS,
    table_types: Mapping[str, T.DataType] | None = None,
) -> DataFrame:
    """Apply all key and hash computations declared in a :class:`DimensionConfig`.

    Steps are applied in this order:

    1. Validate that all business key columns exist in the DataFrame.
    2. Compute the primary surrogate key from ``dimension_config.surrogate_key``.
    3. Compute change detection hashes for each group in
       ``dimension_config.change_detection``.
    4. Compute additional keys from ``dimension_config.additional_keys`` (if any).

    Groups that declare ``columns: "auto"`` have their column list resolved at
    runtime by excluding the full set of engine-managed columns (business key,
    surrogate key source and output, additional key sources and outputs, SCD
    tracking columns, audit columns, previous_columns source columns, and
    columns claimed by other explicit groups).

    Args:
        df: Input DataFrame.
        dimension_config: Full dimension configuration — business key, surrogate
            key, change detection groups, additional keys, and SCD settings.
        audit_columns: Names of audit columns to exclude from ``auto`` hash
            computation. When ``None``, no audit columns are excluded.
        discarded_columns: Columns drift handling leaves out of the load,
            excluded from ``auto`` too: a value that is never stored can't be
            a change to the stored row.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.
        table_types: The existing table's column types, by folded name.

    Returns:
        DataFrame with surrogate key, change detection hash, and additional key
        columns appended.

    Raises:
        ExecutionError: If any declared business key column is missing from ``df``.
    """
    result = df

    # 1. Validate business key columns.
    _require_columns(df, dimension_config.business_key, "Business key columns")

    # 2. Compute the primary surrogate key.
    encoding = dimension_config.hash_encoding
    result = compute_generated_key(
        result, dimension_config.surrogate_key, encoding, inputs, table_types
    )

    # 3. Build the exclusion set used for auto column resolution.
    not_payload = (audit_columns or set()) | (discarded_columns or set())
    exclude = build_auto_exclusion_set(dimension_config, not_payload)

    # 4. Compute change detection group hashes.
    if dimension_config.change_detection:
        result = compute_named_group_hashes(
            result, dimension_config.change_detection, exclude, encoding, inputs
        )
        log_unassigned_columns(df.columns, dimension_config, not_payload)

    # 5. Compute additional keys.
    if dimension_config.additional_keys:
        result = compute_additional_keys(
            result, dimension_config.additional_keys, encoding, inputs, table_types
        )

    return result


def resolve_unassigned_columns(
    df_columns: list[str],
    config: DimensionConfig,
    audit_columns: set[str] | None = None,
) -> list[str]:
    """Return payload columns that belong to no explicit change detection group.

    These are the columns a ``columns: "auto"`` group claims. With no
    ``auto`` group they are unassigned and default to overwrite.

    Args:
        df_columns: All column names present in the DataFrame.
        config: Full :class:`DimensionConfig`.
        audit_columns: Names of audit columns, which are engine-managed.

    Returns:
        Sorted column names outside every explicit group and engine-managed column.
    """
    return resolve_auto_columns(df_columns, build_auto_exclusion_set(config, audit_columns))


def log_unassigned_columns(
    df_columns: list[str],
    config: DimensionConfig,
    audit_columns: set[str] | None = None,
) -> None:
    """Log the columns that default to overwrite because no group claims them.

    Nothing is logged when an ``auto`` group absorbs the remaining columns.

    Args:
        df_columns: All column names present in the DataFrame.
        config: Full :class:`DimensionConfig`.
        audit_columns: Names of audit columns, which are engine-managed.
    """
    groups = config.change_detection or {}
    if any(g.columns == "auto" for g in groups.values()):
        return
    unassigned = resolve_unassigned_columns(df_columns, config, audit_columns)
    if unassigned:
        logger.info("Unassigned columns default to overwrite: %s", ", ".join(unassigned))


def resolve_auto_columns(df_columns: list[str], exclude_set: set[str]) -> list[str]:
    """Return the subset of ``df_columns`` not in ``exclude_set``, sorted.

    Used to determine which columns belong to a change detection group that
    declares ``columns: "auto"``.

    Args:
        df_columns: All column names present in the DataFrame.
        exclude_set: Column names to exclude from the result.

    Returns:
        Sorted list of column names that remain after exclusion.
    """
    return sorted(c for c in df_columns if c not in exclude_set)


def compute_named_group_hashes(
    df: DataFrame,
    groups: dict[str, ChangeDetectionGroupConfig],
    exclude_columns: set[str],
    encoding: HashEncoding = "canonical",
    inputs: KeyInputs = _NO_INPUTS,
) -> DataFrame:
    """Add one hash column per change detection group to the DataFrame.

    For each group in ``groups``:

    - The output column name is taken from ``group.name`` when set, otherwise
      the dict key is used.
    - When ``group.columns`` is ``"auto"``, the column list is resolved by
      calling :func:`resolve_auto_columns` with ``exclude_columns``.
    - The hash algorithm defaults to ``sha256`` when ``group.algorithm`` is
      ``None``.
    - A static group (``on_change: "static"``) with neither a name nor an
      algorithm is skipped — no hash column is produced.

    Args:
        df: Input DataFrame.
        groups: Mapping of group key → :class:`ChangeDetectionGroupConfig`.
        exclude_columns: Columns to omit when resolving ``columns: "auto"``.
        encoding: The dimension's ``hash_encoding``.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.

    Returns:
        DataFrame with one hash column appended per qualifying group.

    Raises:
        ExecutionError: ``E125`` when a column a group names is missing.
    """
    result = df

    for group_key, group in groups.items():
        # Skip static groups that carry no name and no algorithm.
        if group.on_change == "static" and group.name is None and group.algorithm is None:
            continue

        output_col = group.name if group.name is not None else group_key
        algorithm = group.algorithm if group.algorithm is not None else "sha256"

        if group.columns == "auto":
            columns = resolve_auto_columns(list(result.columns), exclude_columns)
            if not columns:
                raise ExecutionError(
                    f"change_detection group '{group_key}' uses columns: auto "
                    f"but all columns are engine-managed — no data columns remain"
                )
        else:
            columns = list(group.columns)  # type: ignore[arg-type]
            _require_columns(result, columns, f"Columns of change_detection group '{group_key}'")

        preimage = build_key_preimage(result, columns, encoding, inputs, mark_unfit=False)
        hash_col = _apply_hash(preimage, algorithm, group.output)
        result = result.withColumn(output_col, hash_col)

    return result


def compute_additional_keys(
    df: DataFrame,
    additional_keys: dict[str, GeneratedKey],
    encoding: HashEncoding = "canonical",
    inputs: KeyInputs = _NO_INPUTS,
    table_types: Mapping[str, T.DataType] | None = None,
) -> DataFrame:
    """Add one hash column per additional key to the DataFrame.

    Each entry produces the column its declaring block named (its ``name``,
    else its map key) by hashing its input columns with its algorithm.

    Args:
        df: Input DataFrame.
        additional_keys: Mapping of map key → :class:`GeneratedKey`.
        encoding: The declaring block's ``hash_encoding``.
        inputs: How the target stores the columns (:func:`~weevr.operations.key_types.key_inputs`);
            a column that isn't listed keeps its own type.
        table_types: The existing table's column types, by folded name.

    Returns:
        DataFrame with one hash column appended per additional key.
    """
    result = df
    for key in additional_keys.values():
        result = compute_generated_key(result, key, encoding, inputs, table_types)
    return result


def build_auto_exclusion_set(
    config: DimensionConfig,
    audit_columns: set[str] | None = None,
) -> set[str]:
    """Build the full set of column names to exclude when resolving ``columns: "auto"``.

    The exclusion set covers all engine-managed columns so that ``auto`` groups
    only hash payload data columns:

    - Business key columns.
    - Surrogate key output column name.
    - Surrogate key source columns.
    - Additional key output column names and their source columns.
    - SCD tracking column names (valid_from, valid_to, is_current).
    - Columns explicitly listed in non-auto change detection groups.
    - Output column names of change detection groups (group.name or dict key).
    - previous_columns source column names (the dict values).
    - previous_columns output column names (the dict keys).
    - Audit columns from the resolved audit config.

    Args:
        config: Full :class:`DimensionConfig`.
        audit_columns: Names of audit columns to exclude. When ``None``, no
            audit columns are excluded.

    Returns:
        Set of column names to pass to :func:`resolve_auto_columns`.
    """
    exclude: set[str] = set()

    # Business key and surrogate key.
    exclude.update(config.business_key)
    exclude.add(config.surrogate_key.output_column)
    exclude.update(config.surrogate_key.input_columns)

    # Additional key outputs and sources.
    if config.additional_keys:
        for ak in config.additional_keys.values():
            exclude.add(ak.output_column)
            exclude.update(ak.input_columns)

    # SCD tracking columns.
    exclude.add(config.columns.valid_from)
    exclude.add(config.columns.valid_to)
    exclude.add(config.columns.is_current)

    # Change detection group: columns and output names of non-auto groups.
    if config.change_detection:
        for group_key, group in config.change_detection.items():
            output_col = group.name if group.name is not None else group_key
            exclude.add(output_col)
            if group.columns != "auto":
                exclude.update(group.columns)  # type: ignore[arg-type]

    # previous_columns: exclude output column names (dict keys) since they
    # are engine-managed tracking columns. Source column names (dict values)
    # are NOT excluded — they must remain in the hash so changes to tracked
    # attributes trigger change detection.
    if config.previous_columns:
        exclude.update(config.previous_columns.keys())

    # Audit columns from resolved audit config.
    if audit_columns:
        exclude.update(audit_columns)

    return exclude
