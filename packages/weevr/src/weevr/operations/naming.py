"""Naming normalization functions."""

from __future__ import annotations

import fnmatch
import logging
import re
from collections import Counter
from collections.abc import Callable
from typing import TYPE_CHECKING

from weevr.errors.exceptions import ConfigError
from weevr.model.naming import NamingConfig, NamingPattern
from weevr.reserved_words import resolve_effective_words

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from weevr.model.column_set import ReservedWordConfig

_log = logging.getLogger(__name__)


def _tokenize(name: str) -> list[str]:
    """Split a name into lowercase word tokens.

    Handles underscores, hyphens, spaces, camelCase boundaries,
    and acronym boundaries (e.g., HTTPStatus -> [http, status]).
    """
    # Replace underscores, hyphens, spaces with a uniform separator
    s = re.sub(r"[_\-\s]+", " ", name).strip()
    if not s:
        return []

    # Split on camelCase and acronym boundaries
    # Insert space before: uppercase followed by lowercase (acronym end)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1 \2", s)
    # Insert space before: lowercase/digit followed by uppercase
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", s)

    return [t.lower() for t in s.split() if t]


def _snake_case(tokens: list[str]) -> str:
    return "_".join(tokens)


def _camel_case(tokens: list[str]) -> str:
    if not tokens:
        return ""
    return tokens[0] + "".join(t.capitalize() for t in tokens[1:])


def _pascal_case(tokens: list[str]) -> str:
    return "".join(t.capitalize() for t in tokens)


def _upper_snake_case(tokens: list[str]) -> str:
    return "_".join(t.upper() for t in tokens)


def _title_snake_case(tokens: list[str]) -> str:
    return "_".join(t.capitalize() for t in tokens)


def _title_case(tokens: list[str]) -> str:
    return " ".join(t.capitalize() for t in tokens)


def _lowercase(tokens: list[str]) -> str:
    return "".join(tokens)


def _uppercase(tokens: list[str]) -> str:
    return "".join(t.upper() for t in tokens)


def _kebab_case(tokens: list[str]) -> str:
    return "-".join(tokens)


_PATTERN_FUNCS = {
    NamingPattern.SNAKE_CASE: _snake_case,
    NamingPattern.CAMEL_CASE: _camel_case,
    NamingPattern.PASCAL_CASE: _pascal_case,
    NamingPattern.UPPER_SNAKE_CASE: _upper_snake_case,
    NamingPattern.TITLE_SNAKE_CASE: _title_snake_case,
    NamingPattern.TITLE_CASE: _title_case,
    NamingPattern.LOWERCASE: _lowercase,
    NamingPattern.UPPERCASE: _uppercase,
    NamingPattern.KEBAB_CASE: _kebab_case,
}


def normalize_name(name: str, pattern: NamingPattern) -> str:
    """Normalize a name according to the given pattern.

    Args:
        name: The name to normalize.
        pattern: The target naming pattern.

    Returns:
        The normalized name. Returns the original name if pattern is NONE.
    """
    if pattern == NamingPattern.NONE:
        return name
    tokens = _tokenize(name)
    if not tokens:
        return name
    return _PATTERN_FUNCS[pattern](tokens)


def is_excluded(column_name: str, exclude_patterns: list[str]) -> bool:
    """Check if a column name matches any exclusion pattern.

    Args:
        column_name: The column name to check.
        exclude_patterns: List of glob patterns or explicit names.

    Returns:
        True if the column should be excluded from normalization.
    """
    return any(fnmatch.fnmatch(column_name, p) for p in exclude_patterns)


def _resolve_quote(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Quote strategy: return renames unchanged (backtick-quoting is implicit)."""
    return dict(renames)


def _resolve_prefix(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Prefix strategy: prepend config.prefix to colliding names."""
    updated: dict[str, str | None] = {}
    for original, output in renames.items():
        if output.lower() in effective_words:
            prefixed = config.prefix + output
            _log.debug("Reserved word protection: '%s' -> '%s'", output, prefixed)
            updated[original] = prefixed
        else:
            updated[original] = output
    return updated


def _resolve_abort(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Abort strategy: raise ConfigError listing all colliding names."""
    conflicts: list[str] = []
    updated: dict[str, str | None] = {}
    for original, output in renames.items():
        if output.lower() in effective_words:
            conflicts.append(output)
        updated[original] = output
    if conflicts:
        raise ConfigError(f"Column names are SQL reserved words: {', '.join(sorted(conflicts))}")
    return updated


def _resolve_suffix(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Suffix strategy: append config.suffix to colliding names."""
    updated: dict[str, str | None] = {}
    for original, output in renames.items():
        if output.lower() in effective_words:
            suffixed = output + config.suffix
            _log.debug("Reserved word protection: '%s' -> '%s'", output, suffixed)
            updated[original] = suffixed
        else:
            updated[original] = output
    return updated


def _resolve_revert(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Revert strategy: discard rename for collisions, keep original name."""
    updated: dict[str, str | None] = {}
    for original, output in renames.items():
        if output.lower() in effective_words:
            _log.warning(
                "Reserved word protection: reverted '%s' -> kept '%s'",
                output,
                original,
            )
            updated[original] = original
        else:
            updated[original] = output
    return updated


def _resolve_discard(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Discard strategy: leave out colliding columns (None sentinel)."""
    updated: dict[str, str | None] = {}
    for original, output in renames.items():
        if output.lower() in effective_words:
            _log.warning(
                "Reserved word protection: discarded column '%s' (reserved word '%s')",
                original,
                output,
            )
            updated[original] = None
        else:
            updated[original] = output
    return updated


def _resolve_rename(
    renames: dict[str, str],
    config: ReservedWordConfig,
    effective_words: frozenset[str],
) -> dict[str, str | None]:
    """Rename strategy: apply rename_map, delegate unmapped to fallback."""
    rename_map = config.rename_map or {}
    updated: dict[str, str | None] = {}
    unmapped: dict[str, str] = {}

    for original, output in renames.items():
        if output.lower() in effective_words:
            mapped_name = rename_map.get(output.lower())
            if mapped_name is not None:
                _log.debug(
                    "Reserved word protection: '%s' -> '%s' (rename_map)",
                    output,
                    mapped_name,
                )
                updated[original] = mapped_name
            else:
                unmapped[original] = output
        else:
            updated[original] = output

    # Delegate unmapped collisions to the fallback strategy
    if unmapped:
        fallback = config.fallback or "quote"
        fallback_fn = _STRATEGY_DISPATCH[fallback]
        fallback_result = fallback_fn(unmapped, config, effective_words)
        updated.update(fallback_result)

    return updated


_STRATEGY_DISPATCH: dict[
    str,
    Callable[
        [dict[str, str], ReservedWordConfig, frozenset[str]],
        dict[str, str | None],
    ],
] = {
    "quote": _resolve_quote,
    "prefix": _resolve_prefix,
    "abort": _resolve_abort,
    "suffix": _resolve_suffix,
    "rename": _resolve_rename,
    "revert": _resolve_revert,
    "discard": _resolve_discard,
}


def _apply_reserved_word_protection(
    renames: dict[str, str], config: ReservedWordConfig
) -> dict[str, str | None]:
    """Apply reserved word protection to a column rename mapping.

    Checks each output column name against the effective reserved word set and
    applies the configured strategy to any conflicts.

    Args:
        renames: Mapping of original column name to normalized output name.
        config: Reserved word configuration with strategy, prefix, extend, and exclude.

    Returns:
        Updated renames dict with reserved word conflicts resolved. ``None``
        values indicate columns to be discarded (``strategy="discard"``).

    Raises:
        ConfigError: If ``strategy="abort"`` and any output names are reserved words.
    """
    effective_words = resolve_effective_words(config)
    strategy_fn = _STRATEGY_DISPATCH[config.strategy]
    return strategy_fn(renames, config, effective_words)


def _suffix_duplicates(renames: dict[str, str], duplicates: dict[str, list[str]]) -> dict[str, str]:
    """Rename all but the first column of each duplicate group to a free ``_N`` name.

    The first column in source order keeps the name; each later one takes the
    lowest ``_N`` (N >= 2) not already used by any output name.

    Args:
        renames: Mapping of original column name to output name.
        duplicates: Output name to the source columns that produce it, in
            source order.

    Returns:
        Updated renames with unique output names.
    """
    updated = dict(renames)
    taken = set(updated.values())
    for base_name, source_cols in duplicates.items():
        for old_col in source_cols[1:]:
            idx = 2
            while f"{base_name}_{idx}" in taken:
                idx += 1
            suffixed = f"{base_name}_{idx}"
            taken.add(suffixed)
            _log.warning(
                "Column '%s' resolves to '%s' (already taken); renamed to '%s'",
                old_col,
                base_name,
                suffixed,
            )
            updated[old_col] = suffixed
    return updated


def _resolve_final_collisions(kept: dict[str, str], on_collision: str) -> dict[str, str]:
    """Apply ``on_collision`` to duplicate names left after reserved word protection.

    Args:
        kept: Mapping of original column name to final output name.
        on_collision: ``"abort"`` or ``"suffix"``.

    Returns:
        Mapping with unique output names.

    Raises:
        ConfigError: If duplicates remain and ``on_collision`` is ``"abort"``.
    """
    seen: dict[str, list[str]] = {}
    for old, new in kept.items():
        seen.setdefault(new, []).append(old)
    duplicates = {new: sources for new, sources in seen.items() if len(sources) > 1}
    if not duplicates:
        return kept

    if on_collision == "abort":
        details = "; ".join(f"'{new}' from {srcs}" for new, srcs in duplicates.items())
        raise ConfigError(f"Reserved word protection produces duplicate columns: {details}")
    return _suffix_duplicates(kept, duplicates)


def normalize_columns(df: DataFrame, config: NamingConfig) -> DataFrame:
    """Normalize column names in a DataFrame according to the naming config.

    Args:
        df: Input DataFrame.
        config: Naming configuration with column pattern and exclusions.

    Returns:
        DataFrame with normalized column names.

    Raises:
        ConfigError: If the DataFrame already has duplicate column names, or
            normalization produces them and ``on_collision`` is ``"abort"``.
    """
    if config.columns is None or config.columns == NamingPattern.NONE:
        return df

    # Renames are keyed by name, so a repeated name would quietly lose a column
    repeated = sorted(name for name, count in Counter(df.columns).items() if count > 1)
    if repeated:
        raise ConfigError(
            f"Can't normalize duplicate column names: {repeated}. "
            f"Set a prefix on the join that adds them, or rename them first."
        )

    if config.columns == NamingPattern.KEBAB_CASE:
        _log.warning("kebab-case column names require backtick-quoting in SQL expressions")

    renames: dict[str, str] = {}
    for col_name in df.columns:
        if is_excluded(col_name, config.exclude):
            renames[col_name] = col_name
        else:
            renames[col_name] = normalize_name(col_name, config.columns)

    # Detect collision groups (preserve source column order via dict iteration order)
    seen: dict[str, list[str]] = {}
    for old, new in renames.items():
        seen.setdefault(new, []).append(old)
    duplicates = {new: sources for new, sources in seen.items() if len(sources) > 1}

    if duplicates:
        if config.on_collision == "abort":
            details = "; ".join(f"'{new}' from {srcs}" for new, srcs in duplicates.items())
            raise ConfigError(f"Naming normalization produces duplicate columns: {details}")

        renames = _suffix_duplicates(renames, duplicates)

    if config.reserved_words is not None:
        protected = _apply_reserved_word_protection(renames, config.reserved_words)
        # Filter out discarded columns (None sentinel from the discard strategy)
        kept = {k: v for k, v in protected.items() if v is not None}
        # Protection can land a name on another column's name — on_collision
        # governs the final names, so check again
        kept = _resolve_final_collisions(kept, config.on_collision)
    else:
        kept = renames

    for old, new in kept.items():
        if old != new:
            _log.debug("  normalize: '%s' -> '%s'", old, new)

    # Rename via toDF() to avoid ambiguous column references when dedup
    # creates output names that collide with other columns' original names.
    if len(kept) < len(df.columns):
        # Narrow by position: Spark resolves names case-insensitively, so
        # selecting 'order' is ambiguous next to an 'Order' column.
        positions = [df.columns.index(old) for old in kept]
        placeholders = [f"_{i}" for i in range(len(df.columns))]
        df = df.toDF(*placeholders).select([placeholders[i] for i in positions])
    return df.toDF(*kept.values())


def normalize_table_name(name: str, config: NamingConfig) -> str:
    """Normalize a table name according to the naming config.

    Applies pattern normalization followed by reserved word protection
    when configured.

    Args:
        name: The table name to normalize.
        config: Naming configuration with table pattern and optional
            reserved word settings.

    Returns:
        The normalized table name, or original if no table pattern is set.

    Raises:
        ConfigError: If the normalized name is a reserved word and
            ``strategy="abort"``.
    """
    if config.tables is None or config.tables == NamingPattern.NONE:
        result = name
    else:
        result = normalize_name(name, config.tables)

    if config.reserved_words is not None:
        if config.reserved_words.strategy == "discard":
            raise ConfigError("Reserved word strategy 'discard' is not valid for table names")
        if (
            config.reserved_words.strategy == "rename"
            and config.reserved_words.fallback == "discard"
        ):
            raise ConfigError("Reserved word fallback 'discard' is not valid for table names")
        effective_words = resolve_effective_words(config.reserved_words)
        if result.lower() in effective_words:
            # Build a single-entry renames dict for dispatch
            renames = {name: result}
            strategy_fn = _STRATEGY_DISPATCH[config.reserved_words.strategy]
            resolved = strategy_fn(renames, config.reserved_words, effective_words)
            result = resolved[name] or result  # None shouldn't happen (discard blocked above)

    return result
