"""Hydrate resolved config dicts into typed models, including referenced children."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from weevr.config.attribution import attribute_errors
from weevr.config.locations import ConfigLocation
from weevr.config.macros import expand_foreach, reject_foreach_in_with
from weevr.config.validation import (
    split_diagnostics,
    validate_rename_column_sets,
    validate_resolve_lookups,
    validate_source_lookups,
)
from weevr.errors import ConfigError, ModelValidationError
from weevr.model import Loom, Thread, Weave

ChildPreparer = Callable[[dict[str, Any]], None]
"""Hook applied to each child thread dict, and each loom child weave dict, before validation."""

ThreadBinder = Callable[[Thread, str], None]
"""Hook called with each hydrated thread and the file it came from (path or URI)."""

_MODELS: dict[str, type[Thread | Weave | Loom]] = {
    "thread": Thread,
    "weave": Weave,
    "loom": Loom,
}


def _entry_name(entry: Any) -> str:
    """Name a thread or weave entry: its explicit ``name``, else its ``ref``'s stem."""
    if isinstance(entry, dict):
        if entry.get("ref") and not entry.get("name"):
            return Path(entry["ref"]).stem
        return entry.get("name", "") or entry.get("ref", "")
    return str(entry)


def _weave_origin(entry: Any) -> str:
    """Describe where a loom's weave entry comes from, for error messages."""
    if isinstance(entry, dict) and entry.get("ref"):
        return f"'{entry['ref']}'"
    if isinstance(entry, dict) and entry.get("threads") is not None:
        return "an inline weave"
    return f"'{_entry_name(entry)}.weave'"


def check_resolve_lookups(
    thread_dict: dict[str, Any],
    visible: set[str],
    source: ConfigLocation | str,
    name: str,
    warnings: list[str] | None,
    *,
    standalone: bool = False,
) -> None:
    """Check a thread's lookup references against the lookups it can see at run time.

    ``visible`` holds the enclosing weave's and loom's lookup names; the
    thread's own lookups and, for resolve steps, its lookup-bound source
    aliases are added here. ``standalone`` marks a thread loaded from its own
    file: its source lookups may come from a weave or loom it can't see, so
    those warn. See :func:`~weevr.config.validation.validate_source_lookups`.

    Raises:
        ConfigError: For a lookup no scope defines (single mode with
            ``on_failure: warn`` adds a warning to ``warnings`` instead).
    """
    sources = thread_dict.get("sources") or {}
    defined = set(visible) | set(thread_dict.get("lookups") or {})
    available = defined | {
        alias for alias, src in sources.items() if isinstance(src, dict) and src.get("lookup")
    }
    errors, advisories = split_diagnostics(
        validate_source_lookups(thread_dict, available_lookups=defined, standalone=standalone)
        + validate_resolve_lookups(thread_dict, available_lookups=available)
    )
    if errors:
        raise ConfigError("; ".join(errors), file_path=str(source))
    if warnings is not None:
        warnings.extend(f"WARN: thread '{name}': {message}" for message in advisories)


def check_column_set_references(
    thread_dict: dict[str, Any],
    visible: set[str],
    source: ConfigLocation | str,
    name: str,
    warnings: list[str] | None,
    *,
    standalone: bool = False,
) -> None:
    """Check a thread's rename steps against the column sets it can see at run time.

    ``visible`` holds the enclosing weave's and loom's column set names; the
    thread's own are added here. ``standalone`` marks a thread loaded from
    its own file, where a set may come from a weave or loom it can't see, so
    a missing name warns. See
    :func:`~weevr.config.validation.validate_rename_column_sets`.

    Raises:
        ConfigError: For a column set no visible scope defines.
    """
    available = set(visible) | set(thread_dict.get("column_sets") or {})
    errors, advisories = split_diagnostics(
        validate_rename_column_sets(
            thread_dict, available_column_sets=available, standalone=standalone
        )
    )
    if errors:
        raise ConfigError(
            "; ".join(f"thread '{name}': {message}" for message in errors),
            file_path=str(source),
        )
    if warnings is not None:
        warnings.extend(f"WARN: thread '{name}': {message}" for message in advisories)


def quarantine_delete_warnings(thread: Thread, name: str) -> list[str]:
    """Warn when a merge would delete the stored version of a quarantined row.

    A rule with ``severity: error`` takes its failing rows out of the batch, and
    ``write.on_no_match_source`` then acts on their keys as if they had left the
    source. Only a merge applies that setting, and a dimension target always merges.

    Args:
        thread: The hydrated thread, inherited settings included.
        name: The thread's effective name.

    Returns:
        One ``"WARN:"`` prefixed message, or none.
    """
    write = thread.write
    if write is None or write.on_no_match_source == "ignore":
        return []
    if write.mode != "merge" and thread.target.dimension is None:
        return []
    rules = [rule.name for rule in thread.validations or [] if rule.severity == "error"]
    if not rules:
        return []
    action = write.on_no_match_source
    outcome = "deleted" if action == "delete" else "flagged as deleted"
    return [
        f"WARN: thread '{name}': rows that fail validation "
        f"({', '.join(repr(rule) for rule in rules)}) are quarantined, and "
        f"write.on_no_match_source: {action} then treats them as gone from the source, so the "
        f"row already stored for each is {outcome}. To keep stored rows, use severity: fatal "
        f"on those rules, or on_no_match_source: ignore"
    ]


def hydrate_model(
    data: dict[str, Any], config_type: str, source: ConfigLocation | str
) -> Thread | Weave | Loom:
    """Validate a resolved config dict into its typed model.

    Args:
        data: Fully resolved config dict.
        config_type: ``'thread'``, ``'weave'``, or ``'loom'``.
        source: The file the config came from, named on failure.

    Returns:
        The hydrated model.

    Raises:
        ModelValidationError: If the dict fails model validation.
    """
    try:
        return _MODELS[config_type].model_validate(data)
    except ValidationError as exc:
        raise ModelValidationError(
            f"Model hydration failed for {config_type}: {exc}",
            cause=exc,
            file_path=str(source),
        ) from exc


def hydrate_threads(
    entries: list[Any],
    resolved: list[dict[str, Any]],
    source: ConfigLocation | str,
    prepare: ChildPreparer | None = None,
    visible_lookups: set[str] | None = None,
    warnings: list[str] | None = None,
    bind: ThreadBinder | None = None,
    visible_column_sets: set[str] | None = None,
) -> dict[str, Thread]:
    """Hydrate a weave's resolved threads into a name-to-Thread mapping.

    Threads loaded from their own file are attributed to that file; inline
    threads are attributed to ``source``, the enclosing file. ``foreach``
    blocks in each thread's steps are expanded before validation.

    Args:
        entries: The weave's ``threads`` entries, aligned with ``resolved``.
        resolved: Resolved thread dicts from reference resolution.
        source: The weave's file.
        prepare: Optional hook applied to each thread dict before validation.
        visible_lookups: Lookup names the enclosing weave and loom define;
            each thread's resolve steps are checked against them.
        warnings: Collects load warnings from those checks.
        bind: Optional hook called with each hydrated thread and its file.
        visible_column_sets: Column set names the enclosing weave and loom
            define; each thread's rename steps are checked against them.

    Returns:
        Hydrated threads keyed by effective name (``as`` > name > stem).

    Raises:
        ConfigError: If a resolve step names a lookup, or a rename step a
            column set, that no scope defines.
        ModelValidationError: If a thread fails model validation.
    """
    result: dict[str, Thread] = {}
    for entry, thread_dict in zip(entries, resolved, strict=True):
        # Pop stashed entry-level fields before model validation.
        # _entry_params was already consumed by the resolver during
        # two-phase param resolution; popped here for model cleanliness.
        entry_as = thread_dict.pop("_entry_as", None)
        thread_dict.pop("_entry_params", None)
        thread_source = thread_dict.pop("_source_path", None) or str(source)

        # Effective name: as > name > stem
        effective_name = entry_as or _entry_name(entry)

        if not thread_dict.get("name") or entry_as:
            thread_dict["name"] = effective_name

        # Set template_ref for telemetry provenance
        ref = entry.get("ref") if isinstance(entry, dict) else None
        if ref:
            thread_dict["template_ref"] = ref

        # Expand foreach macros, as a directly loaded thread does at step 8b.
        steps = thread_dict.get("steps")
        with attribute_errors(thread_source):
            reject_foreach_in_with(thread_dict)
            if isinstance(steps, list):
                thread_dict["steps"] = expand_foreach(steps)

        check_resolve_lookups(
            thread_dict, visible_lookups or set(), thread_source, effective_name, warnings
        )
        check_column_set_references(
            thread_dict, visible_column_sets or set(), thread_source, effective_name, warnings
        )

        if prepare is not None:
            prepare(thread_dict)

        try:
            thread = Thread.model_validate(thread_dict)
        except ValidationError as exc:
            raise ModelValidationError(
                f"Thread hydration failed for '{effective_name}': {exc}",
                cause=exc,
                file_path=thread_source,
            ) from exc
        if bind is not None:
            bind(thread, thread_source)
        if warnings is not None:
            warnings.extend(quarantine_delete_warnings(thread, effective_name))
        result[effective_name] = thread
    return result


def hydrate_children(
    config_type: str,
    resolved: dict[str, Any],
    source: ConfigLocation | str,
    name: str,
    prepare: ChildPreparer | None = None,
    warnings: list[str] | None = None,
    bind: ThreadBinder | None = None,
) -> tuple[dict[str, Weave], dict[str, dict[str, Thread]]]:
    """Hydrate the weaves and threads a weave or loom pulls in.

    Consumes the private keys reference resolution stashed on the child
    dicts, so call it after hydrating the top-level model.

    Args:
        config_type: Type of the top-level config.
        resolved: The top-level config after reference resolution and the
            inheritance cascade.
        source: The top-level config's file.
        name: The top-level config's name, used as the weave key for a weave.
        prepare: Optional hook applied to each child thread dict, and to each
            child weave dict of a loom, before validation.
        warnings: Collects load warnings from the children's checks.
        bind: Optional hook called with each hydrated thread and its file.

    Returns:
        ``(weaves, threads)``: hydrated weaves by name (looms only), and each
        weave's hydrated threads by weave name. Both are empty for a thread.

    Raises:
        ConfigError: If two weave entries in a loom resolve to the same name,
            or a child thread's resolve step names a lookup, or its rename
            step a column set, that no scope defines.
        ModelValidationError: If any child fails model validation. The error
            names the child's own file, or the enclosing file for inline
            definitions.
    """
    weaves: dict[str, Weave] = {}
    threads: dict[str, dict[str, Thread]] = {}

    if config_type == "weave":
        threads[name] = hydrate_threads(
            resolved.get("threads", []),
            resolved.get("_resolved_threads", []),
            source,
            prepare,
            visible_lookups=set(resolved.get("lookups") or {}),
            warnings=warnings,
            bind=bind,
            visible_column_sets=set(resolved.get("column_sets") or {}),
        )

    elif config_type == "loom":
        # Weaves are keyed by name from here on (planner, runner, results),
        # so a second entry with the same name would silently replace the first.
        defined_by: dict[str, str] = {}
        for weave_entry, weave_dict in zip(
            resolved.get("weaves", []),
            resolved.get("_resolved_weaves", []),
            strict=True,
        ):
            weave_name = _entry_name(weave_entry)
            origin = _weave_origin(weave_entry)
            if weave_name in defined_by:
                raise ConfigError(
                    f"Duplicate weave name '{weave_name}' in loom: {defined_by[weave_name]} "
                    f"and {origin}. Give one entry a unique 'name:'."
                )
            defined_by[weave_name] = origin

            if not weave_dict.get("name"):
                weave_dict["name"] = weave_name
            # Inline weaves have no file of their own; they live in the loom.
            weave_source = weave_dict.pop("_source_path", None) or str(source)
            if prepare is not None:
                prepare(weave_dict)
            weave_model = hydrate_model(weave_dict, "weave", weave_source)
            if not isinstance(weave_model, Weave):  # pragma: no cover
                continue
            weaves[weave_name] = weave_model

            threads[weave_name] = hydrate_threads(
                weave_dict.get("threads", []),
                weave_dict.get("_resolved_threads", []),
                weave_source,
                prepare,
                visible_lookups=set(resolved.get("lookups") or {})
                | set(weave_dict.get("lookups") or {}),
                warnings=warnings,
                bind=bind,
                visible_column_sets=set(resolved.get("column_sets") or {})
                | set(weave_dict.get("column_sets") or {}),
            )

    return weaves, threads
