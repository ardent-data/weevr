"""Config inheritance cascade logic."""

import copy
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from pydantic import BaseModel, TypeAdapter, ValidationError

from weevr.config.audit_templates import AuditTier, merge_tiered_audit_columns
from weevr.config.param_provenance import ParamTier, RegistryDeclaration
from weevr.diagnostics import diagnostic
from weevr.diagnostics.positions import json_pointer
from weevr.errors import InheritanceError
from weevr.model.storage import property_key
from weevr.model.target import Target
from weevr.model.write import WriteConfig

logger = logging.getLogger(__name__)

_BOOL = TypeAdapter(bool)


def cascade_registry[V](
    outer: Mapping[str, V] | None,
    inner: Mapping[str, V] | None,
    resource_type: str,
    outer_level: str,
    inner_level: str,
    *,
    log_shadowing: bool = True,
) -> dict[str, V] | None:
    """Merge a named registry (lookups, column sets, variables) into an inner scope.

    The one cascade rule for registries: inner names win, outer names are
    inherited. Both absent gives ``None``; an absent or empty inner registry
    inherits the outer one. Values are kept, not copied, so an inherited
    entry is the same object at every scope.

    Args:
        outer: The enclosing scope's effective registry.
        inner: The registry the inner scope declares.
        resource_type: What the registry holds, for log messages.
        outer_level: The enclosing scope's level (``"loom"``, ``"weave"``).
        inner_level: The inner scope's level (``"weave"``, ``"thread"``).
        log_shadowing: Log each inner name that shadows an outer one at
            DEBUG.

    Returns:
        The inner scope's effective registry, or ``None`` if neither scope
        declares one.
    """
    if outer is None and inner is None:
        return None
    if not inner:
        return dict(outer) if outer else None
    if not outer:
        return dict(inner)
    if log_shadowing:
        for key in inner:
            if key in outer:
                logger.debug(
                    "Resource '%s' in %s shadows %s-level definition",
                    key,
                    inner_level,
                    outer_level,
                )
    return {**outer, **inner}


_REGISTRY_BLOCKS = ("connections", "audit_templates", "lookups", "column_sets", "variables")
"""The named registries a config scope declares, cascading by name, inner names winning."""

_DEFAULTS_BLOCK = "defaults"
"""The block whose top-level keys cascade whole-value, the nearest tier winning."""

_SINKS_BLOCK = "sinks"
"""The ``telemetry.sinks`` registry, recorded under this name."""

POLICIES_BLOCK = "policies"
"""The ``target`` settings that cascade one by one, recorded as ``<block>.<setting>``."""

_NESTED_BLOCKS: dict[str, tuple[str, ...]] = {_SINKS_BLOCK: ("telemetry", "sinks")}
"""Registries declared below the top level, by recorded name: their path in a scope's dict."""


def layer_declarations(
    outer: Mapping[str, Mapping[str, RegistryDeclaration]] | None,
    tier: ParamTier,
    file: str | None,
    data: Mapping[str, Any],
    at: tuple[str | int, ...] = (),
) -> dict[str, dict[str, RegistryDeclaration]]:
    """One scope's registry and ``defaults:`` declarations over its enclosing scope's.

    Internal to the load, which calls it once per scope before the cascade;
    the result is read through :class:`weevr.config.document.Provenance`.

    Follows the cascade's rules at name level: a registry name the scope
    declares wins over the same name above it (:func:`cascade_registry`,
    and the by-name merge of connections and audit templates in
    :func:`apply_tiers`), and so does a ``defaults:`` key. A key the cascade
    merges across tiers (``target``, ``exports``) names the nearest tier
    that sets it. A thread's own ``defaults:`` is not a cascade tier, so a
    thread adds no ``defaults`` declarations. Telemetry sinks
    (``telemetry.sinks``) are recorded as ``sinks``.

    Args:
        outer: The enclosing scope's declarations; ``None`` at the outermost.
        tier: The scope's kind.
        file: The file the scope is written in.
        data: The scope's config dict, before the cascade.
        at: Where the scope sits in ``file``; empty for a config in its own file.

    Returns:
        The scope's declarations by block (each registry, ``defaults`` and
        ``policies``, every one present), then by name.
    """
    blocks = (*_REGISTRY_BLOCKS, _DEFAULTS_BLOCK, *_NESTED_BLOCKS)
    layered = {block: dict((outer or {}).get(block, {})) for block in blocks}
    for block in blocks:
        if block == _DEFAULTS_BLOCK and tier == "thread":
            continue
        path = _NESTED_BLOCKS.get(block, (block,))
        declared: Any = data
        for key in path:
            declared = declared.get(key) if isinstance(declared, Mapping) else None
        if not isinstance(declared, Mapping):
            continue
        for name in declared:
            layered[block][name] = RegistryDeclaration(tier, file, json_pointer((*at, *path, name)))
    layered[POLICIES_BLOCK] = {
        **(outer or {}).get(POLICIES_BLOCK, {}),
        **_policy_declarations(tier, file, data, at),
    }
    return layered


def _policy_declarations(
    tier: ParamTier, file: str | None, data: Mapping[str, Any], at: tuple[str | int, ...]
) -> dict[str, RegistryDeclaration]:
    """The policy settings one scope makes: a thread's in ``target``, another's in its defaults."""
    path = ("target",) if tier == "thread" else (_DEFAULTS_BLOCK, "target")
    target: Any = data
    for key in path:
        target = target.get(key) if isinstance(target, Mapping) else None
    if not isinstance(target, Mapping):
        return {}
    found = {
        key: RegistryDeclaration(tier, file, json_pointer((*at, *path, key)))
        for key in _TARGET_POLICY_KEYS
        if key in target
    }
    for block in _TARGET_POLICY_BLOCKS:
        settings = target.get(block)
        for name, value in settings.items() if isinstance(settings, Mapping) else ():
            if block == "storage" and value is None:
                continue
            nested = value if (block, name) == ("storage", "properties") else None
            for inner in [(name, each) for each in nested] if nested else [(name,)]:
                pointer = json_pointer((*at, *path, block, *inner))
                found[".".join((block, *map(str, inner)))] = RegistryDeclaration(
                    tier, file, pointer
                )
    return found


def cascade(parent: dict[str, Any], child: dict[str, Any]) -> dict[str, Any]:
    """Merge parent config into child with child values taking precedence.

    Inheritance rules:
    - Scalars (str, int, float, bool, None): child replaces parent
    - Lists: child replaces parent entirely (no merge)
    - Dicts: child replaces parent entirely (no deep merge)
    - Keys in parent not in child: inherited from parent
    - Keys in child not in parent: kept from child
    - Keys prefixed with '_' (internal metadata): preserved from child as-is

    Args:
        parent: Parent config dict
        child: Child config dict

    Returns:
        Merged config dict with child values taking precedence
    """
    result = parent.copy()

    for key, child_value in child.items():
        result[key] = child_value

    return result


@dataclass(frozen=True)
class CascadeTier:
    """What one enclosing config contributes to a thread's cascade.

    Attributes:
        level: The tier's kind (``"project"``, ``"loom"``, ``"weave"``), for
            error messages.
        defaults: Its ``defaults:`` block.
        audit_templates: Its top-level audit template definitions.
        connections: Its top-level connection definitions.
        file: The file the tier was written in, so a problem with a value
            its ``defaults:`` supplied can be reported there; ``None`` when
            unknown.
        at: Where the tier's document sits in ``file`` (an inline weave's
            ``("weaves", 1)``); its ``defaults:`` is at ``at + ("defaults",)``.
    """

    level: str
    defaults: dict[str, Any] | None = None
    audit_templates: dict[str, Any] | None = None
    connections: dict[str, Any] | None = None
    file: str | None = None
    at: tuple[str | int, ...] = ()


def apply_tiers(tiers: Sequence[CascadeTier], thread_config: dict[str, Any]) -> dict[str, Any]:
    """Cascade the enclosing tiers into a thread's config, outermost first.

    ``defaults:`` keys replace whole-value, the nearest tier winning and the
    thread's own keys beating every tier, except for the keys merged by their
    own rule: ``naming`` (the nearest block, into the target), audit columns
    (additive, with the thread's inherit and exclude controls), ``exports``
    (by name) and the target policies (key by key). Connection and audit
    template definitions merge by name, the nearest winning.

    Args:
        tiers: The enclosing tiers, outermost first (project, loom, weave);
            a tier may declare nothing.
        thread_config: The thread's config.

    Returns:
        The cascaded config. It shares no mutable value with the tiers, and
        ``thread_config`` is left as given, so tiers reused across threads
        can't carry one thread's changes into another.

    Raises:
        InheritanceError: If a ``defaults`` block holds a key the cascade
            merges with the wrong shape.
    """
    for tier in tiers:
        check_defaults_shape(tier.defaults, tier.level)
    # The merge helpers place tier values into the result and edit the target in
    # place, so they work on copies. Audit templates are only read (their columns
    # are copied into new dicts), so they need none.
    tiers = [
        replace(
            tier,
            defaults=copy.deepcopy(tier.defaults),
            connections=copy.deepcopy(tier.connections),
        )
        for tier in tiers
    ]
    thread_config = copy.deepcopy(thread_config)
    defaults = [tier.defaults for tier in tiers if tier.defaults]

    result: dict[str, Any] = {}
    for block in defaults:
        result = cascade(result, block)
    result = cascade(result, thread_config) if result else thread_config

    _cascade_naming(defaults, result)
    _cascade_audit(tiers, result)
    _cascade_exports(defaults, result)
    _cascade_connections([tier.connections for tier in tiers], result)
    _cascade_target_policies(defaults, result)
    return result


def check_defaults_shape(defaults: dict[str, Any] | None, scope: str) -> None:
    """Reject ``defaults`` keys the cascade merges but no schema has typed yet.

    ``defaults`` is free-form until the cascade copies it into each thread,
    so a wrong shape here would otherwise surface as a builtin error. A key that
    ``target`` or ``write`` doesn't have might never reach a thread, so it is
    rejected here (``C110``) rather than ignored.

    Raises:
        InheritanceError: Naming the scope and the key.
    """
    if not defaults:
        return

    def fail(key: str, expected: str, value: Any, at: tuple[str | int, ...] = ()) -> None:
        message = f"{scope} defaults.{key} must be {expected}, got {type(value).__name__}"
        raise InheritanceError(
            message,
            config_key=f"defaults.{key}",
            diagnostics=[
                diagnostic(
                    "C102",
                    message,
                    pointer=json_pointer(("defaults", *at)),
                    expected=[expected.removeprefix("a ")],
                    origin=__name__,
                )
            ],
        )

    if "target" in defaults:
        target = defaults["target"]
        if not isinstance(target, dict):
            fail("target", "a mapping", target, ("target",))
        _reject_unknown_keys("target", target, Target, scope)
        columns = target.get("audit_columns")
        if columns is not None and not isinstance(columns, dict):
            fail("target.audit_columns", "a mapping", columns, ("target", "audit_columns"))
        for key in _TARGET_POLICY_BLOCKS:
            block = target.get(key)
            if key == "storage" and block is None:
                continue
            if key in target and not isinstance(block, dict):
                fail(f"target.{key}", "a mapping", block, ("target", key))
        properties = (target.get("storage") or {}).get("properties")
        if properties is not None and not isinstance(properties, dict):
            at = ("target", "storage", "properties")
            fail("target.storage.properties", "a mapping", properties, at)
    write = defaults.get("write")
    if write is not None:
        if not isinstance(write, dict):
            fail("write", "a mapping", write, ("write",))
        _reject_unknown_keys("write", write, WriteConfig, scope)
    if "exports" in defaults:
        exports = defaults["exports"]
        if not isinstance(exports, list):
            fail("exports", "a list", exports, ("exports",))
        for index, export in enumerate(exports):
            if not isinstance(export, dict):
                fail("exports[]", "a mapping", export, ("exports", index))


def _reject_unknown_keys(
    name: str, block: dict[str, Any], model: type[BaseModel], scope: str
) -> None:
    """Raise ``C110`` for each key of ``defaults.<name>`` that its model doesn't have."""
    fields = model.model_fields
    known = {*fields, *(info.alias for info in fields.values() if info.alias)}
    unknown = [key for key in block if key not in known]
    if not unknown:
        return
    found = [
        diagnostic(
            "C110",
            f"{scope} defaults.{name} has no setting '{key}'",
            pointer=json_pointer(("defaults", name, key)),
            origin=__name__,
        )
        for key in unknown
    ]
    raise InheritanceError(
        "; ".join(d.message for d in found),
        config_key=f"defaults.{name}.{unknown[0]}",
        diagnostics=found,
    )


def _cascade_naming(defaults: Sequence[dict[str, Any]], thread_config: dict[str, Any]) -> None:
    """Cascade the nearest tier's ``defaults.naming`` into the thread's target.

    The most specific block wins entirely (no field-by-field merge), and a
    thread whose target sets ``naming`` keeps its own.
    """
    parent_naming = None
    for block in defaults:
        if "naming" in block:
            parent_naming = block["naming"]

    if parent_naming is None:
        return

    target = thread_config.get("target")
    if isinstance(target, dict) and "naming" not in target:
        target["naming"] = parent_naming


def _extract_audit_templates(
    raw: dict[str, Any] | None,
) -> dict[str, dict[str, Any]] | None:
    """Extract and flatten user-defined audit templates into name→columns mapping.

    The raw audit_templates structure at each level is expected to be a dict of
    ``{name: {"columns": {col: entry, ...}}}`` or already ``{name: {col: entry}}``.
    Both forms are supported.

    Args:
        raw: Raw audit_templates dict from a config level, or None.

    Returns:
        Flattened ``{name: {col: entry}}`` dict, or None if input is empty/None.
    """
    if not raw:
        return None
    result: dict[str, dict[str, Any]] = {}
    for name, value in raw.items():
        if isinstance(value, dict) and "columns" in value:
            result[name] = value["columns"]
        elif isinstance(value, dict):
            result[name] = value
    return result or None


def _to_template_refs(val: Any) -> list[str] | None:
    """Normalize a raw audit_template value to a list of names.

    Handles both the string sugar form (``"fabric"``) and the list form
    (``["fabric", "custom"]``).  Returns ``None`` for falsy input.
    """
    if not val:
        return None
    return val if isinstance(val, list) else [val]


def _tier_inline_columns(defaults: dict[str, Any] | None) -> dict[str, Any]:
    """A tier's inline audit columns: ``defaults.target.audit_columns``."""
    if not defaults:
        return {}
    return dict(defaults.get("target", {}).get("audit_columns") or {})


def _cascade_audit(tiers: Sequence[CascadeTier], thread_config: dict[str, Any]) -> None:
    """Cascade audit columns with template resolution, inheritance, and exclusion.

    Reads ``defaults.target.audit_columns`` and ``defaults.target.audit_template``
    at every tier.

    Args:
        tiers: The enclosing tiers, outermost first.
        thread_config: Fully cascaded thread config (mutated in place).
    """
    outer = [
        AuditTier(
            _extract_audit_templates(tier.audit_templates),
            _to_template_refs((tier.defaults or {}).get("target", {}).get("audit_template")),
            _tier_inline_columns(tier.defaults) or None,
        )
        for tier in tiers
    ]
    raw_target = thread_config.get("target")
    target: dict[str, Any] = raw_target if isinstance(raw_target, dict) else {}
    thread = AuditTier(
        _extract_audit_templates(thread_config.get("audit_templates")),
        _to_template_refs(target.get("audit_template")),
        target.get("audit_columns"),
    )

    # Skip entirely if nothing is defined at any level
    if not any(tier.templates or tier.template_refs or tier.inline for tier in (*outer, thread)):
        return

    merged = merge_tiered_audit_columns(
        outer,
        thread,
        thread_inherit=target.get("audit_template_inherit", True),
        thread_exclude=target.get("audit_columns_exclude"),
    )

    # Write result into thread's target block
    if not isinstance(thread_config.get("target"), dict):
        thread_config["target"] = {}

    if merged:
        thread_config["target"]["audit_columns"] = merged
    else:
        thread_config["target"].pop("audit_columns", None)

    # Clean up intermediate keys from the cascaded thread_config
    thread_config.pop("audit_templates", None)

    target = thread_config["target"]
    target.pop("audit_template", None)
    target.pop("audit_template_inherit", None)
    target.pop("audit_columns_exclude", None)


_TARGET_POLICY_KEYS = ("on_warp_violation", "allow_variant")
"""``target`` settings that cascade whole."""

_TARGET_POLICY_BLOCKS = ("drift", "storage")
"""``target`` blocks that cascade setting by setting."""


def _merge_settings(key: str, outer: Any, block: Any) -> Any:
    """One tier's ``target`` block over the enclosing tiers' block of the same name.

    ``storage.properties`` merges by property too, and a null ``storage``, or
    one in it, counts as not set. A block or ``properties`` of another type is left for
    the model to reject.
    """
    if key == "storage" and block is None:
        return outer
    if not isinstance(block, dict):
        return block
    if key == "storage":
        block = {name: value for name, value in block.items() if value is not None}
    if not isinstance(outer, dict):
        return block
    merged = {**outer, **block}
    ours, theirs = block.get("properties"), outer.get("properties")
    if key == "storage" and isinstance(ours, dict) and isinstance(theirs, dict):
        nearer = {property_key(str(name)) for name in ours}
        kept = {k: v for k, v in theirs.items() if property_key(str(k)) not in nearer}
        merged["properties"] = {**kept, **ours}
    return merged


def _cascade_target_policies(
    defaults: Sequence[dict[str, Any]], thread_config: dict[str, Any]
) -> None:
    """Cascade target-boundary policies from each tier's ``defaults.target`` into the thread.

    Handles ``on_warp_violation``, ``allow_variant`` and each setting of the ``drift`` and
    ``storage`` blocks: the nearest tier that sets one wins, and the thread's
    own target beats every tier.

    Args:
        defaults: The enclosing tiers' ``defaults:`` blocks, outermost first.
        thread_config: Fully cascaded thread config (mutated in place).
    """
    effective: dict[str, Any] = {}
    targets = [block.get("target", {}) for block in defaults]
    for target in (*targets, thread_config.get("target") or {}):
        if not isinstance(target, dict):
            continue
        for key in _TARGET_POLICY_KEYS:
            if key in target:
                effective[key] = target[key]
        for key in _TARGET_POLICY_BLOCKS:
            if key in target:
                effective[key] = _merge_settings(key, effective.get(key), target[key])

    if not effective:
        return

    # Write resolved policies into thread's target block
    if not isinstance(thread_config.get("target"), dict):
        thread_config["target"] = {}

    for key, value in effective.items():
        thread_config["target"][key] = value


def _cascade_exports(defaults: Sequence[dict[str, Any]], thread_config: dict[str, Any]) -> None:
    """Cascade exports from each tier's defaults into thread config.

    Like audit columns, exports use additive merge: each level extends the
    export set. Same-named exports at a lower level override the definition
    from a higher level. Exports whose ``enabled`` the model reads as false
    (``false``, ``"no"``, ``0``, ...) are removed from the final list, so a
    name-only override can switch off an inherited export.

    Cascade order: each tier's defaults, outermost first, then the thread.
    """
    merged: dict[str, dict[str, Any]] = {}

    for level in defaults:
        if "exports" in level:
            for export in level["exports"]:
                name = export.get("name")
                if name:
                    merged[name] = export

    # Thread-level exports
    if "exports" in thread_config:
        for export in thread_config["exports"]:
            name = export.get("name")
            if name:
                merged[name] = export

    if not merged:
        return

    # Filter out disabled exports and write the resolved list
    thread_config["exports"] = [e for e in merged.values() if not _export_disabled(e)]


def _export_disabled(export: dict[str, Any]) -> bool:
    """Return whether an export's ``enabled`` value reads as false.

    Uses the same bool coercion as ``Export.enabled``, so the cascade and the
    model agree on string and numeric forms. A value the model can't read as a
    bool counts as enabled here and fails model validation instead.
    """
    try:
        return _BOOL.validate_python(export.get("enabled", True)) is False
    except ValidationError:
        return False


def merge_connections[C](*tiers: Mapping[str, C] | None) -> dict[str, C] | None:
    """Merge connection registries by name, outermost tier first.

    The one precedence rule for connections: a same-named connection at a
    later (nearer) tier replaces the earlier one. Used by the load-time
    cascade and by the engine where a loom or weave reads with its scope's
    connections.

    Args:
        *tiers: Each tier's connections, outermost first (project, loom,
            weave, thread); ``None`` or empty tiers are skipped.

    Returns:
        The merged connections, or ``None`` when no tier declares any.
    """
    merged: dict[str, C] = {}
    for connections in tiers:
        if connections:
            merged.update(connections)
    return merged or None


def _cascade_connections(
    tiers: Sequence[dict[str, Any] | None], thread_config: dict[str, Any]
) -> None:
    """Cascade connections from each tier into thread config.

    Additive merge (:func:`merge_connections`): same-named connections at a
    lower tier override the definition from a higher one (child wins); the
    thread's own are the lowest of all.

    Args:
        tiers: The enclosing tiers' connections, outermost first.
        thread_config: Fully cascaded thread config (mutated in place).
    """
    merged = merge_connections(*tiers, thread_config.get("connections"))
    if merged:
        thread_config["connections"] = merged
