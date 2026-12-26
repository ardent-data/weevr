"""What the docs say a thread inherits, written without the inheritance code.

Rows of ``docs/guides/config-resolution.md`` § Cascade by key ("`defaults:` keys" and the
`connections` registry), with ``docs/guides/exports.md`` and
``docs/guides/audit-templates.md`` for the export and exclusion details. Audit *templates* are
left out: their built-in contents aren't in the docs.

Only what the table documents is compared (:func:`documented`): keys it doesn't mention, the
thread's audit controls once applied, and an empty block versus no block are not part of it.
"""

from __future__ import annotations

import copy
import fnmatch
from collections.abc import Mapping, Sequence
from typing import Any

AUDIT_CONTROLS = ("audit_template_inherit", "audit_columns_exclude")
MERGED = ("naming", "target", "exports", "connections")

Config = dict[str, Any]


def inherit(
    defaults: Sequence[Mapping[str, Any] | None],
    connections: Sequence[Mapping[str, Any] | None],
    thread: Mapping[str, Any],
) -> Config:
    """The thread's effective config; ``defaults`` and ``connections`` run outermost first."""
    blocks = [dict(block) for block in defaults if block]
    out: Config = {}
    # "any other key: Replace: the nearest tier that sets the key supplies the whole value;
    # no deep merge", and "a thread's own keys beat every tier's defaults".
    for block in blocks:
        out.update({k: v for k, v in block.items() if k not in MERGED})
    out.update({k: v for k, v in thread.items() if k not in MERGED})

    own_target = dict(thread.get("target") or {})
    target: Config = {k: v for k, v in own_target.items() if k not in AUDIT_CONTROLS}
    # "other target.* keys: Replace: a thread always has its own target, which replaces the
    # tier's block, so only the keys above reach it."
    tier_targets = [dict(block.get("target") or {}) for block in blocks]

    # "naming: Replace: the nearest tier's block, used only when the thread's target sets no
    # naming. Lands in target.naming."
    tier_naming = [block["naming"] for block in blocks if "naming" in block]
    if "naming" not in target and tier_naming:
        target["naming"] = tier_naming[-1]

    # "target.on_warp_violation, and each target.drift setting: Per-setting merge: the
    # nearest tier that sets it wins; the thread's own target beats every tier."
    violations = [t["on_warp_violation"] for t in tier_targets if "on_warp_violation" in t]
    if "on_warp_violation" not in target and violations:
        target["on_warp_violation"] = violations[-1]
    drift: Config = {}
    for owner in (*tier_targets, own_target):
        drift.update(owner.get("drift") or {})
    if drift:
        target["drift"] = drift

    # "each target.storage setting: Per-setting merge, properties by name: the nearest tier
    # that sets it wins; a null is not set."
    storage: Config = {}
    properties: Config = {}
    for owner in (*tier_targets, own_target):
        settings = {k: v for k, v in (owner.get("storage") or {}).items() if v is not None}
        properties.update(settings.pop("properties", {}))
        storage.update(settings)
    if properties:
        storage["properties"] = properties
    if storage:
        target["storage"] = storage

    # "target.audit_columns: Merge by column name, outermost tier first, then the thread's
    # own; a nearer tier wins a name clash. The thread's audit_template_inherit: false also
    # drops every outer tier's inline columns, and audit_columns_exclude removes matching
    # columns from the result" (names or glob patterns, audit-templates.md § Exclusion).
    columns: Config = {}
    if own_target.get("audit_template_inherit", True) is not False:
        for tier_target in tier_targets:
            columns.update(tier_target.get("audit_columns") or {})
    columns.update(own_target.get("audit_columns") or {})
    exclude = own_target.get("audit_columns_exclude") or []
    columns = {
        name: expr
        for name, expr in columns.items()
        if not any(fnmatch.fnmatchcase(name, pattern) for pattern in exclude)
    }
    if columns:
        target["audit_columns"] = columns
    else:
        target.pop("audit_columns", None)
    out["target"] = target

    # "exports: Merge by export name: a nearer tier's export of the same name replaces the
    # whole entry; one with enabled: false is removed." The thread's own exports are nearest.
    named: dict[str, Config] = {}
    for entries in [*(block.get("exports") or [] for block in blocks), thread.get("exports") or []]:
        for entry in entries:
            named[entry["name"]] = dict(entry)
    kept = [entry for entry in named.values() if entry.get("enabled", True) is not False]
    if kept:
        out["exports"] = kept

    # "connections: Merge by name: the nearest tier's definition wins", the thread nearest.
    merged: Config = {}
    for registry in [*connections, thread.get("connections")]:
        merged.update(registry or {})
    if merged:
        out["connections"] = merged
    return copy.deepcopy(out)


def documented(config: Mapping[str, Any]) -> Config:
    """The parts of a resolved thread the table documents, in a comparable form."""
    out: Config = {k: v for k, v in config.items() if k not in MERGED and v not in ({}, [])}
    target = {
        k: v
        for k, v in dict(config.get("target") or {}).items()
        if k not in AUDIT_CONTROLS and v not in ({}, [])
    }
    out["target"] = target
    exports = {entry["name"]: entry for entry in config.get("exports") or []}
    if exports:
        out["exports"] = exports
    if config.get("connections"):
        out["connections"] = dict(config["connections"])
    return out
