"""Where each connection a run uses gets its values: its binding status.

For every connection a loaded config references, a :class:`ConnectionBinding`
names the tier and file that declare it and, per field, how the value is
bound: a literal, a param (``${param.x}``, naming it and the param's value
source), the Fabric context (``${fabric.*}``), or the session (an omitted
``workspace``, or the seeded ``default`` entry). Read at load, without Spark,
from the connection as written; validate and plan show it.

Values shown are workspace and lakehouse identifiers, never param values of
any other kind.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any, Literal

from weevr.config.connection_references import connection_references
from weevr.config.connection_registry import SessionSeed
from weevr.config.document import ResolvedDocument
from weevr.model.connection import DEFAULT_CONNECTION, OneLakeConnection

BindingKind = Literal["literal", "param", "fabric", "session"]

FIELDS = ("workspace", "lakehouse", "default_schema")
"""The connection fields a binding reports, in display order."""

_PARAM = re.compile(r"\$\{param\.([^}:]+)(:-[^}]*)?\}")
_FABRIC = re.compile(r"\$\{fabric\.[^}]+\}")


@dataclass(frozen=True)
class FieldBinding:
    """How one connection field gets its value.

    Attributes:
        kind: ``literal``, ``param``, ``fabric`` or ``session``.
        params: For ``param``: the params the value reads, each with its value
            source in parentheses when known (``sales_ws (runtime)``).
        value: The resolved value, ``None`` when it comes from a session the
            load has not seen.
    """

    kind: BindingKind
    params: tuple[str, ...] = ()
    value: str | None = None


@dataclass(frozen=True)
class ConnectionBinding:
    """Where a connection a run uses is declared and how each field is bound.

    Attributes:
        name: The connection name.
        tier: The declaring tier (``project``, ``loom``, ``weave``, ``thread``),
            or ``session`` for a ``default`` no tier declares.
        file: The declaring file; ``None`` for the session.
        fields: By field name (:data:`FIELDS`), the field's binding; a field
            the connection leaves unset and the session doesn't fill is absent.
    """

    name: str
    tier: str
    file: str | None
    fields: Mapping[str, FieldBinding]

    def __post_init__(self) -> None:
        """Freeze ``fields``."""
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))


def field_binding(
    authored: Any, resolved: str | None, param_sources: Mapping[str, str] | None = None
) -> FieldBinding:
    """Classify one field from its value as written and as resolved.

    Args:
        authored: The value as written; ``None`` when the field is omitted.
        resolved: The value after substitution.
        param_sources: By param name, its value source in the declaring scope
            (``runtime``, ``pin``, ``inherited``, ``default``, ``fallback``).

    Returns:
        The field's binding.
    """
    if authored is None:
        return FieldBinding("session", value=resolved)
    text = str(authored)
    names = [match.group(1) for match in _PARAM.finditer(text)]
    if names:
        sources = param_sources or {}
        labelled = tuple(f"{n} ({sources[n]})" if n in sources else n for n in names)
        return FieldBinding("param", labelled, resolved)
    if _FABRIC.search(text):
        return FieldBinding("fabric", value=resolved)
    return FieldBinding("literal", value=resolved)


def declared_binding(
    name: str,
    tier: str,
    file: str | None,
    authored: Mapping[str, Any],
    resolved: OneLakeConnection,
    param_sources: Mapping[str, str] | None = None,
) -> ConnectionBinding:
    """The binding of a connection a tier declares.

    Args:
        name: The connection name.
        tier: The declaring tier.
        file: The declaring file.
        authored: The connection body as written.
        resolved: The connection after substitution.
        param_sources: The declaring scope's param value sources.

    Returns:
        The binding; ``workspace`` is ``session`` when the body omits it, and
        ``default_schema`` is absent when unset.
    """
    fields = {
        field: field_binding(authored.get(field), getattr(resolved, field), param_sources)
        for field in FIELDS
        if field != "default_schema" or authored.get(field) is not None
    }
    return ConnectionBinding(name, tier, file, fields)


def seeded_default_binding() -> ConnectionBinding:
    """The binding of a ``default`` no tier declares: every value from the session."""
    session = FieldBinding("session")
    return ConnectionBinding(
        DEFAULT_CONNECTION, "session", None, {"workspace": session, "lakehouse": session}
    )


def with_seed(
    bindings: tuple[ConnectionBinding, ...], seed: SessionSeed | None
) -> tuple[ConnectionBinding, ...]:
    """Fill each session-bound field's value from the run's session.

    Args:
        bindings: Bindings read at load.
        seed: The run's session values; ``None`` leaves them unfilled.

    Returns:
        The bindings with session values shown where the session has them.
    """
    if seed is None:
        return bindings
    filled: list[ConnectionBinding] = []
    for binding in bindings:
        fields = dict(binding.fields)
        for field, value in (("workspace", seed.workspace), ("lakehouse", seed.lakehouse)):
            current = fields.get(field)
            if current is not None and current.kind == "session" and current.value is None:
                fields[field] = replace(current, value=value)
        filled.append(replace(binding, fields=fields))
    return tuple(filled)


def describe(binding: ConnectionBinding) -> str:
    """One line describing a binding, for text summaries and plan output.

    Args:
        binding: The binding.

    Returns:
        E.g. ``"lake (project, weevr.yaml): workspace=param sales_ws (runtime)
        -> Contoso, lakehouse=literal SalesLake"``.
    """
    where = binding.tier if binding.file is None else f"{binding.tier}, {binding.file}"
    parts = []
    for field, bound in binding.fields.items():
        label = bound.kind if not bound.params else f"{bound.kind} {', '.join(bound.params)}"
        value = bound.value if bound.value is not None else "(from the session)"
        parts.append(f"{field}={label} -> {value}")
    return f"{binding.name} ({where}): " + ", ".join(parts)


_TIER_ORDER = {"project": 0, "loom": 1, "weave": 2, "thread": 3, "session": 4}

AuthoredIndex = Mapping[tuple[str | None, str], Mapping[str, Any]]
"""Connection bodies as written, by the ``(file, pointer)`` of their declaration."""


def _nodes(document: ResolvedDocument) -> list[ResolvedDocument]:
    """The tree's nodes, root first, depth first."""
    found = [document]
    for child in document.children.values():
        found.extend(_nodes(child))
    return found


def _resolved_at(
    document: ResolvedDocument, node: ResolvedDocument, tier: str, name: str
) -> OneLakeConnection | None:
    """The resolved connection a declaration at ``tier`` gives, read where it lives."""
    if tier == "project":
        return (document.project_connections or {}).get(name)
    if tier != node.kind:
        return None  # declared at an enclosing tier: read when its node is visited
    return (node.model.connections or {}).get(name)


def connection_bindings(
    document: ResolvedDocument, authored: AuthoredIndex
) -> tuple[ConnectionBinding, ...]:
    """The binding of every connection the loaded config references.

    Args:
        document: The loaded config tree.
        authored: Each declaring scope's connection bodies as written.

    Returns:
        One binding per declaration a reference resolves to (shadowed
        declarations a run never reads are left out), plus the session's
        ``default`` when a reference uses it and no tier declares it; ordered
        by tier (project first), then name.
    """
    referenced = {ref.name for ref in connection_references(document)}
    seen: dict[tuple[str | None, str], ConnectionBinding] = {}
    for node in _nodes(document):
        sources = {name: record.source for name, record in node.provenance.params.items()}
        for name, decl in node.provenance.connections.items():
            key = (decl.file, decl.pointer)
            if name not in referenced or key in seen:
                continue
            resolved = _resolved_at(document, node, decl.tier, name)
            if resolved is None:
                continue
            body = authored.get(key) or resolved.model_dump(exclude_none=True)
            seen[key] = declared_binding(name, decl.tier, decl.file, body, resolved, sources)
    bindings = list(seen.values())
    if DEFAULT_CONNECTION in referenced and all(b.name != DEFAULT_CONNECTION for b in bindings):
        bindings.append(seeded_default_binding())
    return tuple(sorted(bindings, key=lambda b: (_TIER_ORDER.get(b.tier, 9), b.name)))
