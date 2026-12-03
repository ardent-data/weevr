"""The binding-status records validate and plan show for each connection.

Plain data with no dependencies on the config loader, so the resolved
document tree and run results can carry them without importing the code
that builds them (:mod:`weevr.config.connection_bindings`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

BindingKind = Literal["literal", "param", "fabric", "session"]

FIELDS = ("workspace", "lakehouse", "default_schema")
"""The connection fields a binding reports, in display order."""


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
