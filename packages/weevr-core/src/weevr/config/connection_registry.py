"""The connection registry: where a connection name resolves to a lakehouse.

A :class:`ConnectionRegistry` holds the connections one scope sees (its own
declarations merged over every enclosing tier's, by the load-time cascade) and
answers two questions: which connection a name means, and which ``abfss://``
location a ``connection`` + ``table`` pair names. It is the only place an
undefined name raises at execution, so every caller reports it the same way.

Spark-free; values are normalized to paths by string logic only
(:mod:`weevr.config.onelake`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from weevr.config.onelake import build_onelake_path, onelake_root
from weevr.diagnostics import diagnostic
from weevr.errors.exceptions import ConfigLocationError
from weevr.model.connection import OneLakeConnection


def _frozen(
    connections: Mapping[str, OneLakeConnection] | None,
) -> Mapping[str, OneLakeConnection]:
    return MappingProxyType(dict(connections or {}))


@dataclass(frozen=True)
class SessionSeed:
    """What the run's session contributes: the workspace and lakehouse it runs in.

    Read once per run by the engine (the attached lakehouse, else the
    ``Context`` arguments); either value may be absent, as in a local session.

    Attributes:
        workspace: The session's workspace name or GUID.
        lakehouse: The session's attached lakehouse name or GUID.
    """

    workspace: str | None = None
    lakehouse: str | None = None


@dataclass(frozen=True, init=False)
class ConnectionRegistry:
    """The connections one scope sees, resolved by name. Immutable.

    Attributes:
        connections: The scope's effective connections by name, read-only.
        seed: The run's session values; ``None`` when the run has none.
    """

    connections: Mapping[str, OneLakeConnection] = field(default_factory=lambda: _frozen(None))
    seed: SessionSeed | None = None

    def __init__(
        self,
        connections: Mapping[str, OneLakeConnection] | None = None,
        seed: SessionSeed | None = None,
    ) -> None:
        """Build a registry over a copy of ``connections``.

        Args:
            connections: The scope's effective connections by name; ``None``
                for a scope that sees none.
            seed: The run's session values, which fill a connection's omitted
                ``workspace``.
        """
        object.__setattr__(self, "connections", _frozen(connections))
        object.__setattr__(self, "seed", seed)

    @property
    def names(self) -> frozenset[str]:
        """The connection names this registry resolves."""
        return frozenset(self.connections)

    def __contains__(self, name: object) -> bool:
        """Whether ``name`` resolves in this registry."""
        return name in self.connections

    def resolve(self, name: str) -> OneLakeConnection:
        """The connection ``name`` means in this scope.

        Args:
            name: A connection name.

        Returns:
            The connection, its ``workspace`` filled from the session when
            the declaration omits it.

        Raises:
            ConfigLocationError: ``name`` is not declared in this scope
                (``R201``; the known names are its ``expected``), or it omits
                ``workspace`` and the run has no session workspace (``R204``).
        """
        connection = self.connections.get(name)
        if connection is None:
            raise ConfigLocationError.from_diagnostic(
                diagnostic(
                    "R201",
                    f"undefined connection '{name}'",
                    expected=sorted(self.connections),
                )
            )
        if connection.workspace is not None:
            return connection
        return connection.model_copy(update={"workspace": self._workspace(name, connection)})

    def root(self, name: str) -> str:
        """The ``abfss://`` URI of connection ``name``'s lakehouse item.

        Args:
            name: A connection name.

        Returns:
            ``abfss://<workspace>@<host>/<lakehouse>``, values normalized.

        Raises:
            ConfigLocationError: As :meth:`resolve` (``R201``, ``R204``).
        """
        connection = self.resolve(name)
        return onelake_root(self._workspace(name, connection), connection.lakehouse)

    def _workspace(self, name: str, connection: OneLakeConnection) -> str:
        """The connection's workspace, or the session's when it omits one (``R204`` if none)."""
        if connection.workspace is not None:
            return connection.workspace
        workspace = self.seed.workspace if self.seed is not None else None
        if workspace is None:
            raise ConfigLocationError.from_diagnostic(
                diagnostic(
                    "R204",
                    f"connection '{name}' omits 'workspace' and the session has no "
                    "workspace to use; set 'workspace:' or run in a Fabric session",
                )
            )
        return workspace

    def location(self, name: str, schema: str | None, table: str | None) -> str:
        """The ``abfss://`` location of ``table`` in connection ``name``.

        Args:
            name: A connection name.
            schema: A schema override; ``None`` uses the connection's
                ``default_schema``.
            table: The table name.

        Returns:
            The table's ``abfss://`` URI.

        Raises:
            ConfigLocationError: ``name`` is undeclared (``R201``), its
                workspace can't be filled (``R204``), or ``table`` is absent
                (``C403``). It is a ``ValueError``; callers add their
                own context (thread, source alias).
        """
        connection = self.resolve(name)
        if table is None:
            raise ConfigLocationError.from_diagnostic(
                diagnostic("C403", f"connection '{name}' requires 'table'")
            )
        return build_onelake_path(connection, schema, table)
