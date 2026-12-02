"""OneLake path construction — pure string building, Spark-free.

Lives in the core wheel so both the runtime (readers, executor, target
identity) and plan-time analysis (the planner's target/source indexes)
build connection+table locations the same way. Name resolution lives in
:class:`weevr.config.connection_registry.ConnectionRegistry`.
"""

from __future__ import annotations

import re

from weevr.model.connection import OneLakeConnection

_ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"
_LAKEHOUSE_SUFFIX = ".Lakehouse"
_GUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)


def is_guid(value: str) -> bool:
    """Whether ``value`` has the canonical 8-4-4-4-12 hex GUID shape (any case).

    Args:
        value: A workspace or lakehouse value.

    Returns:
        ``True`` for a bare GUID; braces, missing digits or any other text make
        it a name.
    """
    return _GUID.fullmatch(value) is not None


def lakehouse_segment(lakehouse: str) -> str:
    """The lakehouse's path segment in a OneLake URI.

    A GUID is used bare. A name is a lakehouse item's display name, which
    OneLake addresses as ``<name>.Lakehouse``; the suffix is appended unless
    the name already ends with it (in any case). Appending it to a GUID would
    fail on tenants that disable friendly-name support, so GUIDs never get it.

    Args:
        lakehouse: The connection's lakehouse, a name or a GUID.

    Returns:
        The segment to put after the workspace in an ``abfss://`` URI.
    """
    if is_guid(lakehouse) or lakehouse.lower().endswith(_LAKEHOUSE_SUFFIX.lower()):
        return lakehouse
    return f"{lakehouse}{_LAKEHOUSE_SUFFIX}"


def onelake_root(workspace: str, lakehouse: str) -> str:
    """The ``abfss://`` URI of a lakehouse item, from names or GUIDs.

    The one place a OneLake location is built from connection values: the
    workspace passes through (OneLake accepts a name or a GUID there), the
    lakehouse goes through :func:`lakehouse_segment`. Pure string logic; no
    Fabric call resolves either value.

    Args:
        workspace: Workspace name or GUID.
        lakehouse: Lakehouse name or GUID.

    Returns:
        ``abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>``.
    """
    return f"abfss://{workspace}@{_ONELAKE_HOST}/{lakehouse_segment(lakehouse)}"


def build_onelake_path(
    connection: OneLakeConnection,
    schema: str | None,
    table: str,
) -> str:
    """Build an abfss:// path from connection properties.

    Args:
        connection: OneLake connection declaration with workspace and lakehouse
            names or GUIDs (normalized by :func:`onelake_root`).
        schema: Schema name to use. When provided, takes precedence over
            ``connection.default_schema``.
        table: Table name to append to the path.

    Returns:
        A fully-qualified ``abfss://`` URI for the given table.

    Raises:
        ValueError: The connection has no workspace (an unresolved connection
            that omits it).
    """
    if connection.workspace is None:
        raise ValueError(
            "connection has no workspace; resolve it through ConnectionRegistry, "
            "which fills it from the session"
        )
    effective_schema = schema or connection.default_schema
    base = f"{onelake_root(connection.workspace, connection.lakehouse)}/Tables"
    if effective_schema:
        return f"{base}/{effective_schema}/{table}"
    return f"{base}/{table}"
