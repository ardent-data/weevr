"""Connection declaration models."""

from typing import Any, Literal

from pydantic import Field

from weevr.model.base import FrozenBase

DEFAULT_CONNECTION = "default"
"""The reserved connection name for the session's attached lakehouse.

Every registry holds it, seeded from the session; a declaration of that name
at any tier replaces the seed. ``table:`` without ``connection:`` means it.
"""


def table_means_default_connection(data: Any) -> Any:
    """Read ``table:`` without ``connection:`` as ``connection: default``.

    A ``mode="before"`` hook for every model with a ``connection`` +
    ``table`` form (Source, Target, Export, ColumnSetSource), so the two
    spellings validate and resolve identically.

    Args:
        data: The model's raw input.

    Returns:
        ``data``, with ``connection: default`` added when it names a table and
        no connection, alias or path; anything else unchanged, so a ``table``
        beside an ``alias`` or ``path`` still fails the model's own rule.
    """
    if (
        isinstance(data, dict)
        and data.get("table") is not None
        and all(data.get(key) is None for key in ("connection", "alias", "path"))
    ):
        return {**data, "connection": DEFAULT_CONNECTION}
    return data


class OneLakeConnection(FrozenBase):
    """A OneLake connection declaration.

    Identifies the Fabric workspace and lakehouse that a source or target
    resolves against at execution time. Each value is a name or a GUID, given
    as a literal or through substitution (``${param.x}``, ``${fabric.*}``,
    ``${param.x:-fallback}``), resolved at the tier that declares the
    connection.
    """

    type: Literal["onelake"] = Field(
        description="Connection type identifier.",
    )
    workspace: str | None = Field(
        default=None,
        description=(
            "Workspace name or GUID. Omitted means the workspace the run's session is in. "
            "Accepts ${param.x}, ${fabric.*} and ${param.x:-fallback}."
        ),
    )
    lakehouse: str = Field(
        description=(
            "Lakehouse name or GUID; a name resolves to its '<name>.Lakehouse' item. "
            "Accepts ${param.x}, ${fabric.*} and ${param.x:-fallback}."
        ),
    )
    default_schema: str | None = Field(
        default=None,
        description="Default schema for tables in this connection.",
    )
