"""Connection declaration models."""

from typing import Literal

from pydantic import Field

from weevr.model.base import FrozenBase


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
