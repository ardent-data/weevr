"""AuditTemplate model for weevr audit column definitions."""

from typing import Annotated, Any, Literal

from pydantic import (
    ConfigDict,
    Discriminator,
    Field,
    GetJsonSchemaHandler,
    Tag,
    model_validator,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema

from weevr.model.base import FrozenBase


class AuditColumn(FrozenBase):
    """An audit column written as a block, to say what an update does to it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    expr: str = Field(description="Spark SQL expression that gives the column's value.")
    on_update: Literal["update", "keep"] = Field(
        default="update",
        description=(
            "What happens to the column when its row is updated. 'update' evaluates the "
            "expression again; 'keep' leaves the stored value, so it holds the first one."
        ),
    )


def _entry_form(value: Any) -> str:
    """Which form an entry has, so that a wrong block isn't also reported as a wrong text."""
    return "block" if isinstance(value, dict | AuditColumn) else "expression"


AuditEntry = Annotated[
    Annotated[str, Tag("expression")] | Annotated[AuditColumn, Tag("block")],
    Discriminator(_entry_form),
]
"""An audit column: its expression, or a block with it."""


class AuditTemplate(FrozenBase):
    """A named set of audit columns applied during data shaping.

    A template is written either nested under ``columns`` or as a flat mapping
    of column names to entries. A mapping with a ``columns`` key is read as
    the nested form, so a flat template cannot define a column named
    ``columns``.

    Attributes:
        columns: Mapping of column names to Spark SQL expressions, or to blocks
            that hold one (:class:`AuditColumn`). Each entry defines a column
            that will be appended to the output dataset.

    Example:
        >>> template = AuditTemplate(
        ...     columns={
        ...         "created_at": "current_timestamp()",
        ...         "created_by": "current_user()",
        ...     }
        ... )
        >>> AuditTemplate.model_validate({"created_at": "current_timestamp()"}).columns
        {'created_at': 'current_timestamp()'}
    """

    columns: dict[str, AuditEntry] = Field(
        description=(
            "Mapping of column names to Spark SQL expressions, or to blocks with 'expr' and"
            " 'on_update'. Each entry defines a column"
            " that will be appended to the output dataset."
        )
    )

    @model_validator(mode="before")
    @classmethod
    def _wrap_flat_columns(cls, data: Any) -> Any:
        """Read a flat column mapping as the nested ``columns`` form."""
        if isinstance(data, dict) and "columns" not in data:
            return {"columns": data}
        return data

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        """Advertise both the nested and the flat form in the JSON schema.

        Serialization schemas keep the nested form only, since dumps always
        emit ``columns``.
        """
        if handler.mode == "serialization":
            return handler(core_schema)
        nested = dict(handler.resolve_ref_schema(handler(core_schema)))
        title = nested.pop("title", None)
        description = nested.pop("description", None)
        entry = nested["properties"]["columns"]["additionalProperties"]
        flat = {"type": "object", "additionalProperties": entry}
        return {"title": title, "description": description, "anyOf": [nested, flat]}
