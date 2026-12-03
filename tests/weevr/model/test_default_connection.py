"""``table:`` without ``connection:`` means the reserved ``default`` connection."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from weevr.model.column_set import ColumnSetSource
from weevr.model.connection import DEFAULT_CONNECTION
from weevr.model.export import Export
from weevr.model.source import Source
from weevr.model.target import Target


def test_reserved_name() -> None:
    assert DEFAULT_CONNECTION == "default"


@pytest.mark.parametrize(
    ("model", "body"),
    [
        (Source, {"table": "orders"}),
        (Source, {"type": "delta", "table": "orders", "schema": "raw"}),
        (Target, {"table": "orders"}),
        (Export, {"name": "e", "type": "delta", "table": "orders"}),
        (ColumnSetSource, {"type": "delta", "table": "renames"}),
    ],
)
def test_table_alone_means_default(model: type, body: dict) -> None:
    assert model.model_validate(body).connection == "default"


@pytest.mark.parametrize(
    ("model", "body"),
    [
        (Source, {"connection": "default", "table": "orders"}),
        (Target, {"connection": "default", "table": "orders"}),
    ],
)
def test_explicit_default_is_the_same(model: type, body: dict) -> None:
    implicit = {k: v for k, v in body.items() if k != "connection"}
    assert model.model_validate(body) == model.model_validate(implicit)


def test_named_connection_untouched() -> None:
    assert Source.model_validate({"connection": "lake", "table": "t"}).connection == "lake"


def test_alias_and_path_forms_get_no_connection() -> None:
    assert Source.model_validate({"type": "delta", "alias": "ref.t"}).connection is None
    assert Target.model_validate({"path": "Tables/t"}).connection is None


def test_table_with_alias_is_still_rejected() -> None:
    with pytest.raises(ValidationError):
        Source.model_validate({"type": "delta", "alias": "ref.t", "table": "t"})


def test_table_with_a_file_type_is_still_rejected() -> None:
    with pytest.raises(ValidationError):
        Source.model_validate({"type": "csv", "path": "x.csv", "table": "t"})
