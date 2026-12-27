"""The ``quarantine`` row: one set of rejected rows, as the Run Store's table lists it."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from documents import TEST_PROJECT_ID
from weevr.telemetry.context import Attribution
from weevr.telemetry.quarantine import QuarantineReason, QuarantineRow

COLUMNS = [
    "run_id",
    "audit_run_id",
    "correlation_id",
    "project_id",
    "project_name",
    "node_path",
    "thread",
    "target",
    "kind",
    "rows",
    "reasons",
    "row_schema",
    "path",
    "quarantined_at",
]


def _row(attribution: Attribution | None, **overrides: Any) -> QuarantineRow:
    fields: dict[str, Any] = {
        "audit_run_id": "audit-1",
        "correlation_id": "job-7",
        "project_id": TEST_PROJECT_ID,
        "project_name": "sales",
        "thread": "orders",
        "target": "/lake/Tables/orders",
        "kind": "rule",
        "rows": 2,
        "reasons": [QuarantineReason(name="positive", rows=2, severity="error")],
        "row_schema": '{"type": "struct", "fields": []}',
        "path": "/lake/Files/weevr_sales/quarantine/x",
        "quarantined_at": datetime(2026, 1, 2, tzinfo=UTC),
        **overrides,
    }
    return QuarantineRow.from_rejects(attribution, **fields)


def test_the_columns_are_published_in_order() -> None:
    assert list(QuarantineRow.model_fields) == COLUMNS


def test_every_column_is_nullable() -> None:
    assert all(not f.is_required() for f in QuarantineRow.model_fields.values())


def test_the_run_and_node_come_from_the_attribution() -> None:
    row = _row(Attribution(run_id="r" * 32, node_path="daily/sales/orders"))
    assert (row.run_id, row.node_path) == ("r" * 32, "daily/sales/orders")
    assert (row.audit_run_id, row.correlation_id) == ("audit-1", "job-7")


@pytest.mark.parametrize("attribution", [None, Attribution(node_path="orders")])
def test_without_a_run_the_audit_id_stands_in(attribution: Attribution | None) -> None:
    row = _row(attribution, correlation_id=None)
    assert (row.run_id, row.node_path) == ("audit-1", "orders")
    assert row.correlation_id is None


def test_reasons_are_json_text() -> None:
    row = _row(
        None,
        reasons=[
            QuarantineReason(name="größe", rows=2, severity="warn"),
            QuarantineReason(name="amount", rows=1),
        ],
    )
    assert row.reasons is not None
    assert "größe" in row.reasons
    assert json.loads(row.reasons) == [
        {"name": "größe", "rows": 2, "severity": "warn"},
        {"name": "amount", "rows": 1},
    ]
