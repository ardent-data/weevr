"""The telemetry migration table maps every v1 public field.

``v1_public_fields.json`` is the frozen inventory of the v1 telemetry and result
fields, recorded before the reshape. Every (class, field) pair in it must have a
row in ``docs/reference/telemetry-migration.md`` with a non-empty v2 home.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

HERE = Path(__file__).parent
INVENTORY = HERE / "v1_public_fields.json"
DOC = HERE.parents[2] / "docs" / "reference" / "telemetry-migration.md"
HEADER = ("v1 class", "v1 field", "v2 home")


def _cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def _plain(cell: str) -> str:
    return re.sub(r"[`*]", "", cell).strip()


def _table_rows(text: str) -> dict[tuple[str, str], str]:
    """Return ``(class, field) -> v2 home`` from the doc's field-mapping table(s)."""
    rows: dict[tuple[str, str], str] = {}
    in_table = False
    for line in text.splitlines():
        if not line.lstrip().startswith("|"):
            in_table = False
            continue
        cells = _cells(line)
        if tuple(_plain(c).lower() for c in cells[:3]) == HEADER:
            in_table = True
            continue
        if not in_table or set("".join(cells)) <= set("-: "):
            continue
        rows[(_plain(cells[0]), _plain(cells[1]))] = cells[2].strip()
    return rows


def _inventory_pairs() -> list[tuple[str, str]]:
    inventory = json.loads(INVENTORY.read_text(encoding="utf-8"))
    return [(cls, field) for cls, entry in inventory.items() for field in entry["fields"]]


def test_inventory_is_populated() -> None:
    """Guard against the inventory being emptied, which would make the check vacuous."""
    pairs = _inventory_pairs()
    assert len(pairs) > 100
    assert ("ThreadTelemetry", "rows_read") in pairs


@pytest.mark.parametrize(("cls", "field"), _inventory_pairs())
def test_every_inventory_field_is_mapped(cls: str, field: str) -> None:
    rows = _table_rows(DOC.read_text(encoding="utf-8"))
    assert (cls, field) in rows, f"{cls}.{field} missing from {DOC.name}"
    assert rows[(cls, field)], f"{cls}.{field} has an empty v2 home"


def test_parser_reads_a_table() -> None:
    text = (
        "| v1 class | v1 field | v2 home |\n|---|---|---|\n"
        "| `ThreadTelemetry` | `rows_read` | `ThreadNode.rows_read` |\n\nprose | not a row\n"
    )
    assert _table_rows(text) == {("ThreadTelemetry", "rows_read"): "`ThreadNode.rows_read`"}
