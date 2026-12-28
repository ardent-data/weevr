"""A merge that deletes unmatched rows also deletes the stored version of a quarantined row."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from weevr.config import load_resolved

MakeProject = Callable[..., Path]

MERGE = {"mode": "merge", "match_keys": ["id"]}
DELETES: dict[str, dict[str, Any]] = {
    "delete": {"on_no_match_source": "delete"},
    "soft_delete": {"on_no_match_source": "soft_delete", "soft_delete_column": "gone"},
}
RULE = {"name": "positive", "rule": "v > 0"}
DIMENSION = {"business_key": ["id"], "surrogate_key": {"name": "sk", "columns": ["id"]}}


def _thread(**extra: Any) -> dict[str, Any]:
    return {
        "config_version": "1.0",
        "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
        "target": {"alias": "gold.orders"},
        **extra,
    }


def _warnings(tmp_path: Path, **extra: Any) -> list[str]:
    path = tmp_path / "orders.thread"
    path.write_text(json.dumps(_thread(**extra)))
    return list(load_resolved(path).warnings)


@pytest.mark.parametrize("action", list(DELETES))
@pytest.mark.parametrize("severity", [{}, {"severity": "error"}], ids=["default", "error"])
def test_a_quarantine_rule_on_a_deleting_merge_warns(
    tmp_path: Path, action: str, severity: dict[str, str]
) -> None:
    [warning] = _warnings(
        tmp_path, validations=[{**RULE, **severity}], write={**MERGE, **DELETES[action]}
    )
    assert warning.startswith("WARN: thread 'orders': ")
    assert "'positive'" in warning
    assert f"write.on_no_match_source: {action}" in warning
    assert "severity: fatal" in warning
    assert "on_no_match_source: ignore" in warning


def test_the_warning_says_what_happens_to_the_stored_row(tmp_path: Path) -> None:
    [deleted] = _warnings(tmp_path, validations=[RULE], write={**MERGE, **DELETES["delete"]})
    [flagged] = _warnings(tmp_path, validations=[RULE], write={**MERGE, **DELETES["soft_delete"]})
    assert "is deleted" in deleted
    assert "is flagged as deleted" in flagged


def test_one_warning_names_every_rule_that_quarantines(tmp_path: Path) -> None:
    rules = [RULE, {**RULE, "name": "known"}, {**RULE, "name": "recent", "severity": "warn"}]
    [warning] = _warnings(tmp_path, validations=rules, write={**MERGE, **DELETES["delete"]})
    assert "'positive', 'known'" in warning
    assert "recent" not in warning


@pytest.mark.parametrize("track_history", [False, True])
def test_a_dimension_merges_without_a_write_mode(tmp_path: Path, track_history: bool) -> None:
    target = {"alias": "gold.d", "dimension": {**DIMENSION, "track_history": track_history}}
    assert len(_warnings(tmp_path, target=target, validations=[RULE], write=DELETES["delete"])) == 1


@pytest.mark.parametrize(
    "extra",
    [
        {
            "validations": [{**RULE, "severity": s} for s in ("info", "warn", "fatal")],
            "write": {**MERGE, **DELETES["delete"]},
        },
        {"validations": [RULE], "write": {**MERGE, "on_no_match_source": "ignore"}},
        {"validations": [RULE], "write": MERGE},
        {"validations": [RULE]},
        {"validations": [RULE], "write": {"mode": "append", **DELETES["delete"]}},
        {"validations": [RULE], "write": DELETES["delete"]},
        {"write": {**MERGE, **DELETES["delete"]}},
    ],
    ids=["other-severities", "ignore", "unset", "no-write", "append", "overwrite", "no-rules"],
)
def test_a_thread_that_loses_no_rows_does_not_warn(tmp_path: Path, extra: dict[str, Any]) -> None:
    assert _warnings(tmp_path, **extra) == []


@pytest.mark.parametrize("config", ["w.weave", "l.loom"])
@pytest.mark.parametrize("level", ["thread", "weave", "loom"])
def test_inherited_settings_count(make_project: MakeProject, config: str, level: str) -> None:
    if level == "loom" and config == "w.weave":
        pytest.skip("a weave loaded on its own has no loom defaults")
    settings = {"validations": [RULE], "write": {**MERGE, **DELETES["delete"]}}
    defaults = {"defaults": settings}
    project = make_project(
        _thread(**(settings if level == "thread" else {})),
        weave=defaults if level == "weave" else None,
        loom=defaults if level == "loom" else None,
    )
    [warning] = load_resolved(project / config, project_root=project).warnings
    assert warning.startswith("WARN: thread 'fact': ")


def test_an_aliased_thread_is_named_by_its_alias(make_project: MakeProject) -> None:
    project = make_project(
        _thread(validations=[RULE], write={**MERGE, **DELETES["delete"]}),
        weave={"threads": [{"ref": "fact.thread", "as": name} for name in ("east", "west")]},
    )
    warnings = load_resolved(project / "w.weave", project_root=project).warnings
    assert [w.split(":")[1] for w in warnings] == [" thread 'east'", " thread 'west'"]
