"""Merge-only ``write:`` settings need ``mode: merge``; elsewhere they would be ignored."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure, with_code
from weevr.config import load_config
from weevr.config.validation import (
    merge_setting_diagnostics,
    merge_setting_thread_diagnostics,
    rejected_row_diagnostics,
)
from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError
from weevr.model.thread import Thread

SETTINGS: dict[str, Any] = {
    "match_keys": ["id"],
    "on_match": "ignore",
    "on_no_match_target": "ignore",
    "on_no_match_source": "ignore",
    "soft_delete_column": "is_deleted",
    "soft_delete_value": True,
    "soft_delete_active_value": False,
}
UPDATE_SETTINGS: dict[str, Any] = {"update_when": "always", "update_rules": {"never": ["v"]}}
MERGE = {"mode": "merge", "match_keys": ["id"]}
DIMENSION = {"business_key": ["id"], "surrogate_key": {"name": "sk", "columns": ["id"]}}


def _line_of(path: Path, text: str) -> int:
    lines = path.read_text().splitlines()
    return next(number for number, line in enumerate(lines, start=1) if text in line)


@pytest.mark.parametrize("mode", [None, "overwrite", "append"])
@pytest.mark.parametrize("setting", [*SETTINGS, *UPDATE_SETTINGS])
def test_each_setting_is_rejected_outside_merge_mode(setting: str, mode: str | None) -> None:
    write = {setting: (SETTINGS | UPDATE_SETTINGS)[setting], **({"mode": mode} if mode else {})}
    [found] = merge_setting_diagnostics({"write": write})
    assert (found.code, found.resolved_path) == ("C404", f"/write/{setting}")
    assert found.expected == ("mode: merge",)


def test_a_null_setting_counts_as_set() -> None:
    [found] = merge_setting_diagnostics({"write": {"mode": "append", "match_keys": None}})
    assert found.resolved_path == "/write/match_keys"


def test_a_default_mode_is_reported_as_one_the_author_did_not_set() -> None:
    [unset] = merge_setting_diagnostics({"write": {"match_keys": ["id"]}})
    [set_] = merge_setting_diagnostics({"write": {"mode": "overwrite", "match_keys": ["id"]}})
    assert "mode is not set" in unset.message
    assert "mode is not set" not in set_.message


@pytest.mark.parametrize(
    "config",
    [
        {"write": {"mode": "merge", **SETTINGS}},
        {"write": {**MERGE, **UPDATE_SETTINGS}},
        {"write": {"mode": "append"}},
        {"write": None},
        {},
        {"target": {"dimension": DIMENSION}, "write": {"on_no_match_source": "hard_delete"}},
    ],
    ids=["merge", "updates", "no-settings", "null-write", "no-write", "dimension"],
)
def test_configs_that_use_every_setting_they_have_pass(config: dict[str, Any]) -> None:
    assert merge_setting_diagnostics(config) == []


@pytest.mark.parametrize("setting", list(UPDATE_SETTINGS))
def test_a_setting_about_updates_needs_a_merge_that_updates(setting: str) -> None:
    write = {**MERGE, "on_match": "ignore", setting: UPDATE_SETTINGS[setting]}
    [found] = merge_setting_diagnostics({"write": write})
    assert (found.code, found.resolved_path) == ("C404", f"/write/{setting}")
    assert found.expected == ("on_match: update",)


def test_a_hash_has_to_be_declared_to_decide() -> None:
    write = {**MERGE, "update_when": "hash_differs"}
    [found] = merge_setting_diagnostics({"write": write})
    assert (found.code, found.resolved_path) == ("C403", "/write/update_when")
    assert found.expected == ("keys.change_detection",)
    keys = {"change_detection": {"name": "h", "columns": ["v"]}}
    assert merge_setting_diagnostics({"write": write, "keys": keys}) == []


@pytest.mark.parametrize("setting", list(UPDATE_SETTINGS))
def test_a_dimension_thread_built_in_code_takes_no_update_setting(setting: str) -> None:
    config = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"s": {"type": "delta", "alias": "a.b"}},
        "target": {"alias": "a.c", "dimension": DIMENSION},
        "write": {setting: UPDATE_SETTINGS[setting]},
    }
    [found] = merge_setting_thread_diagnostics(Thread.model_validate(config))
    assert (found.code, found.resolved_path) == ("C485", f"/write/{setting}")


def test_a_thread_built_in_code_needs_the_hash_too() -> None:
    config = {
        "name": "t",
        "config_version": "2.0",
        "sources": {"s": {"type": "delta", "alias": "a.b"}},
        "target": {"alias": "a.c"},
        "write": {**MERGE, "update_when": "hash_differs"},
    }
    [found] = merge_setting_thread_diagnostics(Thread.model_validate(config))
    assert found.code == "C403"
    keys = {"change_detection": {"name": "h", "columns": ["v"]}}
    assert merge_setting_thread_diagnostics(Thread.model_validate({**config, "keys": keys})) == []


@pytest.mark.parametrize("column", ["ID", "is_deleted", "created_at", "h"])
def test_a_column_that_weevr_decides_takes_no_rule(column: str) -> None:
    config = {
        "write": {
            **MERGE,
            "soft_delete_column": "is_deleted",
            "update_rules": {"never": ["v", column], "ignore_nulls": "*"},
        },
        "target": {"audit_columns": {"created_at": "now()"}},
        "keys": {"change_detection": {"name": "h", "columns": ["v"]}},
    }
    [found] = merge_setting_diagnostics(config)
    assert (found.code, found.resolved_path) == ("C402", "/write/update_rules/never/1")


def test_a_rule_error_is_reported_at_its_line(tmp_path: Path) -> None:
    write = {**MERGE, "update_rules": {"never": ["v"], "max": ["id"]}}
    write_project(tmp_path)
    thread = write_named(tmp_path, "a.thread", thread_body("out.a", write=write))
    [found] = with_code(load_failure(thread).diagnostics, "C402")
    assert found.pointer == "/write/update_rules/max/0"
    assert found.line == _line_of(thread, "max:") + 1


def test_every_misplaced_setting_is_reported_at_its_line(tmp_path: Path) -> None:
    write_project(tmp_path)
    thread = write_named(
        tmp_path,
        "a.thread",
        thread_body("out.a", write={"match_keys": ["id"], "on_match": "update"}),
    )
    found = with_code(load_failure(thread).diagnostics, "C404")
    assert {(d.file, d.pointer, d.line) for d in found} == {
        (str(thread), "/write/match_keys", _line_of(thread, "match_keys:")),
        (str(thread), "/write/on_match", _line_of(thread, "on_match:")),
    }


@pytest.mark.parametrize("tier", ["project", "loom", "weave"])
def test_an_inherited_setting_is_reported_where_it_was_declared(tmp_path: Path, tier: str) -> None:
    defaults: dict[str, Any] = {"defaults": {"write": {"match_keys": ["id"]}}}

    def declared(name: str) -> dict[str, Any]:
        return defaults if tier == name else {}

    write_project(tmp_path, **declared("project"))
    body = thread_body("out.a")
    body.pop("name", None)  # named by its file
    write_named(tmp_path, "a.thread", body)
    weave_file = write_named(
        tmp_path, "w.weave", weave_body([{"ref": "a.thread"}], **declared("weave"))
    )
    loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}], **declared("loom")))
    declared_in = {"project": tmp_path / "weevr.yaml", "loom": loom, "weave": weave_file}[tier]

    [found] = with_code(load_failure(loom).diagnostics, "C404")
    assert found.file == str(declared_in)
    assert found.pointer == "/defaults/write/match_keys"
    # The place is the block's, so the message says which thread doesn't merge.
    assert found.node == "a"
    assert found.message.startswith("thread 'a': ")
    assert found.line == _line_of(declared_in, "match_keys:")


def test_each_use_of_an_aliased_thread_is_named_by_its_alias(tmp_path: Path) -> None:
    write_project(tmp_path)
    write_named(tmp_path, "a.thread", thread_body("out.a", write={"match_keys": ["id"]}))
    weave = write_named(
        tmp_path,
        "w.weave",
        weave_body([{"ref": "a.thread", "as": "orders"}, {"ref": "a.thread", "as": "returns"}]),
    )
    found = with_code(load_failure(weave).diagnostics, "C404")
    assert {d.node for d in found} == {"orders", "returns"}


def test_a_thread_that_replaces_the_inherited_write_loads(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"write": {"mode": "merge", "match_keys": ["id"]}})
    thread = write_named(tmp_path, "a.thread", thread_body("out.a", write={"mode": "append"}))
    model = load_config(thread)
    assert isinstance(model, Thread) and model.write is not None
    assert model.write.mode == "append"


def test_a_thread_built_in_code_fails_before_any_read() -> None:
    thread = Thread.model_validate(
        {
            "name": "fact",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
            "target": {"alias": "gold.fact"},
            "write": {"match_keys": ["id"]},
        }
    )
    assert [d.code for d in merge_setting_thread_diagnostics(thread)] == ["C404"]
    spark = MagicMock(spec=SparkSession)
    with pytest.raises(ExecutionError) as exc_info:
        execute_thread(spark, thread)
    assert exc_info.value.thread_name == "fact"
    assert [d.code for d in exc_info.value.diagnostics] == ["C404"]
    spark.read.format.assert_not_called()


@pytest.mark.parametrize("rejecting", ["quarantine", "discard_row"])
@pytest.mark.parametrize("deleting", ["hard_delete", "soft_delete"])
@pytest.mark.parametrize("dimension", [False, True], ids=["merge", "dimension"])
def test_rejecting_rows_cannot_be_combined_with_deleting_unmatched_ones(
    tmp_path: Path, rejecting: str, deleting: str, dimension: bool
) -> None:
    write_project(tmp_path, defaults={"target": {"drift": {"data_type": rejecting}}})
    write = {"on_no_match_source": deleting, "soft_delete_column": "gone"}
    body = thread_body("out.a", write=write if dimension else {**write, **MERGE})
    if dimension:
        body["target"]["dimension"] = DIMENSION
    thread = write_named(tmp_path, "a.thread", body)
    found = with_code(load_failure(thread).diagnostics, "C402")
    assert {(d.file, d.pointer) for d in found} == {
        (str(tmp_path / "weevr.yaml"), "/defaults/target/drift/data_type"),
        (str(thread), "/write/on_no_match_source"),
    }


@pytest.mark.parametrize(
    ("data_type", "on_no_match_source"),
    [("abort", "hard_delete"), ("set_null", "hard_delete"), ("quarantine", "ignore")],
)
def test_the_other_combinations_load(
    tmp_path: Path, data_type: str, on_no_match_source: str
) -> None:
    write_project(tmp_path)
    body = thread_body("out.a", write={**MERGE, "on_no_match_source": on_no_match_source})
    body["target"]["drift"] = {"data_type": data_type}
    assert isinstance(load_config(write_named(tmp_path, "a.thread", body)), Thread)


def test_a_thread_built_in_code_cannot_combine_them_either() -> None:
    thread = Thread.model_validate(
        {
            "name": "fact",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
            "target": {"alias": "gold.fact", "drift": {"data_type": "discard_row"}},
            "write": {**MERGE, "on_no_match_source": "hard_delete"},
        }
    )
    with pytest.raises(ExecutionError) as exc_info:
        execute_thread(MagicMock(spec=SparkSession), thread)
    assert {d.code for d in exc_info.value.diagnostics} == {"C402"}


RULE = {"name": "positive", "expr": "v > 0"}
DELETING_MERGE = {**MERGE, "on_no_match_source": "hard_delete"}


@pytest.mark.parametrize("deleting", ["hard_delete", "soft_delete"])
@pytest.mark.parametrize("dimension", [False, True], ids=["merge", "dimension"])
def test_a_quarantine_rule_cannot_be_combined_with_deleting_unmatched_rows(
    tmp_path: Path, deleting: str, dimension: bool
) -> None:
    write_project(tmp_path)
    write = {"on_no_match_source": deleting, "soft_delete_column": "gone"}
    body = thread_body(
        "out.a",
        write=write if dimension else {**write, **MERGE},
        validations=[
            RULE,
            {**RULE, "name": "known", "on_failure": "quarantine"},
            {**RULE, "name": "recent", "on_failure": "warn"},
        ],
    )
    if dimension:
        body["target"]["dimension"] = DIMENSION
    thread = write_named(tmp_path, "a.thread", body)
    found = with_code(load_failure(thread).diagnostics, "C402")
    # A rule that leaves on_failure at its default has no such key to point at.
    assert {d.pointer for d in found} == {
        "/validations/0",
        "/validations/1/on_failure",
        "/write/on_no_match_source",
    }
    assert {d.file for d in found} == {str(thread)}
    assert all(d.line for d in found)


@pytest.mark.parametrize(
    ("deleting", "outcome"),
    [("hard_delete", "would be deleted"), ("soft_delete", "would be flagged as deleted")],
)
def test_the_message_says_what_would_happen_and_how_to_avoid_it(
    deleting: str, outcome: str
) -> None:
    write = {**MERGE, "on_no_match_source": deleting}
    found = rejected_row_diagnostics({"write": write, "validations": [RULE]})
    assert len(found) == 2
    for d in found:
        assert "validation rule 'positive' can't quarantine" in d.message
        assert outcome in d.message
        assert "on_failure: abort" in d.message
        assert "on_no_match_source: ignore" in d.message


def test_the_write_setting_names_every_rule_even_one_without_a_name() -> None:
    config = {"write": DELETING_MERGE, "validations": [RULE, {"expr": "v > 0"}]}
    [_, unnamed, at_write] = rejected_row_diagnostics(config)
    assert "validation rule #2 can't" in unnamed.message
    assert "validation rules 'positive', #2 can't" in at_write.message


def test_an_inherited_quarantine_rule_is_reported_where_it_was_declared(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"validations": [RULE], "write": DELETING_MERGE})
    thread = write_named(tmp_path, "a.thread", thread_body("out.a"))
    found = with_code(load_failure(thread).diagnostics, "C402")
    assert {(d.file, d.pointer) for d in found} == {
        (str(tmp_path / "weevr.yaml"), "/defaults/validations/0"),
        (str(tmp_path / "weevr.yaml"), "/defaults/write/on_no_match_source"),
    }


@pytest.mark.parametrize(
    ("on_failure", "on_no_match_source"),
    [("warn", "hard_delete"), ("abort", "hard_delete"), ("quarantine", "ignore")],
)
def test_the_other_rule_actions_load(
    tmp_path: Path, on_failure: str, on_no_match_source: str
) -> None:
    write_project(tmp_path)
    body = thread_body(
        "out.a",
        write={**MERGE, "on_no_match_source": on_no_match_source},
        validations=[{**RULE, "on_failure": on_failure}],
    )
    assert isinstance(load_config(write_named(tmp_path, "a.thread", body)), Thread)


def test_drift_and_rule_conflicts_are_reported_together(tmp_path: Path) -> None:
    write_project(tmp_path)
    body = thread_body("out.a", write=DELETING_MERGE, validations=[RULE])
    body["target"]["drift"] = {"data_type": "quarantine"}
    thread = write_named(tmp_path, "a.thread", body)
    found = with_code(load_failure(thread).diagnostics, "C402")
    assert {d.pointer for d in found} >= {"/target/drift/data_type", "/validations/0"}


@pytest.mark.parametrize("validations", ["positive", ["positive"], [None], {"positive": RULE}])
def test_malformed_rules_are_left_to_the_schema(validations: Any) -> None:
    config = {"write": DELETING_MERGE, "validations": validations}
    assert rejected_row_diagnostics(config) == []


def test_a_thread_built_in_code_cannot_quarantine_and_delete_either() -> None:
    thread = Thread.model_validate(
        {
            "name": "fact",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
            "target": {"alias": "gold.fact"},
            "write": DELETING_MERGE,
            "validations": [RULE],
        }
    )
    spark = MagicMock(spec=SparkSession)
    with pytest.raises(ExecutionError) as exc_info:
        execute_thread(spark, thread)
    assert {d.code for d in exc_info.value.diagnostics} == {"C402"}
    spark.read.format.assert_not_called()
