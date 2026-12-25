"""``target.storage`` merges setting by setting and is checked once merged."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import load_failure
from weevr.config import load_config
from weevr.context import Context
from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError
from weevr.model.thread import Thread

VECTORS = "delta.enableDeletionVectors"


def _storage(block: Any) -> dict[str, Any]:
    return {"defaults": {"target": {"storage": block}}}


def _project(root: Path, thread: dict[str, Any], **blocks: Any) -> Path:
    """A project, loom and weave whose defaults hold ``blocks``, over one thread."""
    levels = {name: _storage(block) for name, block in blocks.items()}
    write_project(root, **levels.get("project", {}))
    body = thread_body("out.a")
    body["target"] |= thread
    write_named(root, "t.thread", body)
    write_named(root, "w.weave", weave_body([{"ref": "t.thread"}], **levels.get("weave", {})))
    return write_named(root, "l.loom", loom_body([{"ref": "w.weave"}], **levels.get("loom", {})))


def _loaded(root: Path, thread: dict[str, Any], **blocks: Any) -> dict[str, Any]:
    loom = _project(root, thread, **blocks)
    result = Context(MagicMock(spec=SparkSession), project=root).run(loom.name, mode="plan")
    assert result.thread_models is not None
    storage = result.thread_models["t"].target.storage
    assert storage is not None
    return storage.model_dump(exclude_none=True)


def test_settings_merge_one_by_one_and_properties_by_name(tmp_path: Path) -> None:
    assert _loaded(
        tmp_path,
        {"storage": {"cluster_by": ["id"], "properties": {"c": "thread"}}},
        project={"deletion_vectors": False, "v_order": True, "properties": {"a": 1, "b": 1}},
        loom={"v_order": False, "properties": {"b": 2}},
        weave={"reconcile": True, "auto_compact": None},
    ) == {
        "cluster_by": ["id"],
        "deletion_vectors": False,
        "v_order": False,
        "reconcile": True,
        "properties": {"a": "1", "b": "2", "c": "thread"},
    }


def test_a_null_does_not_hide_an_inherited_setting(tmp_path: Path) -> None:
    storage = {"deletion_vectors": None, "properties": None, "reconcile": None}
    inherited = {"deletion_vectors": False, "properties": {"a": "1"}, "reconcile": True}
    assert _loaded(tmp_path, {"storage": storage}, project=inherited) == inherited


def test_a_targets_false_wins_over_an_inherited_reconcile(tmp_path: Path) -> None:
    found = _loaded(tmp_path, {"storage": {"reconcile": False}}, project={"reconcile": True})
    assert found == {"reconcile": False}


@pytest.mark.parametrize("tier", ["project", "loom", "weave"])
@pytest.mark.parametrize("own", [{}, {"storage": {"cluster_by": ["id"]}}], ids=["alone", "both"])
def test_cluster_by_in_defaults_is_rejected_where_it_is(
    tmp_path: Path, tier: str, own: dict[str, Any]
) -> None:
    loom = _project(tmp_path, own, **{tier: {"cluster_by": ["region"]}})
    [found] = load_failure(loom).diagnostics
    file = {"project": "weevr.yaml", "loom": "l.loom", "weave": "w.weave"}[tier]
    assert (found.code, found.file) == ("C404", str(tmp_path / file))
    assert found.pointer == "/defaults/target/storage/cluster_by"
    assert found.line is not None


def test_clustering_and_partitioning_exclude_each_other(tmp_path: Path) -> None:
    thread = {"partition_by": ["day"], "storage": {"cluster_by": ["id"]}}
    found = load_failure(_project(tmp_path, thread)).diagnostics
    assert {(d.code, d.pointer) for d in found} == {
        ("C402", "/target/storage/cluster_by"),
        ("C402", "/target/partition_by"),
    }
    assert all(d.message.count("(thread, t.thread)") == 1 for d in found)


@pytest.mark.parametrize("name", [VECTORS, VECTORS.lower()])
@pytest.mark.parametrize("tier", ["project", "weave", "thread"])
def test_a_property_with_its_own_setting_is_rejected(tmp_path: Path, tier: str, name: str) -> None:
    block = {"properties": {name: "false"}}
    own = {"storage": block} if tier == "thread" else {}
    outer = {} if tier == "thread" else {tier: block}
    [found] = load_failure(_project(tmp_path, own, **outer)).diagnostics
    file = {"project": "weevr.yaml", "weave": "w.weave", "thread": "t.thread"}[tier]
    assert (found.code, found.file) == ("C404", str(tmp_path / file))
    assert found.expected == ("storage.deletion_vectors",)
    assert f"({tier}, {file})" in found.message
    assert found.line is not None


def test_a_clash_across_levels_names_both(tmp_path: Path) -> None:
    loom = _project(
        tmp_path,
        {"storage": {"properties": {VECTORS: "true"}}},
        project={"deletion_vectors": False},
    )
    [found] = load_failure(loom).diagnostics
    assert "(thread, t.thread)" in found.message and "(project, weevr.yaml)" in found.message


@pytest.mark.parametrize("name", ["delta.minReaderVersion", "delta.minwriterversion"])
def test_a_protocol_version_is_rejected(tmp_path: Path, name: str) -> None:
    loom = _project(tmp_path, {}, project={"properties": {name: 2}})
    [found] = load_failure(loom).diagnostics
    assert (found.code, found.file) == ("C404", str(tmp_path / "weevr.yaml"))
    assert name in found.message and "itself" in found.message


def test_a_property_name_that_is_not_text_is_reported(tmp_path: Path) -> None:
    thread = {"storage": {"properties": {2: "b"}}}
    outer = {"properties": {1: "a"}}
    found = load_failure(_project(tmp_path, thread, project=outer)).diagnostics
    assert found and all(d.code.startswith("C1") for d in found)


def test_one_block_can_not_set_a_delta_property_twice(tmp_path: Path) -> None:
    twice = {"delta.appendOnly": "true", "delta.APPENDONLY": "false"}
    [found] = load_failure(_project(tmp_path, {}, weave={"properties": twice})).diagnostics
    assert (found.code, found.file) == ("C402", str(tmp_path / "w.weave"))


def test_an_empty_block_keeps_the_inherited_settings(tmp_path: Path) -> None:
    inherited = {"deletion_vectors": False, "reconcile": True}
    assert _loaded(tmp_path, {"storage": None}, project=inherited, weave=None) == inherited


def test_the_nearest_spelling_of_a_delta_property_wins(tmp_path: Path) -> None:
    outer = {"delta.logRetentionDuration": "interval 1 day", "Team": "a"}
    own = {"delta.LOGRETENTIONDURATION": "interval 2 days", "team": "b"}
    found = _loaded(tmp_path, {"storage": {"properties": own}}, project={"properties": outer})
    # Only Delta's own names ignore case.
    assert found["properties"] == {**own, "Team": "a"}


def test_the_type_widening_property_is_allowed(tmp_path: Path) -> None:
    properties = {"delta.enableTypeWidening": "true"}
    found = _loaded(tmp_path, {}, project={"properties": properties})
    assert found["properties"] == properties


@pytest.mark.parametrize("block", ["on", {"properties": ["a"]}])
def test_a_default_of_the_wrong_shape_is_rejected(tmp_path: Path, block: Any) -> None:
    [found] = load_failure(_project(tmp_path, {}, weave=block)).diagnostics
    assert found.code == "C102"


@pytest.mark.parametrize("tier", ["project", "thread"])
def test_an_unknown_setting_is_rejected(tmp_path: Path, tier: str) -> None:
    block = {"zorder": ["a"]}
    own = {"storage": block} if tier == "thread" else {}
    outer = {} if tier == "thread" else {tier: block}
    [found] = load_failure(_project(tmp_path, own, **outer)).diagnostics
    assert found.code == "C110"
    assert found.file == str(tmp_path / ("weevr.yaml" if tier == "project" else "t.thread"))


def test_a_plan_shows_each_setting_with_its_source(tmp_path: Path) -> None:
    loom = _project(
        tmp_path,
        {"storage": {"cluster_by": ["id", "day"]}},
        project={"deletion_vectors": False, "properties": {"delta.x": "<1>"}},
    )
    result = Context(MagicMock(spec=SparkSession), project=tmp_path).run(loom.name, mode="plan")
    line = next(line for line in result.explain().splitlines() if "storage:" in line)
    assert "cluster_by=[id, day] (thread, t.thread)" in line
    assert "deletion_vectors=false (project, weevr.yaml)" in line
    assert "properties.delta.x=<1> (project, weevr.yaml)" in line
    page = result._repr_html_()
    assert "false (project, weevr.yaml)" in page and "&lt;1&gt; (project, weevr.yaml)" in page


def test_a_plan_without_storage_says_nothing(tmp_path: Path) -> None:
    loom = _project(tmp_path, {})
    result = Context(MagicMock(spec=SparkSession), project=tmp_path).run(loom.name, mode="plan")
    assert "storage" not in result.explain() and "Table Storage" not in result._repr_html_()


def test_a_standalone_thread_is_checked_too(tmp_path: Path) -> None:
    write_project(tmp_path, **_storage({"properties": {VECTORS: "true"}}))
    path = write_named(tmp_path, "t.thread", thread_body("out.a"))
    [found] = load_failure(path).diagnostics
    assert found.file == str(tmp_path / "weevr.yaml")
    write_project(tmp_path, **_storage({"v_order": True}))
    model = load_config(path)
    assert isinstance(model, Thread) and model.target.storage is not None
    assert model.target.storage.v_order is True


def test_a_thread_built_in_code_fails_before_any_read() -> None:
    thread = Thread.model_validate(
        {
            "name": "fact",
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
            "target": {
                "alias": "gold.fact",
                "partition_by": ["day"],
                "storage": {"cluster_by": ["id"], "properties": {VECTORS: "true"}},
            },
        }
    )
    spark = MagicMock(spec=SparkSession)
    with pytest.raises(ExecutionError) as exc_info:
        execute_thread(spark, thread)
    assert [d.code for d in exc_info.value.diagnostics] == ["C402", "C402", "C404"]
    spark.read.format.assert_not_called()
