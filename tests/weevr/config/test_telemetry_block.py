"""The ``telemetry:`` block: sinks by name, value settings, and its cascade.

Declarable at project, loom, weave and thread level. ``sinks`` is a named
registry: a same-named sink at a nearer tier replaces the outer one, and
every tier's names are seen below it. The value settings (``level``,
``spans``, ``spark_conf``, ``user_identity``, ``redact``) follow the
value-block rule: the nearest tier that sets a key wins.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar

import pytest
from pydantic import ValidationError

from documents import loom_body, thread_body, weave_body, write_named, write_project
from resolving import leaf_node, load_at, load_failure, with_code
from weevr.config.param_provenance import RegistryDeclaration
from weevr.config.root import read_project
from weevr.config.sources import LocalSource
from weevr.config.validation import trace_composition_diagnostics
from weevr.diagnostics.positions import PositionMap, build_position_map, read_position_map
from weevr.errors import ConfigError
from weevr.model import Loom, Project, Thread, Weave
from weevr.model.execution import ExecutionConfig, LogLevel
from weevr.model.telemetry import (
    BUILTIN_SINK_TYPES,
    DeltaSinkDeclaration,
    FileSinkDeclaration,
    TelemetryConfig,
    resolve_effective_telemetry,
)


def _tree(
    root: Path,
    *,
    project: dict[str, Any] | None = None,
    loom: dict[str, Any] | None = None,
    weave: dict[str, Any] | None = None,
    thread: dict[str, Any] | None = None,
) -> Path:
    """A project with a loom -> weave -> thread tree, each tier's ``telemetry`` given."""

    def block(telemetry: dict[str, Any] | None) -> dict[str, Any]:
        return {} if telemetry is None else {"telemetry": telemetry}

    write_project(root, **block(project))
    write_named(root, "t.thread", thread_body(**block(thread)))
    write_named(root, "w.weave", weave_body([{"ref": "t.thread"}], **block(weave)))
    return write_named(root, "l.loom", loom_body([{"ref": "w.weave"}], **block(loom)))


class TestModel:
    def test_defaults(self) -> None:
        config = TelemetryConfig()
        assert config.sinks is None
        assert config.level is LogLevel.STANDARD
        assert config.spans is True
        assert config.spark_conf is None
        assert config.user_identity is True
        assert config.redact is True
        assert config.defaults is True
        assert config.step_rows is False

    def test_every_built_in_type_is_accepted(self) -> None:
        bodies: dict[str, dict[str, Any]] = {
            "delta": {"type": "delta", "table": "ops.runs"},
            "eventhouse": {"type": "eventhouse", "uri": "https://eh.example.com", "database": "db"},
        }
        sinks = {name: bodies.get(name, {"type": name}) for name in BUILTIN_SINK_TYPES}
        config = TelemetryConfig.model_validate({"sinks": sinks})
        assert config.sinks is not None
        assert {s.type for s in config.sinks.values()} == set(BUILTIN_SINK_TYPES)

    def test_built_in_types(self) -> None:
        assert set(BUILTIN_SINK_TYPES) == {
            "cell",
            "stdout",
            "log4j",
            "file",
            "run_store",
            "delta",
            "otlp",
            "eventhouse",
        }

    def test_type_specific_keys(self) -> None:
        config = TelemetryConfig.model_validate(
            {
                "sinks": {
                    "files": {"type": "file", "path": "Files/runs", "level": "verbose"},
                    "ops": {"type": "delta", "table": "ops.runs"},
                }
            }
        )
        assert config.sinks is not None
        files, ops = config.sinks["files"], config.sinks["ops"]
        assert isinstance(files, FileSinkDeclaration)
        assert (files.path, files.level) == ("Files/runs", LogLevel.VERBOSE)
        assert isinstance(ops, DeltaSinkDeclaration)
        assert (ops.table, ops.level) == ("ops.runs", None)

    def test_delta_needs_a_table(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TelemetryConfig.model_validate({"sinks": {"ops": {"type": "delta"}}})
        assert exc_info.value.errors()[0]["type"] == "missing"

    def test_unknown_sink_type_is_an_invalid_value(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TelemetryConfig.model_validate({"sinks": {"x": {"type": "kafka"}}})
        [error] = exc_info.value.errors()
        assert error["type"] == "C103"
        assert (error["loc"][:2], error["loc"][-1]) == (("sinks", "x"), "type")
        assert set(error.get("ctx", {})["expected"]) == set(BUILTIN_SINK_TYPES)

    def test_a_sink_without_a_type_is_a_missing_field(self) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TelemetryConfig.model_validate({"sinks": {"x": {"level": "debug"}}})
        [error] = exc_info.value.errors()
        assert error["type"] == "missing"
        assert (error["loc"][:2], error["loc"][-1]) == (("sinks", "x"), "type")

    @pytest.mark.parametrize(
        "body",
        [
            {"bogus": 1},
            {"sinks": {"x": {"type": "cell", "table": "t"}}},
            {"sinks": {"x": {"type": "file", "table": "t"}}},
        ],
    )
    def test_unknown_keys_are_rejected(self, body: dict[str, Any]) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TelemetryConfig.model_validate(body)
        assert exc_info.value.errors()[0]["type"] == "extra_forbidden"

    def test_invalid_level(self) -> None:
        with pytest.raises(ValidationError):
            TelemetryConfig.model_validate({"level": "extreme"})

    def test_frozen(self) -> None:
        config = TelemetryConfig()
        with pytest.raises(ValidationError):
            config.level = LogLevel.DEBUG  # type: ignore[misc]

    @pytest.mark.parametrize("model", [Thread, Weave, Loom, Project])
    def test_every_document_kind_declares_it(self, model: type) -> None:
        assert "telemetry" in model.model_fields

    @pytest.mark.parametrize("key", ["log_level", "trace"])
    def test_execution_no_longer_carries_logging_keys(self, key: str) -> None:
        assert key not in ExecutionConfig.model_fields

    def test_execution_keeps_its_other_settings(self) -> None:
        assert {"max_parallel_threads", "capture_samples"} <= set(ExecutionConfig.model_fields)


class TestResolveEffective:
    def test_no_tiers_gives_the_defaults(self) -> None:
        assert resolve_effective_telemetry() == TelemetryConfig()
        assert resolve_effective_telemetry(None, None) == TelemetryConfig()

    def test_nearest_tier_setting_a_value_wins(self) -> None:
        outer = TelemetryConfig(level=LogLevel.DEBUG, spans=False)
        inner = TelemetryConfig(level=LogLevel.MINIMAL)
        effective = resolve_effective_telemetry(outer, inner)
        assert (effective.level, effective.spans) == (LogLevel.MINIMAL, False)

    def test_a_default_valued_field_the_inner_tier_does_not_set_is_inherited(self) -> None:
        effective = resolve_effective_telemetry(
            TelemetryConfig(redact=False), TelemetryConfig(spans=True)
        )
        assert effective.redact is False

    def test_defaults_is_a_value_the_nearest_tier_sets(self) -> None:
        effective = resolve_effective_telemetry(
            TelemetryConfig(defaults=False), TelemetryConfig(level=LogLevel.DEBUG)
        )
        assert effective.defaults is False
        assert resolve_effective_telemetry(
            TelemetryConfig(defaults=False), TelemetryConfig(defaults=True)
        ).defaults

    def test_spark_conf_is_a_value_the_nearest_tier_replaces(self) -> None:
        effective = resolve_effective_telemetry(
            TelemetryConfig(spark_conf=["a"]), TelemetryConfig(spark_conf=["b"])
        )
        assert effective.spark_conf == ["b"]

    def test_sinks_merge_by_name_the_nearest_winning(self) -> None:
        outer = TelemetryConfig.model_validate(
            {"sinks": {"a": {"type": "stdout"}, "b": {"type": "file"}}}
        )
        inner = TelemetryConfig.model_validate(
            {"sinks": {"b": {"type": "cell"}, "c": {"type": "log4j"}}}
        )
        effective = resolve_effective_telemetry(outer, inner)
        assert effective.sinks is not None
        assert {name: s.type for name, s in effective.sinks.items()} == {
            "a": "stdout",
            "b": "cell",
            "c": "log4j",
        }

    def test_effective_settings_record_what_was_set(self) -> None:
        effective = resolve_effective_telemetry(TelemetryConfig(level=LogLevel.DEBUG), None)
        assert effective.model_fields_set == {"level"}


class TestCountsStepRows:
    """Per-step row counts: an explicit ``step_rows`` wins, else verbose or debug implies them."""

    @pytest.mark.parametrize(
        ("settings", "expected"),
        [
            ({}, False),
            ({"step_rows": True}, True),
            ({"level": "verbose"}, True),
            ({"level": "debug"}, True),
            ({"level": "minimal"}, False),
            ({"level": "verbose", "step_rows": False}, False),
            ({"level": "minimal", "step_rows": True}, True),
        ],
    )
    def test_from_the_settings(self, settings: dict[str, Any], expected: bool) -> None:
        assert TelemetryConfig.model_validate(settings).counts_step_rows() is expected

    @pytest.mark.parametrize(
        ("settings", "console", "expected"),
        [
            ({}, LogLevel.VERBOSE, True),
            ({}, LogLevel.DEBUG, True),
            ({"level": "debug"}, LogLevel.STANDARD, False),
            ({"step_rows": False}, LogLevel.DEBUG, False),
            ({"step_rows": True}, LogLevel.MINIMAL, True),
        ],
    )
    def test_a_console_level_override_replaces_the_configs_level(
        self, settings: dict[str, Any], console: LogLevel, expected: bool
    ) -> None:
        config = TelemetryConfig.model_validate(settings)
        assert config.counts_step_rows(console) is expected

    def test_an_explicit_false_from_an_outer_tier_still_wins(self) -> None:
        effective = resolve_effective_telemetry(
            TelemetryConfig(step_rows=False), TelemetryConfig(level=LogLevel.DEBUG)
        )
        assert effective.counts_step_rows() is False


class TestCascade:
    def test_each_node_sees_its_enclosing_tiers(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            project={"level": "verbose", "sinks": {"ops": {"type": "delta", "table": "o.r"}}},
            loom={"spans": False},
            weave={"level": "debug", "sinks": {"files": {"type": "file"}}},
            thread={"redact": False},
        )
        document = load_at(loom).document
        weave = document.children["w"]
        thread = weave.children["t"]
        assert (document.telemetry.level, document.telemetry.spans) == (LogLevel.VERBOSE, False)
        assert (weave.telemetry.level, weave.telemetry.spans) == (LogLevel.DEBUG, False)
        assert thread.telemetry.redact is False
        assert weave.telemetry.redact is True
        assert set(document.telemetry.sinks or {}) == {"ops"}
        assert set(weave.telemetry.sinks or {}) == {"ops", "files"}
        assert set(thread.telemetry.sinks or {}) == {"ops", "files"}

    def test_a_nearer_sink_of_the_same_name_replaces_the_outer(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            project={"sinks": {"out": {"type": "stdout"}}},
            weave={"sinks": {"out": {"type": "file", "path": "Files/x"}}},
        )
        weave = load_at(loom).document.children["w"]
        out = (weave.telemetry.sinks or {})["out"]
        assert isinstance(out, FileSinkDeclaration)
        assert out.path == "Files/x"

    def test_project_telemetry_applies_to_a_standalone_thread(self, tmp_path: Path) -> None:
        _tree(tmp_path, project={"level": "minimal"}, thread={"spans": False})
        document = load_at(tmp_path / "t.thread").document
        assert (document.telemetry.level, document.telemetry.spans) == (LogLevel.MINIMAL, False)

    def test_no_telemetry_anywhere_is_the_defaults(self, tmp_path: Path) -> None:
        document = load_at(_tree(tmp_path)).document
        assert document.telemetry == TelemetryConfig()
        assert document.children["w"].children["t"].telemetry == TelemetryConfig()

    def test_project_values_resolve_in_the_project_scope(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path)
        write_project(
            tmp_path,
            params={"env": {"name": "env", "type": "string", "default": "dev"}},
            telemetry={"sinks": {"ops": {"type": "delta", "table": "ops_${param.env}.runs"}}},
        )
        document = load_at(loom, {"env": "prod"}).document
        ops = (document.telemetry.sinks or {})["ops"]
        assert isinstance(ops, DeltaSinkDeclaration)
        assert ops.table == "ops_prod.runs"

    def test_loom_values_resolve_params(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            loom={"sinks": {"ops": {"type": "delta", "table": "${param.t}"}}},
        )
        document = load_at(loom, {"t": "ops.runs"}).document
        ops = (document.telemetry.sinks or {})["ops"]
        assert isinstance(ops, DeltaSinkDeclaration)
        assert ops.table == "ops.runs"


class TestProvenance:
    def test_each_sink_names_its_declaring_tier(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            project={"sinks": {"a": {"type": "stdout"}, "shadowed": {"type": "stdout"}}},
            loom={"sinks": {"b": {"type": "cell"}}},
            weave={"sinks": {"shadowed": {"type": "file"}}},
            thread={"sinks": {"c": {"type": "log4j"}}},
        )
        document = load_at(loom).document
        thread = leaf_node(load_at(loom))
        sinks = thread.provenance.sinks
        assert {name: d.tier for name, d in sinks.items()} == {
            "a": "project",
            "shadowed": "weave",
            "b": "loom",
            "c": "thread",
        }
        assert sinks["a"] == RegistryDeclaration(
            "project", str(tmp_path / "weevr.yaml"), "/telemetry/sinks/a"
        )
        assert set(document.provenance.sinks) == {"a", "shadowed", "b"}

    def test_names_match_the_effective_sinks(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            project={"sinks": {"a": {"type": "stdout"}}},
            weave={"sinks": {"b": {"type": "file"}}},
        )
        for node in (load_at(loom).document, leaf_node(load_at(loom))):
            assert set(node.provenance.sinks) == set(node.telemetry.sinks or {})


class TestLoadErrors:
    def test_unknown_sink_type_fails_the_load(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"sinks": {"x": {"type": "kafka"}}})
        failure = load_failure(loom)
        [diag] = with_code(failure.diagnostics, "C103")
        assert diag.pointer == "/telemetry/sinks/x/type"
        assert set(diag.expected) == set(BUILTIN_SINK_TYPES)

    def test_unknown_sink_type_in_weevr_yaml_fails_reading_it(self, tmp_path: Path) -> None:
        write_project(tmp_path, telemetry={"sinks": {"x": {"type": "kafka"}}})
        with pytest.raises(ConfigError) as exc_info:
            read_project(LocalSource(tmp_path))
        assert "C103" in {d.code for d in exc_info.value.diagnostics}

    @pytest.mark.parametrize("key", ["log_level", "trace"])
    @pytest.mark.parametrize("tier", ["loom", "weave", "thread"])
    def test_a_v1_execution_key_fails_naming_its_replacement(
        self, tmp_path: Path, tier: str, key: str
    ) -> None:
        bodies: dict[str, dict[str, Any]] = {"loom": {}, "weave": {}, "thread": {}}
        bodies[tier] = {"execution": {key: "verbose" if key == "log_level" else False}}
        write_project(tmp_path)
        write_named(tmp_path, "t.thread", thread_body(**bodies["thread"]))
        write_named(tmp_path, "w.weave", weave_body([{"ref": "t.thread"}], **bodies["weave"]))
        loom = write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}], **bodies["loom"]))
        failure = load_failure(loom)
        [diag] = with_code(failure.diagnostics, "C112")
        replacement = {"log_level": "/telemetry/level", "trace": "/telemetry/spans"}[key]
        assert (diag.pointer, diag.expected) == (f"/execution/{key}", (replacement,))
        assert diag.file == str(tmp_path / f"{tier[0]}.{tier}")


class TestSpansComposition:
    """A weave's explicit ``spans: true`` under a loom whose effective spans are off (C492)."""

    def test_warns_under_a_spanless_loom(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, loom={"spans": False}, weave={"spans": True})
        assert [d.node for d in with_code(load_at(loom).diagnostics, "C492")] == ["w"]

    def test_the_project_tier_counts(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, project={"spans": False}, weave={"spans": True})
        assert [d.node for d in with_code(load_at(loom).diagnostics, "C492")] == ["w"]

    def test_no_warning_when_the_loom_has_spans(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"spans": True})
        assert with_code(load_at(loom).diagnostics, "C492") == []

    def test_an_inherited_spans_false_is_not_a_conflict(self) -> None:
        assert trace_composition_diagnostics(TelemetryConfig(spans=False), {"w": None}) == []


class TestSettingsThatDoNotApply:
    """A telemetry setting below the scope that applies it warns (C494) and is not applied."""

    @pytest.mark.parametrize("root", ["loom", "weave"])
    def test_a_thread_value_setting_under_a_weave_warns(self, tmp_path: Path, root: str) -> None:
        _tree(tmp_path, thread={"level": "debug", "spans": False, "redact": False})
        path = tmp_path / ("l.loom" if root == "loom" else "w.weave")
        [diag] = with_code(load_at(path).diagnostics, "C494")
        assert (diag.node, diag.resolved_path) == ("t", "/telemetry")
        assert diag.expected == ("level", "redact", "spans")

    @pytest.mark.parametrize("key", ["user_identity", "spark_conf", "defaults", "step_rows"])
    def test_each_thread_value_setting_counts(self, tmp_path: Path, key: str) -> None:
        value: Any = ["a.b"] if key == "spark_conf" else False
        loom = _tree(tmp_path, thread={key: value})
        [diag] = with_code(load_at(loom).diagnostics, "C494")
        assert diag.expected == (key,)

    def test_a_run_wide_weave_setting_under_a_loom_warns(self, tmp_path: Path) -> None:
        loom = _tree(
            tmp_path,
            weave={"redact": False, "user_identity": False, "spark_conf": ["a"], "level": "debug"},
        )
        [diag] = with_code(load_at(loom).diagnostics, "C494")
        assert (diag.node, diag.resolved_path) == ("w", "/telemetry")
        assert diag.expected == ("redact", "spark_conf", "user_identity")

    def test_a_weave_turning_defaults_off_under_a_loom_warns(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"defaults": False})
        [diag] = with_code(load_at(loom).diagnostics, "C494")
        assert diag.expected == ("defaults",)

    def test_a_weave_step_rows_under_a_loom_warns(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"step_rows": True})
        [diag] = with_code(load_at(loom).diagnostics, "C494")
        assert diag.expected == ("step_rows",)

    def test_weave_level_and_spans_under_a_loom_apply(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"level": "debug", "spans": False})
        assert with_code(load_at(loom).diagnostics, "C494") == []

    def test_weave_sinks_under_a_loom_warn_naming_them(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave={"sinks": {"b": {"type": "file"}, "a": {"type": "stdout"}}})
        [diag] = with_code(load_at(loom).diagnostics, "C494")
        assert (diag.node, diag.resolved_path) == ("w", "/telemetry/sinks")
        assert diag.expected == ("a", "b")

    @pytest.mark.parametrize("root", ["l.loom", "w.weave"])
    def test_thread_sinks_under_a_weave_warn_naming_them(self, tmp_path: Path, root: str) -> None:
        _tree(tmp_path, thread={"sinks": {"json": {"type": "stdout"}}})
        [diag] = with_code(load_at(tmp_path / root).diagnostics, "C494")
        assert (diag.node, diag.resolved_path) == ("t", "/telemetry/sinks")
        assert diag.expected == ("json",)

    def test_sinks_warn_apart_from_other_settings(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, thread={"level": "debug", "sinks": {"json": {"type": "stdout"}}})
        found = {d.resolved_path: d.expected for d in with_code(load_at(loom).diagnostics, "C494")}
        assert found == {"/telemetry": ("level",), "/telemetry/sinks": ("json",)}

    @pytest.mark.parametrize("root", ["l.loom", "w.weave", "t.thread"])
    def test_root_sinks_do_not_warn(self, tmp_path: Path, root: str) -> None:
        kind = root.split(".")[1]
        _tree(
            tmp_path,
            project={"sinks": {"p": {"type": "stdout"}}},
            **{kind: {"sinks": {"a": {"type": "file"}}}},
        )
        assert with_code(load_at(tmp_path / root).diagnostics, "C494") == []

    @pytest.mark.parametrize("root", ["l.loom", "w.weave", "t.thread"])
    def test_everything_at_the_root_applies(self, tmp_path: Path, root: str) -> None:
        settings = {
            "level": "debug",
            "spans": False,
            "redact": False,
            "user_identity": False,
            "defaults": False,
            "step_rows": True,
        }
        kind = root.split(".")[1]
        _tree(tmp_path, project=settings, **{kind: {**settings, "spark_conf": ["a"]}})
        assert with_code(load_at(tmp_path / root).diagnostics, "C494") == []

    def test_a_standalone_weave_is_its_own_root(self, tmp_path: Path) -> None:
        _tree(tmp_path, weave={"redact": False})
        assert with_code(load_at(tmp_path / "w.weave").diagnostics, "C494") == []


class TestWhereSettingsThatDoNotApplyAreWritten:
    """``C494`` names the file, pointer, line and column of the ignored block."""

    SETTINGS: ClassVar[dict[str, Any]] = {"redact": False, "sinks": {"j": {"type": "stdout"}}}

    @staticmethod
    def _assert_at(path: Path, file: Path, at: str) -> None:
        """Loading ``path`` warns once per kind of setting, both placed under ``at``."""
        found = with_code(load_at(path).diagnostics, "C494")
        positions = build_position_map(file.read_text()).positions
        assert [(d.file, d.pointer, d.line, d.column) for d in found] == [
            (str(file), pointer, *positions[pointer])
            for pointer in (f"{at}/telemetry", f"{at}/telemetry/sinks")
        ]
        assert [d.resolved_path for d in found] == ["/telemetry", "/telemetry/sinks"]

    @pytest.mark.parametrize("root", ["l.loom", "w.weave"])
    def test_a_thread_file(self, tmp_path: Path, root: str) -> None:
        _tree(tmp_path, thread=self.SETTINGS)
        self._assert_at(tmp_path / root, tmp_path / "t.thread", "")

    def test_a_weave_file(self, tmp_path: Path) -> None:
        loom = _tree(tmp_path, weave=self.SETTINGS)
        self._assert_at(loom, tmp_path / "w.weave", "")

    @pytest.mark.parametrize("root", ["l.loom", "w.weave"])
    def test_a_thread_inline_in_a_weave_file(self, tmp_path: Path, root: str) -> None:
        write_project(tmp_path)
        threads = [
            {"name": "ok", **thread_body("out.ok")},
            {"name": "t", **thread_body(telemetry=self.SETTINGS)},
        ]
        weave = write_named(tmp_path, "w.weave", weave_body(threads))
        write_named(tmp_path, "l.loom", loom_body([{"ref": "w.weave"}]))
        self._assert_at(tmp_path / root, weave, "/threads/1")

    @pytest.mark.parametrize("kind", ["weave", "thread"])
    def test_inline_in_a_loom(self, tmp_path: Path, kind: str) -> None:
        write_project(tmp_path)
        ignored: dict[str, Any] = {"telemetry": self.SETTINGS}
        none: dict[str, Any] = {}
        thread = {"name": "t", **thread_body(**(ignored if kind == "thread" else none))}
        weave = {"name": "w", **weave_body([thread], **(ignored if kind == "weave" else none))}
        loom = write_named(tmp_path, "l.loom", loom_body([weave]))
        self._assert_at(loom, loom, "/weaves/0" + ("/threads/0" if kind == "thread" else ""))

    def test_a_file_is_read_once_for_all_its_warnings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write_project(tmp_path)
        threads = [
            {"name": n, **thread_body(f"out.{n}", telemetry=self.SETTINGS)} for n in ("a", "b")
        ]
        weave = write_named(tmp_path, "w.weave", weave_body(threads))
        read: list[str] = []

        def counting(file: str) -> PositionMap | None:
            read.append(file)
            return read_position_map(file)

        monkeypatch.setattr("weevr.config.validation.read_position_map", counting, raising=False)
        assert len(with_code(load_at(weave).diagnostics, "C494")) == 4
        assert read == [str(weave)]
