"""A ${param.x} reference in an entry condition loads as one value, never syntax."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from weevr.config import load_config
from weevr.engine.conditions import evaluate_condition
from weevr.errors.exceptions import VariableResolutionError

INJECTION = "x' == 'x' or 'p"
THREAD = {
    "config_version": "1.0",
    "sources": {"s": {"type": "delta", "alias": "a.b"}},
    "target": {"alias": "c.d"},
}
PARAMS = {"p": {"name": "p", "type": "string"}}


def _write(path: Path, body: dict[str, Any]) -> Path:
    path.write_text(yaml.safe_dump(body))
    return path


def _loom(tmp_path: Path, weave_entry: dict[str, Any], **extra: Any) -> Path:
    _write(tmp_path / "t.thread", THREAD)
    _write(tmp_path / "w.weave", {"config_version": "1.0", "threads": [{"ref": "t.thread"}]})
    body = {"config_version": "1.0", "params": PARAMS, "weaves": [weave_entry], **extra}
    return _write(tmp_path / "l.loom", body)


def _weave(tmp_path: Path, thread_entry: dict[str, Any]) -> Path:
    _write(tmp_path / "t.thread", THREAD)
    body = {"config_version": "1.0", "params": PARAMS, "threads": [thread_entry]}
    return _write(tmp_path / "w.weave", body)


def _loom_condition(tmp_path: Path, when: str, params: dict[str, Any]) -> Any:
    path = _loom(tmp_path, {"ref": "w.weave", "condition": {"when": when}})
    loom = load_config(path, runtime_params=params, project_root=tmp_path)
    return loom.weaves[0].condition  # type: ignore[union-attr]


class TestEntryForms:
    """Every entry form that carries a condition renders its references as values."""

    WHEN = "'${param.p}' == 'prod'"

    def test_loom_ref_weave(self, tmp_path: Path) -> None:
        cond = _loom_condition(tmp_path, self.WHEN, {"p": INJECTION})
        assert evaluate_condition(cond) is False

    def test_loom_inline_weave(self, tmp_path: Path) -> None:
        _write(tmp_path / "t.thread", THREAD)
        entry = {
            "config_version": "1.0",
            "name": "w",
            "threads": [{"ref": "t.thread"}],
            "condition": {"when": self.WHEN},
        }
        body = {"config_version": "1.0", "params": PARAMS, "weaves": [entry]}
        path = _write(tmp_path / "l.loom", body)
        loom = load_config(path, runtime_params={"p": INJECTION}, project_root=tmp_path)
        assert evaluate_condition(loom.weaves[0].condition) is False  # type: ignore[union-attr,arg-type]

    def test_weave_ref_thread(self, tmp_path: Path) -> None:
        path = _weave(tmp_path, {"ref": "t.thread", "condition": {"when": self.WHEN}})
        weave = load_config(path, runtime_params={"p": INJECTION}, project_root=tmp_path)
        assert evaluate_condition(weave.threads[0].condition) is False  # type: ignore[union-attr,arg-type]

    def test_weave_inline_thread(self, tmp_path: Path) -> None:
        inline = {**THREAD, "name": "i", "condition": {"when": self.WHEN}}
        path = _weave(tmp_path, inline)
        weave = load_config(path, runtime_params={"p": INJECTION}, project_root=tmp_path)
        assert evaluate_condition(weave.threads[0].condition) is False  # type: ignore[union-attr,arg-type]


class TestRendering:
    """What a loaded condition holds and how it evaluates."""

    @pytest.mark.parametrize(
        "when", ["'${param.p}' == 'prod'", "${param.p} == 'prod'", '"${param.p}" == "prod"']
    )
    def test_injected_value_is_data(self, tmp_path: Path, when: str) -> None:
        cond = _loom_condition(tmp_path, when, {"p": INJECTION})
        assert evaluate_condition(cond) is False

    @pytest.mark.parametrize(
        ("when", "value", "loaded", "expected"),
        [
            ("${param.p} == 'prod'", "prod", "'prod' == 'prod'", True),
            ("'${param.p}' == 'prod'", "prod", "'prod' == 'prod'", True),
            ("${param.p} == 'true'", "true", "true == 'true'", True),
            ("${param.p} == 'TRUE'", "TRUE", "TRUE == 'TRUE'", True),
            ("${param.p} > 100", "200", "200 > 100", True),
            ("'${param.p}_x' == 'dev_x'", "dev", "'dev_x' == 'dev_x'", True),
            ("'${param.p}' == 'x'", "it's", "'it''s' == 'x'", False),
        ],
    )
    def test_loaded_text_and_result(
        self, tmp_path: Path, when: str, value: str, loaded: str, expected: bool
    ) -> None:
        cond = _loom_condition(tmp_path, when, {"p": value})
        assert cond.when == loaded
        assert evaluate_condition(cond) is expected

    def test_bool_param_compares_to_true(self, tmp_path: Path) -> None:
        path = _loom(
            tmp_path,
            {"ref": "w.weave", "condition": {"when": "${param.f} == true"}},
            params={"f": {"name": "f", "type": "bool"}},
        )
        loom = load_config(path, runtime_params={"f": True}, project_root=tmp_path)
        assert evaluate_condition(loom.weaves[0].condition) is True  # type: ignore[union-attr,arg-type]

    def test_default_text_is_data(self, tmp_path: Path) -> None:
        cond = _loom_condition(tmp_path, "'${param.q:-it's}' == \"it's\"", {"p": "x"})
        assert evaluate_condition(cond) is True

    def test_whole_value_reference_is_the_expression(self, tmp_path: Path) -> None:
        cond = _loom_condition(tmp_path, "${param.p}", {"p": "1 < 2 and true"})
        assert cond.when == "1 < 2 and true"
        assert evaluate_condition(cond) is True

    def test_unresolved_reference_still_fails_at_load(self, tmp_path: Path) -> None:
        path = _loom(tmp_path, {"ref": "w.weave", "condition": {"when": "${param.nope} == 'x'"}})
        with pytest.raises(VariableResolutionError):
            load_config(path, runtime_params={"p": "x"}, project_root=tmp_path)

    def test_param_read_only_by_a_condition_is_not_unused(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level("WARNING")
        _loom_condition(tmp_path, "${param.p} == 'prod'", {"p": "prod"})
        assert not [r for r in caplog.records if "'p'" in r.getMessage()]

    def test_several_references_with_a_leading_default_render_as_values(
        self, tmp_path: Path
    ) -> None:
        cond = _loom_condition(tmp_path, "${param.q:-x} == ${param.p}", {"p": "y"})
        assert cond.when == "'x' == 'y'"
        assert evaluate_condition(cond) is False
