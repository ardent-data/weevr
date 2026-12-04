"""``python -m weevr run``: argument handling and exit codes, against a stub Context."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import weevr.__main__ as cli
from weevr.diagnostics import diagnostic
from weevr.errors import ConfigError


class _Result:
    def __init__(self, status: str, **extra: Any) -> None:
        self.status = status
        self.config_type = "loom"
        self.config_name = "nightly"
        self.duration_ms = 1234
        self.correlation_id = extra.get("correlation_id")
        self.diagnostics = extra.get("diagnostics", [])


class _StubContext:
    """Records how the entrypoint built and ran its Context."""

    instances: list[_StubContext] = []
    status = "success"
    raise_on_run: Exception | None = None
    raise_on_init: Exception | None = None

    def __init__(self, spark: object, project: object, **kwargs: Any) -> None:
        if _StubContext.raise_on_init is not None:
            raise _StubContext.raise_on_init
        self.spark = spark
        self.project = project
        self.kwargs = kwargs
        self.run_calls: list[tuple[str, dict[str, Any]]] = []
        self.project_root = "root"
        _StubContext.instances.append(self)

    def run(self, ref: str, **kwargs: Any) -> _Result:
        self.run_calls.append((ref, kwargs))
        if _StubContext.raise_on_run is not None:
            raise _StubContext.raise_on_run
        return _Result(_StubContext.status, correlation_id=kwargs.get("correlation_id"))


@pytest.fixture(autouse=True)
def stub(monkeypatch: pytest.MonkeyPatch) -> type[_StubContext]:
    _StubContext.instances = []
    _StubContext.status = "success"
    _StubContext.raise_on_run = None
    _StubContext.raise_on_init = None
    monkeypatch.setattr(cli, "Context", _StubContext)
    monkeypatch.setattr(cli, "_spark_session", lambda: "spark")
    return _StubContext


def _config_error(code: str = "C005") -> ConfigError:
    return ConfigError("bad", diagnostics=[diagnostic(code, "bad config", file="a.thread")])


class TestArguments:
    def test_builds_context_and_runs(self, capsys: pytest.CaptureFixture[str]) -> None:
        code = cli.main(
            [
                "run",
                "looms/nightly.loom",
                "--project",
                "sales",
                "--workspace",
                "ws",
                "--lakehouse",
                "lh",
                "--params",
                '{"region": "emea"}',
                "--mode",
                "validate",
                "--correlation-id",
                "job-1",
                "--tags",
                "a,b",
                "--tags",
                "c",
            ]
        )
        assert code == 0
        [ctx] = _StubContext.instances
        assert ctx.spark == "spark" and ctx.project == "sales"
        assert ctx.kwargs == {"params": {"region": "emea"}, "workspace": "ws", "lakehouse": "lh"}
        [(ref, kwargs)] = ctx.run_calls
        assert ref == "looms/nightly.loom"
        assert kwargs["mode"] == "validate"
        assert kwargs["correlation_id"] == "job-1"
        assert kwargs["tags"] == ["a", "b", "c"]
        assert kwargs["threads"] is None
        out = capsys.readouterr().out
        assert "success" in out and "loom:nightly" in out and "job-1" in out

    def test_params_from_file(self, tmp_path: Path) -> None:
        params = tmp_path / "params.json"
        params.write_text(json.dumps({"run_date": "2026-11-28"}))
        assert cli.main(["run", "a.loom", "--project", "p", "--params", f"@{params}"]) == 0
        assert _StubContext.instances[0].kwargs["params"] == {"run_date": "2026-11-28"}

    @pytest.mark.parametrize(
        "argv",
        [
            ["run", "a.loom", "--project", "p", "--params", "[1, 2]"],
            ["run", "a.loom", "--project", "p", "--params", "{not json"],
            ["run", "a.loom", "--project", "p", "--params", "@/no/such/file.json"],
            ["run", "a.loom", "--project", "p", "--mode", "explode"],
            ["run", "a.loom", "--project", "p", "--tags", "a", "--threads", "b"],
            ["run", "a.loom"],
            ["nope"],
            [],
        ],
    )
    def test_usage_errors_exit_2(self, argv: list[str]) -> None:
        assert cli.main(argv) == 2
        assert all(not c.run_calls for c in _StubContext.instances)

    @pytest.mark.parametrize(
        ("flag", "expected"),
        [([], None), (["--orphan-warps"], True), (["--no-orphan-warps"], False)],
    )
    def test_orphan_warps_flag(self, flag: list[str], expected: bool | None) -> None:
        cli.main(["run", "a.loom", "--project", "p", "--mode", "validate", *flag])
        assert _StubContext.instances[0].run_calls[0][1]["orphan_warps"] is expected


class TestExitCodes:
    @pytest.mark.parametrize(
        ("status", "flags", "code"),
        [
            ("success", [], 0),
            ("failure", [], 1),
            ("partial", [], 3),
            ("partial", ["--allow-partial"], 0),
            ("failure", ["--allow-partial"], 1),
        ],
    )
    def test_status_maps_to_code(self, status: str, flags: list[str], code: int) -> None:
        _StubContext.status = status
        assert cli.main(["run", "a.loom", "--project", "p", *flags]) == code

    def test_validate_failure_is_config_error(self) -> None:
        _StubContext.status = "failure"
        assert cli.main(["run", "a.loom", "--project", "p", "--mode", "validate"]) == 4

    def test_config_error_on_run_is_4_and_prints_codes(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _StubContext.raise_on_run = _config_error("C005")
        assert cli.main(["run", "a.loom", "--project", "p"]) == 4
        assert "C005" in capsys.readouterr().err

    def test_config_error_building_context_is_4(self) -> None:
        _StubContext.raise_on_init = _config_error("C209")
        assert cli.main(["run", "a.loom", "--project", "p"]) == 4

    def test_bad_context_arguments_are_usage_errors(self) -> None:
        _StubContext.raise_on_init = TypeError("bad combination")
        assert cli.main(["run", "a.loom", "--project", "p"]) == 2

    @pytest.mark.parametrize("error", [ValueError("bad row"), TypeError("bad arg deep down")])
    def test_value_or_type_error_during_run_is_1(self, error: Exception) -> None:
        _StubContext.raise_on_run = error
        assert cli.main(["run", "a.loom", "--project", "p"]) == 1

    def test_unexpected_error_is_1(self, capsys: pytest.CaptureFixture[str]) -> None:
        _StubContext.raise_on_run = RuntimeError("session lost")
        assert cli.main(["run", "a.loom", "--project", "p"]) == 1
        assert "session lost" in capsys.readouterr().err


class TestStatusLine:
    @pytest.mark.parametrize("status", ["failure", "partial"])
    def test_outcome_is_the_last_stderr_line_when_not_success(
        self, status: str, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _StubContext.status = status
        cli.main(["run", "a.loom", "--project", "p"])
        out, err = capsys.readouterr()
        line = f"weevr: {status} loom:nightly in 1.2s"
        assert out.splitlines()[-1] == line
        assert err.splitlines()[-1] == line

    def test_the_status_line_follows_the_runs_own_stdout_lines(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """The stdout sink writes while the run runs; the status line is still the last line."""
        run = _StubContext.run

        def _streaming(self: _StubContext, ref: str, **kwargs: Any) -> _Result:
            print('{"event_name": "run_completed"}')
            return run(self, ref, **kwargs)

        monkeypatch.setattr(_StubContext, "run", _streaming)
        cli.main(["run", "a.loom", "--project", "p"])
        lines = capsys.readouterr().out.splitlines()
        assert lines == ['{"event_name": "run_completed"}', "weevr: success loom:nightly in 1.2s"]

    def test_success_writes_nothing_to_stderr(self, capsys: pytest.CaptureFixture[str]) -> None:
        cli.main(["run", "a.loom", "--project", "p"])
        assert capsys.readouterr().err == ""


class TestListParams:
    def test_prints_manifest_without_running(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from weevr.config.manifest_types import ManifestParam, ParamManifest

        manifest = ParamManifest(
            executable="nightly",
            kind="loom",
            file="looms/nightly.loom",
            declared=(
                ManifestParam("region", "string", True, None, None, "weevr.yaml", "/params/region"),
            ),
            invoker_required=(),
            undeclared_used=(),
        )
        seen: list[Any] = []

        def fake_manifest(path: Any, *, project_root: Any) -> ParamManifest:
            seen.append((path, project_root))
            return manifest

        monkeypatch.setattr(cli, "param_manifest", fake_manifest)
        monkeypatch.setattr(cli, "_join", lambda root, ref: f"{root}/{ref}")
        assert cli.main(["run", "looms/nightly.loom", "--project", "p", "--list-params"]) == 0
        assert seen == [("root/looms/nightly.loom", "root")]
        assert not _StubContext.instances[0].run_calls
        printed = json.loads(capsys.readouterr().out)
        assert printed["executable"] == "nightly"
        assert printed["declared"][0]["name"] == "region"


def test_no_console_script_is_declared() -> None:
    """weevr-cli owns the `weevr` command; the engine ships the module form only."""
    root = Path(__file__).resolve().parents[2]
    for pyproject in root.glob("packages/*/pyproject.toml"):
        assert "[project.scripts]" not in pyproject.read_text()


def test_module_form_exits_with_the_code() -> None:
    """``python -m weevr`` exits with main()'s code (a usage error needs no Spark)."""
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, "-m", "weevr", "run", "a.loom"], capture_output=True, text=True
    )
    assert result.returncode == 2
    assert "--project" in result.stderr
