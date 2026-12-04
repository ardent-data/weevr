"""Dual-install smoke for the federated weevr / weevr-core wheels.

Builds both wheels via ``uv build --all-packages``, installs them into
two isolated venvs, and exercises the documented public import paths in
each mode:

* ``weevr-core`` alone — the validation-API persona used by tooling
  (weevr-cli, docs generation) that wants the Pydantic models, the
  config resolver, the planner graph, and the telemetry contracts
  without paying for PySpark. Submodule paths
  (``from weevr.config import load_config``, ``from weevr.model.thread
  import Thread``, etc.) must resolve. Top-level lazy imports
  (``from weevr import Context``) MUST NOT — the engine wheel is not
  installed and the namespace package has no ``weevr/__init__.py``.
  Crucially, no validator or model module may pull in PySpark
  transitively; if it does, the carve-out is leaking and the
  weevr-cli unblock regresses.

Every mode runs on the Python of each supported Fabric runtime: 3.13
(Runtime 2.0).

* ``weevr`` (full) — the existing ``pip install weevr`` UX without
  PySpark in the venv (PySpark is a runtime requirement of the engine
  but not a declared install dependency, matching the user-facing
  install model). The full install must still expose every pure
  validation path and the lazy ``Context`` accessor as a name
  (resolution to ``weevr.context.Context`` is deferred until accessed).

The test is gated by the ``install_smoke`` marker so the slow venv
churn does not run in the default suite. CI's release workflow runs
``pytest -m install_smoke`` as a pre-publish gate.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from documents import write_document, write_project

REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# Pure-Python imports that must work in BOTH install modes. These touch
# only weevr-core's surface; nothing in this list runs through any
# Spark-bound __init__.py.
SHARED_IMPORTS = [
    "from weevr.config import load_config",
    "from weevr.config import load_resolved",
    "from weevr.model.thread import Thread",
    "from weevr.engine.planner import build_plan",
    "from weevr.engine.formatting import format_duration",
    "from weevr.engine.display import DAGDiagram, FlowDiagram",
    "from weevr.engine.result import LoomResult, ThreadResult, WeaveResult",
    "from weevr.telemetry.tree import RunTelemetry, ThreadNode",
    "from weevr.telemetry.payloads import GateResult, HookResult, LookupResult",
    "from weevr.reserved_words import resolve_effective_words",
]

# In core-only mode there is no top-level weevr/__init__.py (engine
# wheel ships it), so the lazy convenience accessors are unavailable.
CORE_ONLY_REJECTS = [
    "from weevr import Context",
]

# Full-install adds the lazy convenience accessors back. Touching the
# *name* must succeed (Phase A's PEP 562 stub holds the import lazy);
# accessing the attribute would resolve weevr.context which pulls in
# PySpark, so we deliberately stop at hasattr to keep the test
# self-contained without installing PySpark.
FULL_INSTALL_LAZY_NAMES = ["Context", "RunResult", "ExecutionMode", "LoadedConfig"]
# Python of each supported Fabric runtime, mapped to the PySpark that
# runtime ships (full-install mode only).
RUNTIME_PYSPARK = {
    "3.13": "pyspark==4.1.1",  # Runtime 2.0
}

FULL_INSTALL_PROBE = (
    "import weevr; "
    "missing = [n for n in " + repr(FULL_INSTALL_LAZY_NAMES) + " if n not in weevr.__all__]; "
    "assert not missing, f'missing from __all__: {missing}'"
)


def _build_wheels(dist_dir: Path) -> tuple[Path, Path]:
    """Build both wheels into dist_dir; return (engine_wheel, core_wheel)."""
    if dist_dir.exists():
        shutil.rmtree(dist_dir)
    dist_dir.mkdir(parents=True)
    subprocess.run(
        ["uv", "build", "--all-packages", "-o", str(dist_dir)],
        cwd=REPO_ROOT,
        check=True,
    )
    engine = next(dist_dir.glob("weevr-*.whl"))
    core = next(dist_dir.glob("weevr_core-*.whl"))
    return engine, core


def _make_venv(venv_dir: Path, python_version: str) -> Path:
    """Create a venv for python_version at venv_dir; return its python interpreter."""
    subprocess.run(
        ["uv", "venv", "--python", python_version, str(venv_dir)],
        check=True,
    )
    return venv_dir / "bin" / "python"


def _pip_install(python: Path, *args: str) -> None:
    env = os.environ.copy()
    env["VIRTUAL_ENV"] = str(python.parent.parent)
    subprocess.run(
        ["uv", "pip", "install", "--python", str(python), *args],
        check=True,
        env=env,
    )


def _run_imports(python: Path, statements: list[str], *, expect_ok: bool) -> None:
    for stmt in statements:
        result = subprocess.run(
            [str(python), "-c", stmt],
            capture_output=True,
            text=True,
        )
        if expect_ok:
            assert result.returncode == 0, (
                f"Expected import to succeed: {stmt!r}\n"
                f"stdout: {result.stdout}\nstderr: {result.stderr}"
            )
        else:
            assert result.returncode != 0, (
                f"Expected import to FAIL but it succeeded: {stmt!r}\nstdout: {result.stdout}"
            )


@pytest.fixture(scope="module")
def wheels(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    # When WEEVR_SMOKE_DIST is set (the release workflow exports the
    # build job's dist/ directory), reuse those wheels so the smoke
    # test exercises the exact artifacts the publish step will upload.
    # Otherwise build a fresh pair into a temp directory.
    prebuilt = os.environ.get("WEEVR_SMOKE_DIST")
    if prebuilt:
        dist = Path(prebuilt).resolve()
        if not dist.is_dir():
            raise RuntimeError(
                f"WEEVR_SMOKE_DIST={prebuilt!r} does not point to an existing directory"
            )
        engine = next(dist.glob("weevr-*.whl"))
        core = next(dist.glob("weevr_core-*.whl"))
        return engine, core
    dist = tmp_path_factory.mktemp("dist")
    return _build_wheels(dist)


@pytest.fixture(params=sorted(RUNTIME_PYSPARK))
def python_version(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.mark.install_smoke
def test_core_only_install(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """``pip install weevr-core`` exposes every pure-Python validation path."""
    _, core = wheels
    venv = tmp_path / "core_only"
    python = _make_venv(venv, python_version)
    _pip_install(python, str(core))

    _run_imports(python, SHARED_IMPORTS, expect_ok=True)
    _run_imports(python, CORE_ONLY_REJECTS, expect_ok=False)


@pytest.mark.install_smoke
def test_core_only_install_quiet_with_unrelated_src(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """An unrelated ``src`` directory on the path doesn't trigger the partial-workspace warning."""
    _, core = wheels
    python = _make_venv(tmp_path / "core_only_unrelated_src", python_version)
    _pip_install(python, str(core))
    unrelated = tmp_path / "unrelated" / "src"
    unrelated.mkdir(parents=True)
    result = subprocess.run(
        [str(python), "-W", "error:weevr federated namespace", "-c", "import weevr.config"],
        env={**os.environ, "PYTHONPATH": str(unrelated)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.install_smoke
def test_core_only_install_does_not_pull_pyspark(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """No core-only import path may transitively load PySpark."""
    _, core = wheels
    venv = tmp_path / "core_only_no_pyspark"
    python = _make_venv(venv, python_version)
    _pip_install(python, str(core))

    statements = [
        "import weevr.model",
        "import weevr.config",
        "from weevr.config import load_config",
        "import sys; assert 'pyspark' not in sys.modules",
    ]
    _run_imports(python, statements, expect_ok=True)


_SMOKE_THREAD = """\
config_version: "2.0"
sources:
  data:
    type: delta
    alias: raw.{name}
target:
  alias: out.{name}
"""

_SMOKE_LOAD = """\
import sys
from pathlib import Path

from weevr.config import load_resolved

root = Path(sys.argv[1])
weave = load_resolved(root / "w.weave", project_root=root)
threads = weave.document.weave_threads()
assert list(threads["w"]) == ["a", "b"], threads
assert [p.execution_order for p in weave.execution_plan] == [[["a"], ["b"]]]

loom = load_resolved(root / "l.loom", project_root=root)
assert list(loom.document.weaves()) == ["w"]
assert [p.weave_name for p in loom.execution_plan] == ["w"]
assert weave.validate_plans() == ()
assert loom.validate_plans() == ()

assert "pyspark" not in sys.modules
"""


@pytest.mark.install_smoke
def test_core_only_install_loads_resolved_children(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """``load_resolved`` loads, plans, and validates a weave and a loom in a core-only install."""
    _, core = wheels
    python = _make_venv(tmp_path / "core_only_load", python_version)
    _pip_install(python, str(core))

    project = write_project(tmp_path / "smoke.weevr", name="smoke")
    for name in ("a", "b"):
        write_document(project / f"{name}.thread", _SMOKE_THREAD.format(name=name))
    write_document(
        project / "w.weave",
        'config_version: "2.0"\nthreads:\n  - ref: a.thread\n'
        "  - ref: b.thread\n    dependencies: [a]\n",
    )
    write_document(project / "l.loom", 'config_version: "2.0"\nweaves:\n  - ref: w.weave\n')

    result = subprocess.run(
        [str(python), "-c", _SMOKE_LOAD, str(project)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"stdout: {result.stdout}\nstderr: {result.stderr}"


# Loads a whole project and prints everything the load produces as JSON:
# the document tree with each node's effective registries, the warnings,
# each weave's plan, and the plan issues.
_PROJECT_SUMMARY = """\
import json
import sys
from pathlib import Path

from weevr.config import InMemorySource, load_resolved

root = Path(sys.argv[1])
in_memory = len(sys.argv) > 2 and sys.argv[2] == "memory"
if in_memory:
    # A relative data path has no folder in memory (C314): give each the absolute path
    # the folder load resolves it to, so both loads describe the same data.
    data_dir = f"path: {root}/data/".encode()
    parts = {
        p.relative_to(root).as_posix(): p.read_bytes().replace(b"path: data/", data_dir)
        for p in root.rglob("*")
        if p.is_file()
    }
    source = InMemorySource(parts)
    loaded = load_resolved(source.join("forms.loom"), project_root=source)
else:
    loaded = load_resolved(root / "forms.loom", project_root=root)


def registries(scope):
    return {
        kind: {name: value.model_dump(mode="json") for name, value in registry.items()}
        for kind in ("lookups", "column_sets", "variables")
        if (registry := getattr(scope, kind)) is not None
    }


def node(doc):
    return {
        "kind": doc.kind,
        "name": doc.name,
        "model": doc.model.model_dump(mode="json"),
        "effective": registries(doc.effective),
        "children": [node(child) for child in doc.children.values()],
    }


summary = {
    "tree": node(loaded.document),
    "warnings": list(loaded.warnings),
    "plans": [
        [p.weave_name, p.execution_order, p.lookup_schedule]
        for p in loaded.execution_plan or []
    ],
    "issues": [[i.weave_name, i.message] for i in loaded.validate_plans()],
    "pyspark_loaded": "pyspark" in sys.modules,
}
text = json.dumps(summary, sort_keys=True)
if in_memory:
    text = text.replace('"memory:/"', '"<root>"').replace("memory:/", "<root>/")
print(text.replace(str(root), "<root>"))
"""

_AUDIT_CHAIN = """\
import sys
from pathlib import Path

from weevr.config import load_resolved

root = Path(sys.argv[1])
loaded = load_resolved(root / "w.weave", project_root=root)
print([d.node for d in loaded.diagnostics if d.code == "R150"], "pyspark" in sys.modules)
"""


@pytest.mark.install_smoke
def test_core_only_install_warns_about_chained_audit_columns(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """The chained-audit-columns warning is raised by a core-only load, with no PySpark."""
    _, core = wheels
    python = _make_venv(tmp_path / "core_only_audit_chain", python_version)
    _pip_install(python, str(core))

    project = write_project(tmp_path / "chain.weevr", name="chain")
    thread = (
        'config_version: "2.0"\nsources:\n  main: {{type: delta, alias: "{src}"}}\n'
        'target: {{alias: "{dst}"}}\n'
    )
    write_document(project / "up.thread", thread.format(src="raw.a", dst="silver.a"))
    write_document(project / "down.thread", thread.format(src="silver.a", dst="gold.a"))
    write_document(
        project / "w.weave",
        'config_version: "2.0"\nthreads: [{ref: up.thread}, {ref: down.thread}]\n'
        "defaults:\n  target:\n    audit_columns: {_loaded_at: current_timestamp()}\n",
    )

    result = subprocess.run(
        [str(python), "-c", _AUDIT_CHAIN, str(project)], capture_output=True, text=True
    )
    assert result.returncode == 0, f"stdout: {result.stdout}\nstderr: {result.stderr}"
    assert result.stdout.strip() == "['down'] False"


FORMS_PROJECT = REPO_ROOT / "tests" / "weevr" / "fixtures" / "load_parity" / "forms.weevr"


@pytest.mark.install_smoke
def test_core_only_install_loads_a_whole_project(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """A multi-weave loom with templates, lookups and column sets loads fully without Spark.

    The tree, effective registries, warnings, plans and plan issues in a
    core-only install match the same load in this (full) environment.
    """
    import json

    _, core = wheels
    python = _make_venv(tmp_path / "core_only_project", python_version)
    _pip_install(python, str(core))
    project = tmp_path / "forms.weevr"
    shutil.copytree(FORMS_PROJECT, project)

    def summary(interpreter: str) -> dict[str, object]:
        result = subprocess.run(
            [interpreter, "-c", _PROJECT_SUMMARY, str(project)],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, f"stdout: {result.stdout}\nstderr: {result.stderr}"
        return json.loads(result.stdout)

    core_only = summary(str(python))
    pyspark_loaded = core_only.pop("pyspark_loaded")
    assert pyspark_loaded is False
    full = summary(sys.executable)
    full.pop("pyspark_loaded")
    assert core_only == full
    assert len(core_only["plans"]) == 3  # type: ignore[arg-type]


@pytest.mark.install_smoke
def test_core_only_install_loads_a_project_from_parts(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """The same project held in memory loads identically in a core-only install."""
    import json

    _, core = wheels
    python = _make_venv(tmp_path / "core_only_parts", python_version)
    _pip_install(python, str(core))
    project = tmp_path / "forms.weevr"
    shutil.copytree(FORMS_PROJECT, project)

    def summary(mode: str) -> dict[str, object]:
        result = subprocess.run(
            [str(python), "-c", _PROJECT_SUMMARY, str(project), mode],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, f"stdout: {result.stdout}\nstderr: {result.stderr}"
        return json.loads(result.stdout)

    from_parts = summary("memory")
    pyspark_loaded = from_parts.pop("pyspark_loaded")
    assert pyspark_loaded is False
    from_folder = summary("folder")
    from_folder.pop("pyspark_loaded")
    assert from_parts == from_folder


@pytest.mark.install_smoke
def test_full_install(
    wheels: tuple[Path, Path],
    tmp_path: Path,
    python_version: str,
) -> None:
    """``pip install weevr`` (engine + core + PySpark) keeps every pure path."""
    engine, core = wheels
    venv = tmp_path / "full"
    python = _make_venv(venv, python_version)
    # Install both wheels at once so pip resolves the engine's pinned
    # weevr-core dependency to the local core wheel rather than PyPI.
    # PySpark is not a declared install dependency of weevr — Microsoft
    # Fabric provides it at runtime — but exercising weevr.engine.*
    # eagerly-imported submodules requires it, so install the version
    # that runtime ships.
    _pip_install(
        python,
        str(engine),
        str(core),
        RUNTIME_PYSPARK[python_version],
    )

    _run_imports(python, SHARED_IMPORTS, expect_ok=True)
    _run_imports(python, [FULL_INSTALL_PROBE], expect_ok=True)
