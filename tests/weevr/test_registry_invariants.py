"""Connections reach the engine one way: a scoped ConnectionRegistry.

No function in either wheel takes a ``connections`` dict (the registry's own
constructor aside), and connections merge across tiers only in the load-time
cascade, never again at run time.
"""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[2] / "packages"
SOURCES = sorted(PACKAGES.glob("*/src/weevr/**/*.py"))

# The registry is built from a connections mapping; nothing else takes one.
CONNECTIONS_PARAM_ALLOWED = {
    ("weevr/config/connection_registry.py", "__init__"),
    ("weevr/config/connection_registry.py", "_frozen"),
}
# The load-time cascade: the thread cascade and the tree's effective registries.
MERGE_ALLOWED = {"weevr/config/inheritance.py", "weevr/config/document.py"}


def _relative(path: Path) -> str:
    return path.as_posix().split("/src/", 1)[1]


def _functions(tree: ast.AST) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    return [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)]


def test_sources_found() -> None:
    assert len(SOURCES) > 50


def test_no_function_takes_a_connections_parameter() -> None:
    found = []
    for path in SOURCES:
        for fn in _functions(ast.parse(path.read_text())):
            args = fn.args
            names = {a.arg for a in [*args.posonlyargs, *args.args, *args.kwonlyargs]}
            if (
                "connections" in names
                and (_relative(path), fn.name) not in CONNECTIONS_PARAM_ALLOWED
            ):
                found.append(f"{_relative(path)}:{fn.lineno} {fn.name}")
    assert found == []


def test_connections_merge_only_at_load() -> None:
    found = []
    for path in SOURCES:
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
            if name == "merge_connections" and _relative(path) not in MERGE_ALLOWED:
                found.append(f"{_relative(path)}:{node.lineno}")
    assert found == []
