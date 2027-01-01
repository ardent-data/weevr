"""Every cast weevr generates gives one result whatever the session's ANSI mode.

Spark's ``cast`` nulls a value it can't cast with ANSI mode off and raises with it on. A
cast in the engine is therefore a ``try_cast``, a :class:`CastChecks` cast, or one of the
reviewed ones below, which can't meet such a value.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import weevr.operations

ENGINE = Path(str(weevr.operations.__file__)).parents[1]
SESSION_DEPENDENT = {"cast", "to_timestamp", "to_date", "to_number"}

SAFE = {
    ("operations/dimension.py", "_with_soft_delete_column"): "a boolean setting",
    ("operations/hashing.py", "_apply_hash"): "text of a number or hex digest",
    ("operations/hashing.py", "_with_length"): "text of a length",
    ("operations/key_rendering.py", "_java_decimal_text"): "text of an exponent",
    ("operations/key_rendering.py", "_plain_cast"): "a decimal of that type, and its text",
    (
        "operations/key_rendering.py",
        "render_canonical",
    ): "text; decimals it could write in scientific form are written out before",
    (
        "operations/key_rendering.py",
        "render_legacy",
    ): "text; decimals it could write in scientific form are written out before",
    ("operations/pipeline/null_handling.py", "_fill_literal"): "an ISO date from a date value",
    ("operations/readers.py", "build_watermark_filter"): "text the state layer has checked",
    ("operations/readers.py", "_read_cdf_snapshot"): "a commit version",
    ("operations/readers.py", "_read_raw"): "dates parsed before",
    ("operations/stored_keys.py", "_telling_rows"): "text, to tell seeded keys apart",
    ("operations/type_fit.py", "conformed"): "a type that holds every value of the other",
    ("operations/writers.py", "_execute_merge"): "a boolean setting",
    ("operations/writers.py", "write_target"): "a boolean setting",
    ("operations/writers.py", "execute_cdc_merge"): "a boolean setting",
    ("state/hwm.py", "_checked_cast"): "text Spark was asked about first",
    ("state/hwm.py", "_parsed_literal"): "a Python integer",
}
"""Where a session-dependent call is, and why no value it meets can fail."""


def _is_typed_null(call: ast.Call) -> bool:
    """Whether a call is ``F.lit(None).cast(...)``."""
    source = call.func.value if isinstance(call.func, ast.Attribute) else None
    return (
        isinstance(source, ast.Call)
        and isinstance(source.func, ast.Attribute)
        and source.func.attr == "lit"
        and isinstance(source.args[0], ast.Constant)
        and source.args[0].value is None
    )


def _calls(tree: ast.AST, inside: str = "<module>") -> list[tuple[str, ast.Call]]:
    """Every call, with the outermost function it is in."""
    found: list[tuple[str, ast.Call]] = []
    for node in ast.iter_child_nodes(tree):
        name = inside
        if isinstance(node, ast.FunctionDef) and inside == "<module>":
            name = node.name
        if isinstance(node, ast.Call):
            found.append((name, node))
        found += _calls(node, name)
    return found


def _session_dependent() -> set[tuple[str, str]]:
    found = set()
    for path in sorted(ENGINE.rglob("*.py")):
        for function, call in _calls(ast.parse(path.read_text())):
            name = call.func.attr if isinstance(call.func, ast.Attribute) else None
            if name in SESSION_DEPENDENT and call.args and not _is_typed_null(call):
                found.add((path.relative_to(ENGINE).as_posix(), function))
    return found


def test_the_engines_sources_were_found() -> None:
    assert (ENGINE / "operations" / "safe_cast.py").exists()


def test_no_cast_depends_on_the_session() -> None:
    unreviewed = _session_dependent() - set(SAFE)
    assert not unreviewed, "use try_cast or CastChecks, or add the site to SAFE with a reason"


def test_every_reviewed_site_still_has_one() -> None:
    assert set(SAFE) - _session_dependent() == set()


def test_generated_sql_casts_only_nulls() -> None:
    pattern = re.compile(r"(?<!TRY_)\bCAST\((?!NULL )")
    found = {
        (path.relative_to(ENGINE).as_posix(), line.strip())
        for path in ENGINE.rglob("*.py")
        for line in path.read_text().splitlines()
        if pattern.search(line)
    }
    # Text of a key, compared with seeded keys.
    assert {name for name, _ in found} == {"operations/dimension.py"}, found
