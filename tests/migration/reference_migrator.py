"""Reference implementation of the v1 → v2 migration rules.

Implements ``docs/reference/migration-rules.md`` exactly, as line edits on
the document text, so the rules can be proven against the fixture golden.
It is test code: neither wheel ships migration code, and weevr-cli
implements the same rules independently.
"""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

# Deliberately independent of weevr.config.parser: a standalone reference for weevr-cli.
KIND_BY_SUFFIX = {".thread": "thread", ".weave": "weave", ".loom": "loom", ".warp": "warp"}
YAML_SUFFIXES = (".yaml", ".yml")
KINDS = ("thread", "weave", "loom", "warp", "params")
BOM = "\ufeff"

_LINE = re.compile(r"(?P<body>[^\r\n]*)(?P<eol>\r\n|\n|\r|\Z)")
_ROOT_KEY = re.compile(r"^(?P<key>[A-Za-z_][\w-]*)\s*:(?:\s|$)")
_V1_VERSION = r"\"1\.\d+\"|'1\.\d+'|1\.\d+"
_VERSION_LINE = re.compile(
    rf"^(?P<lead>\s*(?:-\s+)?config_version\s*:\s*)(?P<value>{_V1_VERSION})(?P<rest>(?:\s+#.*)?\s*)$"
)
_DASH = re.compile(r"^(?P<indent> *)-(?P<gap>\s+|$)")
_SCALAR_ITEM = re.compile(
    r"^(?P<lead> *-\s+)(?P<value>\"[^\"]*\"|'[^']*'|[^#\s][^#]*?)(?P<rest>(?:\s+#.*)?)$"
)
_NAME_KEY = re.compile(
    r"^name(?P<sep>\s*:\s*)(?P<value>\"[^\"]*\"|'[^']*'|[^#\s][^#]*?)(?P<rest>(?:\s+#.*)?)$"
)
_BLOCK_SCALAR = re.compile(
    r"^(?P<lead> *(?:-\s+)*)(?P<key>[^\s#-][^#]*?:\s+)?[|>][-+0-9]*\s*(?:#.*)?$"
)
_MARKER = re.compile(r"^---(\s|$)")
_PLAIN_REF = re.compile(r"^[A-Za-z0-9_./-]+$")
_NAME_UNSAFE = re.compile(r"[^A-Za-z0-9_]")

NAMESPACES = ("param", "fabric", "var", "run", "thread", "weave", "loom")
FABRIC_KEYS = ("workspace_id", "lakehouse_id", "workspace_name")
_REFERENCE = re.compile(r"\$\{([^}:]+?)(?::-(.*?))?\}")
_DEFAULTS_HEADER = re.compile(r"^defaults\s*:\s*(#.*)?$")
_PARAMS_HEADER = re.compile(r"^params\s*:\s*(#.*)?$")
_DEFAULT_ENTRY = re.compile(
    r"^(?P<key>[A-Za-z_][\w-]*)\s*:\s+"
    r"(?P<value>\"[^\"]*\"|'[^']*'|\[[^\]#]*\]|[^#\s\[{|>&*!\"'][^#]*?)"
    r"(?P<rest>(?:\s+#.*)?)\s*$"
)


def _split(text: str) -> list[tuple[str, str]]:
    """Split text into (body, line ending) pairs on ``\\r\\n``, ``\\n`` and ``\\r`` only."""
    return [
        (match["body"], match["eol"])
        for match in _LINE.finditer(text)
        if match["body"] or match["eol"]
    ]


def _is_v1_version(value: Any) -> bool:
    if isinstance(value, str):
        return re.fullmatch(r"1\.\d+", value) is not None
    return isinstance(value, float) and int(value) == 1


def _yaml_kind(raw: dict[str, Any]) -> str | None:
    """Detect a .yaml/.yml document's kind in v1's order (rule 1)."""
    if raw.get("type") in KINDS:
        return raw["type"]
    if "weaves" in raw:
        return "loom"
    if "threads" in raw:
        return "weave"
    if "sources" in raw or "target" in raw:
        return "thread"
    if "config_version" in raw and len(raw) > 1:
        return "params"
    return None


def _is_preamble(body: str) -> bool:
    """A blank, comment, directive or ``---`` line above the first root key."""
    stripped = body.strip()
    return not stripped or stripped.startswith(("#", "%")) or _MARKER.match(body) is not None


def _is_comment_or_blank(body: str) -> bool:
    stripped = body.strip()
    return not stripped or stripped.startswith("#")


def _ref_text(name: str) -> str:
    ref = f"{name}.weave"
    return ref if _PLAIN_REF.match(ref) else json.dumps(ref)


def _rewrite_weave_entries(
    lines: list[tuple[str, str]], entries: list[Any], weave_exists: Callable[[str], bool]
) -> set[int]:
    """Rule 4: rewrite plain-string and name-only loom entries in place.

    Returns:
        The indices of the entries rewritten.
    """
    rewritten: set[int] = set()
    start = next(
        (i for i, (body, _) in enumerate(lines) if re.match(r"^weaves\s*:\s*(#.*)?$", body)),
        None,
    )
    if start is None:
        return rewritten
    end = start + 1
    while end < len(lines):
        body = lines[end][0]
        if body[:1] not in ("", " ", "-") and not _is_comment_or_blank(body):
            break
        end += 1
    dashes = [
        (i, len(match["indent"]))
        for i in range(start + 1, end)
        if not _is_comment_or_blank(lines[i][0]) and (match := _DASH.match(lines[i][0]))
    ]
    if not dashes:
        return rewritten
    item_indent = dashes[0][1]
    items = [i for i, indent in dashes if indent == item_indent]
    if len(items) != len(entries):
        return rewritten
    bounds = [*items[1:], end]
    for position, (entry, first, stop) in enumerate(zip(entries, items, bounds, strict=True)):
        if isinstance(entry, str):
            if not weave_exists(entry):
                continue
            body, eol = lines[first]
            match = _SCALAR_ITEM.match(body)
            if match:
                lines[first] = (f"{match['lead']}ref: {_ref_text(entry)}{match['rest']}", eol)
                rewritten.add(position)
            continue
        if not (
            isinstance(entry, dict)
            and isinstance(entry.get("name"), str)
            and "ref" not in entry
            and set(entry) <= {"name", "condition"}
            and weave_exists(entry["name"])
        ):
            continue
        dash = _DASH.match(lines[first][0])
        assert dash is not None
        key_col = item_indent + 1 + len(dash["gap"])
        if not lines[first][0][key_col:].strip():
            # "-" alone on its line: the keys start on the next content line.
            content = [b for b, _ in lines[first + 1 : stop] if not _is_comment_or_blank(b)]
            if not content:
                continue
            key_col = len(content[0]) - len(content[0].lstrip(" "))
        for index in range(first, stop):
            body, eol = lines[index]
            if index != first and body[:key_col].strip():
                continue
            match = _NAME_KEY.match(body[key_col:])
            if match:
                ref = _ref_text(entry["name"])
                lines[index] = (f"{body[:key_col]}ref{match['sep']}{ref}{match['rest']}", eol)
                rewritten.add(position)
                break
    return rewritten


def _scalar_content(lines: list[tuple[str, str]]) -> set[int]:
    """The indices of lines inside block scalars (``key: |`` / ``key: >`` content)."""
    inside: set[int] = set()
    opener: int | None = None
    for index, (body, _) in enumerate(lines):
        indent = len(body) - len(body.lstrip(" "))
        if opener is not None and (not body.strip() or indent > opener):
            inside.add(index)
            continue
        opener = None
        match = _BLOCK_SCALAR.match(body)
        if match:
            lead = match["lead"]
            opener = len(lead) if match["key"] else lead.rstrip().rfind("-")
    return inside


def _bump(node: Any) -> None:
    if isinstance(node, dict) and _is_v1_version(node.get("config_version")):
        node["config_version"] = "2.0"


def _expected(
    raw: dict[str, Any],
    kind: str,
    rewritten: set[int],
    tiers: Sequence[Tier],
    converted: tuple[list[tuple[str, str]], set[str]] | None,
) -> dict[str, Any]:
    """The parsed document the rules must produce, to check the line edits against."""
    expected = _rewrite_tree(copy.deepcopy(raw), tiers)
    _move_audit_tree(expected)
    _move_logging_tree(expected)
    _pin_tree(expected)
    if converted:
        _convert_tree(expected, *converted)
    if raw.get("type") in KINDS:
        del expected["type"]
    expected.setdefault("kind", kind)
    _bump(expected)
    threads = expected.get("threads")
    for thread in threads if isinstance(threads, list) else ():
        _bump(thread)
    weaves = expected.get("weaves")
    entries: list[Any] = weaves if isinstance(weaves, list) else []
    for position, weave in enumerate(entries):
        if position in rewritten:
            if isinstance(weave, str):
                entries[position] = {"ref": f"{weave}.weave"}
            else:
                body = {key: value for key, value in weave.items() if key != "name"}
                entries[position] = {**body, "ref": f"{weave['name']}.weave"}
            continue
        _bump(weave)
        inline_threads = weave.get("threads") if isinstance(weave, dict) else None
        for thread in inline_threads if isinstance(inline_threads, list) else ():
            _bump(thread)
    return expected


@dataclass(frozen=True)
class Tier:
    """What one document of a scope chain contributes to classifying a reference.

    Attributes:
        file: The document's path relative to the project root.
        declared: Names declared in a ``params:`` block, at the root or inline.
        defaults: Root ``defaults:`` keys rule 8 can convert: a one-line scalar
            (or one-line list of strings) in a block ``defaults:``, in a document
            whose root ``params:`` is absent or a block mapping.
        schema_drift: What its ``defaults.target`` passes down for that setting.
        on_drift: Likewise.
    """

    file: str
    declared: frozenset[str] = frozenset()
    defaults: frozenset[str] = frozenset()
    schema_drift: str | None = None
    on_drift: str | None = None


@dataclass(frozen=True)
class Rewrite:
    """One bare reference and the rule that rewrote it.

    Attributes:
        file: The document's path relative to the project root.
        line: The 1-based line of the reference in the v1 document.
        reference: The reference as written.
        result: The reference as rewritten.
        rule: The page's rule that classified the name: 7 (declared), 8 (a
            ``defaults:`` key), 9 (a Fabric key) or 10 (fallback). A dotted name
            is classified by its first segment, so it never has rule 9.
        dotted: Whether the name was dotted (the page's "Dotted names").
    """

    file: str
    line: int
    reference: str
    result: str
    rule: int
    dotted: bool


# ---------------------------------------------------------------------------
# Rule 14: the option and key vocabulary
# ---------------------------------------------------------------------------

ANY = "*"
"""A path segment matching any one mapping key or list index."""


@dataclass(frozen=True)
class Rename:
    """One row of the page's rename table.

    Attributes:
        path: Where the setting sits in a config scope; ``*`` matches any one
            key or list index.
        key: Its new key; ``None`` keeps the old one.
        values: Its option values that changed, old to new.
        review: Values whose meaning a reader should check, among ``values``.
        kept: Values that stay, stated because the key they belong to changes.
    """

    path: tuple[str, ...]
    key: str | None = None
    values: Mapping[str, str] = field(default_factory=dict)
    review: frozenset[str] = frozenset()
    kept: tuple[str, ...] = ()


_STOP = {"error": "abort"}
_NAMING = (
    Rename(("on_collision",), values=_STOP),
    Rename(("reserved_words", "strategy"), values={**_STOP, "drop": "discard"}),
    Rename(("reserved_words", "fallback"), values={**_STOP, "drop": "discard"}),
)
_RESOLVE = (
    Rename(("on_invalid",), key="invalid_value"),
    Rename(("on_unknown",), key="unknown_value"),
    Rename(("on_duplicate",), values=_STOP),
)
_STEPS = (
    Rename(
        ("map", "unmapped"),
        key="on_unmapped",
        values={"null": "set_null", "validate": "warn"},
        kept=("keep",),
    ),
    Rename(("map", "on_null"), key="null_value"),
    Rename(("map", "target"), key="output_column"),
    Rename(("concat", "target"), key="output_column"),
    Rename(("format", ANY, "on_short"), values={"null": "set_null"}),
    Rename(("format", "columns", ANY, "on_short"), values={"null": "set_null"}),
    Rename(("string_ops", "on_empty"), values=_STOP),
    Rename(("date_ops", "on_empty"), values=_STOP),
    *(replace(r, path=("resolve", *r.path)) for r in _RESOLVE),
    *(replace(r, path=("resolve", "batch", ANY, *r.path)) for r in _RESOLVE),
)

RENAMES: tuple[Rename, ...] = (
    Rename(("validations", ANY, "rule"), key="expr"),
    Rename(("assertions", ANY, "expression"), key="expr"),
    Rename(
        ("assertions", ANY, "severity"),
        values={"fatal": "error"},
        review=frozenset({"fatal"}),
    ),
    Rename(("column_sets", ANY, "on_unmapped"), values={**_STOP, "pass_through": "keep"}),
    Rename(("column_sets", ANY, "on_extra"), values=_STOP),
    Rename(("column_sets", ANY, "on_failure"), values={"skip": "ignore"}),
    *(replace(r, path=("naming", *r.path)) for r in _NAMING),
    *(replace(r, path=("target", "naming", *r.path)) for r in _NAMING),
    *(replace(r, path=("steps", ANY, *r.path)) for r in _STEPS),
    *(replace(r, path=("with", ANY, "steps", ANY, *r.path)) for r in _STEPS),
    Rename(("write", "on_no_match_source"), values={"delete": "hard_delete"}),
    Rename(("target", "columns", ANY, "drop"), key="discard"),
    Rename(
        ("target", "warp_enforcement"),
        key="on_warp_violation",
        values={"enforce": "abort", "off": "ignore"},
        kept=("warn",),
    ),
)
"""The renames that change one key or one value, by where they sit in a scope.

A scope is a document root, a ``defaults:`` block, or an inline thread or weave.
The four settings that change shape are handled by :func:`_reshape`.
"""

_RULE_ACTIONS = {
    "info": {"on_failure": "warn", "severity": "info"},
    "warn": {"on_failure": "warn"},
    "error": {"on_failure": "quarantine"},
    "fatal": {"on_failure": "abort"},
}
"""A v1 validation rule's ``severity``, and what says the same in v2."""

_NESTED_SCOPES = (("defaults",), ("threads", ANY), ("weaves", ANY))
_REVIEWED_POLICY = "continue"


@dataclass(frozen=True)
class Review:
    """A setting rule 14 changed that never did what its name says.

    Attributes:
        file: The document's path relative to the project root.
        setting: The setting's path in the document.
        old: Its v1 value.
        new: Its v2 value.
    """

    file: str
    setting: str
    old: str
    new: str


@dataclass(frozen=True)
class Parameterized:
    """A setting whose words changed and whose value is a reference: check what supplies it.

    The migration reads no param values. Whatever supplies this one (a param's
    default, a params file, a pin, a runtime param) may still hold a v1 word.

    Attributes:
        file: The document's path relative to the project root.
        setting: The setting's path in the document.
        value: Its value, with references already rewritten.
        migrated: Whether the document was migrated. A validation rule's
            ``severity`` always leaves it as v1: it has no v2 form until its
            value is known.
    """

    file: str
    setting: str
    value: str
    migrated: bool = True


@dataclass(frozen=True)
class SplitDrift:
    """``schema_drift`` and ``on_drift`` that decide together from different documents.

    Neither document says enough on its own, so the one reported stays v1.

    Attributes:
        file: The document left as v1, relative to the project root.
        setting: The setting it holds.
        value: That setting's value.
        other_file: The document holding the other setting.
        other_value: The other setting's value there.
    """

    file: str
    setting: str
    value: str
    other_file: str
    other_value: str


@dataclass
class _Found:
    """What rule 14 came across that a reader should look at."""

    reviews: list[Review] = field(default_factory=list)
    parameterized: list[Parameterized] = field(default_factory=list)
    split: list[SplitDrift] = field(default_factory=list)


_STRICT_COLUMNS = {"error": "abort", "warn": "discard", "ignore": "discard"}
_DRIFT_COLUMNS = {"adaptive": "add", "lenient": "discard"}
_DRIFT_KEYS = ("schema_drift", "on_drift")

DriftPlan = dict[tuple[str, ...], str | None]
"""By the path of a ``target`` holding an old drift key: its ``drift.columns``, or ``None``
when the key it holds was never read and only has to go."""


def _drift_plan(tree: dict[str, Any], above: Sequence[Tier], found: _Found) -> DriftPlan:
    """What each ``target`` with ``schema_drift`` or ``on_drift`` becomes.

    The two keys cascaded separately, so each is looked up at the target, then in the
    scopes of this document around it, then in the documents above. A setting that needs
    a document above is reported and gets no entry.
    """
    plan: DriftPlan = {}

    def settle(target: Any, path: tuple[str, ...], drift: Any, action: Any) -> None:
        if not isinstance(target, dict) or not any(key in target for key in _DRIFT_KEYS):
            return

        def unread(key: str, value: Any) -> None:
            at = ".".join((*path, key))
            found.parameterized.append(Parameterized("", at, str(value), migrated=False))

        def split(key: str, other: Tier, value: Any) -> None:
            at = ".".join((*path, key))
            found.split.append(SplitDrift("", at, target[key], other.file, str(value)))

        mode, does = target.get("schema_drift", drift), target.get("on_drift", action)
        if mode is None:
            # Only on_drift here: it matters when a document above says strict.
            for tier in above:
                if tier.schema_drift is not None and tier.schema_drift not in _DRIFT_COLUMNS:
                    split("on_drift", tier, tier.schema_drift)
                    return
            plan[path] = None
        elif mode in _DRIFT_COLUMNS:
            plan[path] = _DRIFT_COLUMNS[mode] if "schema_drift" in target else None
        elif mode != "strict":
            unread("schema_drift", mode)
        elif does is None:
            for tier in above:
                if tier.on_drift is not None:
                    split("schema_drift", tier, tier.on_drift)
                    return
            plan[path] = _STRICT_COLUMNS["warn"]
        elif does in _STRICT_COLUMNS:
            plan[path] = _STRICT_COLUMNS[does]
        else:
            unread("on_drift", does)

    def visit(scope: Any, path: tuple[str, ...], drift: Any, action: Any) -> None:
        if not isinstance(scope, dict):
            return
        defaults = scope.get("defaults")
        shared = defaults.get("target") if isinstance(defaults, dict) else None
        settle(shared, (*path, "defaults", "target"), drift, action)
        # A thread's own defaults reach nothing, not even the thread.
        if isinstance(shared, dict) and ("weaves" in scope or "threads" in scope):
            drift = shared.get("schema_drift", drift)
            action = shared.get("on_drift", action)
        settle(scope.get("target"), (*path, "target"), drift, action)
        for key in ("weaves", "threads"):
            children = scope.get(key)
            for i, child in enumerate(children if isinstance(children, list) else ()):
                visit(child, (*path, key, str(i)), drift, action)

    visit(tree, (), None, None)
    return plan


def _is_reference(value: Any) -> bool:
    return isinstance(value, str) and "${" in value


def _matches(path: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    return len(path) == len(pattern) and all(
        want in (ANY, got) for got, want in zip(path, pattern, strict=True)
    )


def _scope_path(path: tuple[str, ...]) -> tuple[str, ...]:
    """``path`` relative to the innermost scope it sits in."""
    while True:
        for scope in _NESTED_SCOPES:
            if len(path) > len(scope) and _matches(path[: len(scope)], scope):
                path = path[len(scope) :]
                break
        else:
            return path


def _find_rename(path: tuple[str, ...]) -> Rename | None:
    return next((r for r in RENAMES if _matches(path, r.path)), None)


def _is_expression_gate(path: tuple[str, ...], node: Mapping[str, Any]) -> bool:
    return (
        len(path) == 2
        and path[0] in ("pre_steps", "post_steps")
        and node.get("type") == "quality_gate"
        and node.get("check") == "expression"
    )


def _rename_tree(node: Any, found: _Found, drift: DriftPlan, path: tuple[str, ...] = ()) -> Any:
    """The parsed result of rule 14. ``found`` collects what to report."""
    if isinstance(node, list):
        return [_rename_tree(item, found, drift, (*path, str(i))) for i, item in enumerate(node)]
    if not isinstance(node, dict):
        return node
    here = _scope_path(path)
    gate = _is_expression_gate(here, node)
    out: dict[Any, Any] = {}

    def review(key: Any, old: Any, new: Any) -> None:
        found.reviews.append(Review("", ".".join((*path, str(key))), old, new))

    def parameterized(at: tuple[str, ...], value: str, *, migrated: bool = True) -> None:
        found.parameterized.append(Parameterized("", ".".join(at), value, migrated))

    for key, value in node.items():
        at = (*path, str(key))
        inner = _scope_path(at)
        if path in drift and key in _DRIFT_KEYS:
            columns = drift[path]
            if columns is not None:
                out["drift"] = {"columns": columns}
            continue
        if inner == ("failure",) and isinstance(value, dict):
            if "on_failure" in value:
                policy = value["on_failure"]
                if policy == _REVIEWED_POLICY:
                    policy = "skip_downstream"
                    review(key, _REVIEWED_POLICY, policy)
                elif _is_reference(policy):
                    parameterized((*at, "on_failure"), policy)
                out["on_failure"] = policy
            continue
        if inner == ("target", "dimension", "history_filter"):
            continue
        if _matches(inner, ("validations", ANY, "severity")):
            if _is_reference(value):
                parameterized(at, value, migrated=False)
            out.update(_RULE_ACTIONS.get(value, {key: value}))
            continue
        if gate and key == "sql":
            out["expr"] = value
            continue
        rename = _find_rename(inner)
        if rename is None:
            out[key] = _rename_tree(value, found, drift, at)
            continue
        new = rename.values.get(value, value) if isinstance(value, str) else value
        if isinstance(value, str) and value in rename.review:
            review(key, value, new)
        if rename.values and _is_reference(value):
            parameterized(at, value)
        out[rename.key or key] = new
    return out


@dataclass(frozen=True)
class _Edit:
    """Replace ``text[start:end]`` with ``new``."""

    start: int
    end: int
    new: str


def _line_start(text: str, index: int) -> int:
    return max(text.rfind("\n", 0, index), text.rfind("\r", 0, index)) + 1


def _line_end(text: str, index: int) -> int:
    """Past the line ending of the line ``index`` is on."""
    while index < len(text) and text[index] not in "\r\n":
        index += 1
    return index + (2 if text[index : index + 2] == "\r\n" else 1 if index < len(text) else 0)


def _eol(text: str, index: int) -> str:
    """The ending of the line ``index`` is on, or of the line above it at the end of a file."""
    for upto in (_line_end(text, index), _line_start(text, index)):
        found = next((e for e in ("\r\n", "\n", "\r") if text[:upto].endswith(e)), None)
        if found:
            return found
    return "\n"


def _scalar(node: yaml.Node) -> str | None:
    """A string scalar's value; ``None`` for anything else."""
    is_text = isinstance(node, yaml.ScalarNode) and node.tag == "tag:yaml.org,2002:str"
    return node.value if is_text else None


def _remove_entry(text: str, mapping: yaml.MappingNode, position: int) -> _Edit:
    """Remove one ``key: value`` of a mapping, with its line in block style."""
    key, value = mapping.value[position]
    if not mapping.flow_style:
        return _Edit(
            _line_start(text, key.start_mark.index), _line_end(text, value.end_mark.index), ""
        )
    if position + 1 < len(mapping.value):
        return _Edit(key.start_mark.index, mapping.value[position + 1][0].start_mark.index, "")
    start = mapping.value[position - 1][1].end_mark.index if position else key.start_mark.index
    return _Edit(start, value.end_mark.index, "")


def _flatten_failure(text: str, key: yaml.Node, block: yaml.MappingNode) -> list[_Edit]:
    """``failure: {on_failure: x}`` to ``on_failure: x``, keeping the comments between them."""
    policy = next((v for k, v in block.value if k.value == "on_failure"), None)
    if policy is None or len(block.value) != 1:
        return []
    inner = block.value[0][0]
    start = key.start_mark.index
    between = text[start : inner.start_mark.index]
    indent = " " * key.start_mark.column
    comments = [line[line.index("#") :] for line in between.splitlines() if "#" in line]
    kept = "".join(comment + _eol(text, start) + indent for comment in comments)
    edits = [_Edit(start, inner.start_mark.index, kept)]
    if _scalar(policy) == _REVIEWED_POLICY:
        edits.append(_Edit(policy.start_mark.index, policy.end_mark.index, "skip_downstream"))
    if block.flow_style:
        edits.append(_Edit(policy.end_mark.index, block.end_mark.index, ""))
    return edits


def _action_edits(
    text: str, mapping: yaml.MappingNode, key: yaml.Node, value: yaml.Node
) -> list[_Edit]:
    """A validation rule's ``severity`` to the ``on_failure`` that says the same."""
    says = _RULE_ACTIONS[value.value]
    new = says["on_failure"]
    if "severity" in says:
        join = ", " if mapping.flow_style else _eol(text, key.start_mark.index)
        indent = "" if mapping.flow_style else " " * key.start_mark.column
        new += f"{join}{indent}severity: {says['severity']}"
    return [
        _Edit(key.start_mark.index, key.end_mark.index, "on_failure"),
        _Edit(value.start_mark.index, value.end_mark.index, new),
    ]


def _drift_edits(text: str, target: yaml.MappingNode, columns: str | None) -> Iterator[_Edit]:
    """The old drift keys of one ``target`` to its ``drift`` block, in place of the first."""
    old = [i for i, (key, _) in enumerate(target.value) if key.value in _DRIFT_KEYS]
    if columns is None and len(old) == len(target.value):
        # Removing every key would leave ``target:`` empty, which is no mapping.
        yield _Edit(target.value[0][0].start_mark.index, target.value[-1][1].end_mark.index, "{}")
        return
    for position in old:
        key, value = target.value[position]
        if columns is None or position != old[0]:
            yield _remove_entry(text, target, position)
            continue
        if target.flow_style:
            block = f"drift: {{columns: {columns}}}"
        else:
            indent = " " * (key.start_mark.column + 2)
            block = f"drift:{_eol(text, key.start_mark.index)}{indent}columns: {columns}"
        yield _Edit(key.start_mark.index, value.end_mark.index, block)


def _rename_edits(
    text: str, node: yaml.Node, drift: DriftPlan, path: tuple[str, ...] = ()
) -> Iterator[_Edit]:
    """The text edits of rule 14 under ``node``, found by position, so any style works."""
    if isinstance(node, yaml.SequenceNode):
        for i, item in enumerate(node.value):
            yield from _rename_edits(text, item, drift, (*path, str(i)))
        return
    if not isinstance(node, yaml.MappingNode):
        return
    if path in drift:
        yield from _drift_edits(text, node, drift[path])
    plain = {k.value: _scalar(v) for k, v in node.value if isinstance(k, yaml.ScalarNode)}
    gate = _is_expression_gate(_scope_path(path), plain)
    for position, (key, value) in enumerate(node.value):
        at = (*path, str(key.value))
        inner = _scope_path(at)
        if path in drift and key.value in _DRIFT_KEYS:
            continue
        if inner == ("failure",) and isinstance(value, yaml.MappingNode):
            if value.value:
                yield from _flatten_failure(text, key, value)
            else:
                yield _remove_entry(text, node, position)
        elif inner == ("target", "dimension", "history_filter"):
            yield _remove_entry(text, node, position)
        elif _matches(inner, ("validations", ANY, "severity")) and _scalar(value) in _RULE_ACTIONS:
            yield from _action_edits(text, node, key, value)
        elif gate and key.value == "sql":
            yield _Edit(key.start_mark.index, key.end_mark.index, "expr")
        elif (rename := _find_rename(inner)) is not None:
            if rename.key:
                yield _Edit(key.start_mark.index, key.end_mark.index, rename.key)
            new = rename.values.get(_scalar(value) or "")
            if new:
                yield _Edit(value.start_mark.index, value.end_mark.index, new)
        else:
            yield from _rename_edits(text, value, drift, at)


def _rename_vocabulary(text: str, drift: DriftPlan) -> str:
    """Rule 14: rename the options and keys of the page's table.

    Every edit replaces only the text of the key or value it renames, so quoting,
    comments and flow style around it stay. A shape an edit can't handle is
    caught by the equivalence check, which leaves the document as v1.
    """
    root = yaml.compose(text)
    edits = (
        {(e.start, e.end): e for e in _rename_edits(text, root, drift)} if root is not None else {}
    )
    for edit in sorted(edits.values(), key=lambda e: e.start, reverse=True):
        text = text[: edit.start] + edit.new + text[edit.end :]
    return text


@dataclass
class Report:
    """What a migration did that a reviewer should look at.

    Attributes:
        rewrites: Each bare reference rewritten.
        skipped: The documents left as v1 although they were migratable, because
            the line edits did not mean what the rules say (for example a bare
            reference in a mapping key).
        reviews: The settings rule 14 changed that never did what their name says.
        parameterized: The settings whose words changed and whose value is a reference:
            check what supplies each.
        split: The drift settings that need another document's to mean anything: set
            ``target.drift.columns`` by hand, then migrate the document.
    """

    rewrites: list[Rewrite] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    reviews: list[Review] = field(default_factory=list)
    parameterized: list[Parameterized] = field(default_factory=list)
    split: list[SplitDrift] = field(default_factory=list)

    @property
    def fallbacks(self) -> list[Rewrite]:
        """The references no declaration or default explains (rule 10): declare them."""
        return [r for r in self.rewrites if r.rule == 10]


@dataclass(frozen=True)
class _Ref:
    index: int
    start: int
    end: int
    name: str
    fallback: str | None


@dataclass(frozen=True)
class _Entry:
    index: int
    key: str
    indent: int
    value: str
    rest: str
    parsed: Any


def _comment_start(body: str) -> int:
    """Where a trailing ``#`` comment starts on a line; ``len(body)`` when it has none."""
    quote: str | None = None
    previous = ""
    index = 0
    while index < len(body):
        char = body[index]
        if quote:
            if quote == '"' and char == "\\":
                index += 1
            elif char == quote:
                quote = None
        elif char in "\"'" and previous in ("", ":", "-", "[", "{", ","):
            quote = char
        elif char == "#" and previous in ("", " ", "\t"):
            return index
        if char not in " \t":
            previous = char
        elif previous not in ("", ":", "-", "[", "{", ","):
            previous = " "
        index += 1
    return len(body)


def _find_refs(lines: list[tuple[str, str]]) -> list[_Ref]:
    """The bare references on the lines: outside comments, none in a namespace."""
    scalar = _scalar_content(lines)
    found = []
    for index, (body, _) in enumerate(lines):
        limit = len(body) if index in scalar else _comment_start(body)
        for match in _REFERENCE.finditer(body[:limit]):
            name = match[1].strip()
            if name.partition(".")[0] not in NAMESPACES:
                found.append(_Ref(index, match.start(), match.end(), name, match[2]))
    return found


def _classify(name: str, tiers: Sequence[Tier]) -> tuple[int, str | None]:
    """Classify a bare name by its first segment: ``(rule, converted file)``.

    The rule is 7, 8, 9 or 10, first match wins; the file is the document whose
    ``defaults:`` key rule 8 converts.
    """
    head, dotted, _ = name.partition(".")
    if any(head in tier.declared for tier in tiers):
        return 7, None
    if tier := next((t for t in tiers if head in t.defaults), None):
        return 8, tier.file
    if not dotted and head in FABRIC_KEYS:
        return 9, None
    return 10, None


def _rewrite(ref_name: str, fallback: str | None, rule: int) -> str:
    """The namespaced reference: ``fabric`` for rule 9, else ``param``; ``:-`` kept."""
    namespace = "fabric" if rule == 9 else "param"
    return "${" + f"{namespace}.{ref_name}" + ("" if fallback is None else f":-{fallback}") + "}"


def _rewrite_text(text: str, tiers: Sequence[Tier]) -> str:
    """Rewrite the bare references in one string value."""

    def replace(match: re.Match[str]) -> str:
        name = match[1].strip()
        if name.partition(".")[0] in NAMESPACES:
            return match[0]
        rule, _ = _classify(name, tiers)
        return _rewrite(name, match[2], rule)

    return _REFERENCE.sub(replace, text)


def _rewrite_tree(node: Any, tiers: Sequence[Tier]) -> Any:
    if isinstance(node, str):
        return _rewrite_text(node, tiers)
    if isinstance(node, list):
        return [_rewrite_tree(item, tiers) for item in node]
    if isinstance(node, dict):
        return {key: _rewrite_tree(value, tiers) for key, value in node.items()}
    return node


def _declared_names(raw: dict[str, Any]) -> frozenset[str]:
    """Param names declared in the document's ``params:`` and in its inline scopes."""
    names: set[str] = set()

    def visit(node: Any) -> None:
        if not isinstance(node, dict):
            return
        params = node.get("params")
        if isinstance(params, dict):
            names.update(str(key) for key in params)
        elif isinstance(params, list):
            names.update(p["name"] for p in params if isinstance(p, dict) and "name" in p)
        for key in ("weaves", "threads"):
            children = node.get(key)
            for child in children if isinstance(children, list) else ():
                visit(child)

    visit(raw)
    return frozenset(names)


def _is_content(body: str) -> bool:
    return not _is_comment_or_blank(body)


def _defaults_entries(
    lines: list[tuple[str, str]],
) -> tuple[int, list[_Entry]] | None:
    """The root ``defaults:`` header line and its convertible one-line entries."""
    header = next((i for i, (b, _) in enumerate(lines) if _DEFAULTS_HEADER.match(b)), None)
    if header is None:
        return None
    entries: list[_Entry] = []
    indent: int | None = None
    for index in range(header + 1, len(lines)):
        body = lines[index][0]
        if not _is_content(body):
            continue
        depth = len(body) - len(body.lstrip(" "))
        if depth == 0:
            break
        indent = depth if indent is None else indent
        match = _DEFAULT_ENTRY.match(body[depth:]) if depth == indent else None
        if not match:
            continue
        try:
            parsed = yaml.safe_load(match["value"])
        except yaml.YAMLError:
            continue
        scalar = parsed is not None and not isinstance(parsed, dict | list)
        strings = isinstance(parsed, list) and all(isinstance(item, str) for item in parsed)
        if scalar or strings:
            entries.append(
                _Entry(index, match["key"], depth, match["value"], match["rest"], parsed)
            )
    return header, entries


_AUDIT_KEY = re.compile(r"^audit_columns\s*:")
_AUDIT_HEADER = re.compile(r"^audit_columns\s*:\s*(#.*)?$")
_TARGET_KEY = re.compile(r"^target\s*:")
_TARGET_HEADER = re.compile(r"^target\s*:\s*(#.*)?$")
_MAP_ENTRY = re.compile(r"^(?P<key>\"[^\"]*\"|'[^']*'|[^\s#:'\"][^:#]*?)\s*:\s+(?![#|>])\S")


def _depth(body: str) -> int:
    return len(body) - len(body.lstrip(" "))


def _block_end(lines: list[tuple[str, str]], start: int, depth: int) -> int:
    """The last content line of the block under ``lines[start]``, at ``depth``."""
    last = start
    for index in range(start + 1, len(lines)):
        body = lines[index][0]
        if _is_content(body):
            if _depth(body) <= depth:
                break
            last = index
    return last


def _reindent(pair: tuple[str, str], shift: int) -> tuple[str, str]:
    body, eol = pair
    if not body.strip():
        return pair
    if shift >= 0:
        return " " * shift + body, eol
    return body[min(_depth(body), -shift) :], eol


def _entry_key(body: str) -> str | None:
    match = _MAP_ENTRY.match(body.lstrip(" "))
    return None if match is None else str(yaml.safe_load(match["key"]))


_Lines = list[tuple[str, str]]


@dataclass(frozen=True)
class _AuditBlock:
    """The ``audit_columns`` block of ``defaults``, with trailing comments that belong to it."""

    first: int
    last: int
    defaults_indent: int
    entry_indent: int
    eol: str

    def lines(self, lines: _Lines) -> _Lines:
        return lines[self.first : self.last + 1]


def _audit_block(lines: _Lines, top: list[int], indent: int) -> _AuditBlock | None:
    """The block to move, when it is a block mapping of one-line entries."""
    found = [i for i in top if _AUDIT_KEY.match(lines[i][0][indent:])]
    if not found or not _AUDIT_HEADER.match(lines[found[0]][0][indent:]):
        return None
    first = found[0]
    last = _block_end(lines, first, indent)
    entries = [i for i in range(first + 1, last + 1) if _is_content(lines[i][0])]
    if not entries:
        return None
    entry_indent = _depth(lines[entries[0]][0])
    if any(_depth(lines[i][0]) != entry_indent or _entry_key(lines[i][0]) is None for i in entries):
        return None
    # Comment lines indented under the block, right after its last entry, belong to it.
    while (
        last + 1 < len(lines)
        and lines[last + 1][0].strip().startswith("#")
        and _depth(lines[last + 1][0]) > indent
    ):
        last += 1
    return _AuditBlock(first, last, indent, entry_indent, lines[first][1] or "\n")


def _place_in_new_target(lines: _Lines, block: _AuditBlock) -> tuple[int, _Lines]:
    """``defaults`` has no ``target``: add one in the block's place."""
    indent = block.defaults_indent
    target = (" " * indent + "target:", block.eol)
    return block.first - 1, [target, *(_reindent(p, indent) for p in block.lines(lines))]


def _append_to_target(
    lines: _Lines, block: _AuditBlock, target_last: int, child_indent: int
) -> tuple[int, _Lines]:
    """``target`` has no ``audit_columns``: the block goes to the end of ``target``."""
    shift = child_indent - block.defaults_indent
    return target_last, [_reindent(p, shift) for p in block.lines(lines)]


def _merge_into_existing(
    lines: _Lines, block: _AuditBlock, existing: int, child_indent: int
) -> tuple[int, _Lines] | None:
    """``target.audit_columns`` exists: append the entries whose key is new."""
    if not _AUDIT_HEADER.match(lines[existing][0][child_indent:]):
        return None
    existing_last = _block_end(lines, existing, child_indent)
    existing_entries = [
        i for i in range(existing + 1, existing_last + 1) if _is_content(lines[i][0])
    ]
    if not existing_entries:
        return None
    existing_indent = _depth(lines[existing_entries[0]][0])
    present = {
        _entry_key(lines[i][0]) for i in existing_entries if _depth(lines[i][0]) == existing_indent
    }
    moved: _Lines = []
    pending: _Lines = []  # an entry's comment lines go with it
    for pair in lines[block.first + 1 : block.last + 1]:
        pending.append(_reindent(pair, existing_indent - block.entry_indent))
        if _is_content(pair[0]):
            if _entry_key(pair[0]) not in present:
                moved.extend(pending)
            pending = []
    moved.extend(pending)
    return existing_last, moved


def _move_audit_columns(lines: _Lines) -> _Lines:
    """Rule 11: move the root ``defaults:`` block's ``audit_columns`` under its ``target``.

    A shape the edit does not handle returns the lines unchanged.
    """
    header = next((i for i, (b, _) in enumerate(lines) if _DEFAULTS_HEADER.match(b)), None)
    if header is None:
        return lines
    children = [
        i for i in range(header + 1, _block_end(lines, header, 0) + 1) if _is_content(lines[i][0])
    ]
    if not children:
        return lines
    indent = _depth(lines[children[0]][0])
    top = [i for i in children if _depth(lines[i][0]) == indent]
    block = _audit_block(lines, top, indent)
    if block is None:
        return lines

    targets = [i for i in top if _TARGET_KEY.match(lines[i][0][indent:])]
    placed: tuple[int, _Lines] | None
    if not targets:
        placed = _place_in_new_target(lines, block)
    elif not _TARGET_HEADER.match(lines[targets[0]][0][indent:]):
        return lines
    else:
        target_last = _block_end(lines, targets[0], indent)
        inner = [i for i in range(targets[0] + 1, target_last + 1) if _is_content(lines[i][0])]
        if not inner:
            return lines
        child_indent = _depth(lines[inner[0]][0])
        existing = [
            i
            for i in inner
            if _depth(lines[i][0]) == child_indent and _AUDIT_KEY.match(lines[i][0][child_indent:])
        ]
        if existing:
            placed = _merge_into_existing(lines, block, existing[0], child_indent)
        else:
            placed = _append_to_target(lines, block, target_last, child_indent)
    if placed is None:
        return lines
    after, moved = placed

    out: _Lines = []
    for index, pair in enumerate(lines):
        if not block.first <= index <= block.last:
            out.append(pair)
        if index == after:
            out.extend(moved)
    out = [(body, eol or block.eol) for body, eol in out[:-1]] + out[-1:]
    out[-1] = (out[-1][0], lines[-1][1])
    return out


def _move_audit_tree(expected: dict[str, Any]) -> None:
    """The parsed result of :func:`_move_audit_columns`, for the equivalence check."""
    defaults = expected.get("defaults")
    if not isinstance(defaults, dict) or "audit_columns" not in defaults:
        return
    legacy = defaults.pop("audit_columns")
    target = defaults.get("target")
    if not isinstance(target, dict):
        target = defaults["target"] = {}
    current = target.get("audit_columns")
    if isinstance(legacy, dict) and isinstance(current, dict):
        target["audit_columns"] = {**legacy, **current}
    else:
        target.setdefault("audit_columns", legacy)


_EXECUTION_HEADER = re.compile(r"^execution\s*:\s*(#.*)?$")
_TELEMETRY_KEY = re.compile(r"^telemetry\s*:")
_LOGGING_KEYS = {"log_level": "level", "trace": "spans"}
"""Rule 12: the ``execution`` keys that move under ``telemetry``, by their new name."""
_LOGGING_ENTRY = re.compile(r"^(?P<key>log_level|trace)(?P<rest>\s*:\s+[^\s#|>].*)$")


def _move_logging_keys(lines: _Lines) -> _Lines:
    """Rule 12: move ``log_level`` and ``trace`` of the root ``execution:`` under ``telemetry``.

    A shape the edit does not handle returns the lines unchanged.
    """
    header = next((i for i, (b, _) in enumerate(lines) if _EXECUTION_HEADER.match(b)), None)
    if header is None or any(_TELEMETRY_KEY.match(b) for b, _ in lines):
        return lines
    last = _block_end(lines, header, 0)
    children = [i for i in range(header + 1, last + 1) if _is_content(lines[i][0])]
    if not children:
        return lines
    indent = _depth(lines[children[0]][0])
    top = [i for i in children if _depth(lines[i][0]) == indent]
    moved = {}
    for i in top:
        key = _entry_key(lines[i][0])
        if key not in _LOGGING_KEYS:
            continue
        match = _LOGGING_ENTRY.match(lines[i][0][indent:])
        if match is None or _block_end(lines, i, indent) != i:
            return lines
        moved[i] = (" " * indent + _LOGGING_KEYS[match["key"]] + match["rest"], lines[i][1])
    if not moved:
        return lines

    if len(moved) == len(top):
        # Nothing else in ``execution``: the block becomes the telemetry block.
        body, eol = lines[header]
        renamed = {header: ("telemetry" + body[len("execution") :], eol), **moved}
        return [renamed.get(i, pair) for i, pair in enumerate(lines)]

    eol = lines[header][1] or "\n"
    block = [("telemetry:", eol), *(moved[i] for i in sorted(moved))]
    out: _Lines = []
    for index, pair in enumerate(lines):
        if index not in moved:
            out.append(pair)
        if index == last:
            out.extend(block)
    out = [(body, line_eol or eol) for body, line_eol in out[:-1]] + out[-1:]
    out[-1] = (out[-1][0], lines[-1][1])
    return out


def _move_logging_tree(expected: dict[str, Any]) -> None:
    """The parsed result of :func:`_move_logging_keys`, for the equivalence check."""
    execution = expected.get("execution")
    if not isinstance(execution, dict) or not execution.keys() & _LOGGING_KEYS.keys():
        return
    telemetry = expected.setdefault("telemetry", {})
    if not isinstance(telemetry, dict):
        return
    for old, new in _LOGGING_KEYS.items():
        if old in execution:
            telemetry[new] = execution.pop(old)
    if not execution:
        del expected["execution"]


_HASHING_KEYS = ("surrogate_key", "change_detection")
"""Rule 13: a v1 ``keys`` block that declares one of these computes hashes."""
_PIN = "hash_encoding: legacy"
_BLOCK_HEADER = re.compile(r"^(?P<key>[A-Za-z_][\w-]*)\s*:\s*(#.*)?$")


def _hashing_keys(node: Any) -> bool:
    return isinstance(node, dict) and any(key in node for key in _HASHING_KEYS)


def _child_header(lines: _Lines, parent: int, key: str) -> int | None:
    """The line of block-mapping child ``key`` directly under the block at ``parent``."""
    depth = _depth(lines[parent][0])
    last = _block_end(lines, parent, depth)
    children = [i for i in range(parent + 1, last + 1) if _is_content(lines[i][0])]
    if not children:
        return None
    indent = _depth(lines[children[0]][0])
    for index in children:
        body = lines[index][0]
        match = _BLOCK_HEADER.match(body[indent:]) if _depth(body) == indent else None
        if match and match["key"] == key:
            return index
    return None


def _root_header(lines: _Lines, key: str) -> int | None:
    return next(
        (
            i
            for i, (body, _) in enumerate(lines)
            if (m := _BLOCK_HEADER.match(body)) and m["key"] == key
        ),
        None,
    )


def _header_in(lines: _Lines, parent: int | None, key: str) -> int | None:
    """The block header of ``key`` at the root (``parent`` is ``None``) or under ``parent``."""
    return _root_header(lines, key) if parent is None else _child_header(lines, parent, key)


def _pin_hash_encoding(lines: _Lines, raw: dict[str, Any]) -> _Lines:
    """Rule 13: pin ``hash_encoding: legacy`` on the root and ``defaults`` hashing blocks.

    The blocks are a ``keys`` mapping that declares ``surrogate_key`` or
    ``change_detection``, and a ``dimension`` mapping under ``target``, at the
    document root or in its root ``defaults``. The pin is the block's first entry, at
    its entries' indent. A block the edit can't reach (an inline weave's or thread's,
    or a flow mapping) is caught by the equivalence check, which leaves the document
    as v1 and reports it.
    """
    headers: list[int | None] = []
    scopes: list[tuple[int | None, Any]] = [(None, raw)]
    defaults = raw.get("defaults")
    if isinstance(defaults, dict):
        scopes.append((_root_header(lines, "defaults"), defaults))
    for parent, node in scopes:
        if parent is None and node is not raw:
            return lines  # a defaults: that isn't a block mapping
        if _hashing_keys(node.get("keys")):
            headers.append(_header_in(lines, parent, "keys"))
        target = node.get("target")
        if isinstance(target, dict) and isinstance(target.get("dimension"), dict):
            target_line = _header_in(lines, parent, "target")
            headers.append(
                None if target_line is None else _child_header(lines, target_line, "dimension")
            )
    if any(header is None for header in headers):
        return lines
    out = list(lines)
    for header in sorted((h for h in headers if h is not None), reverse=True):
        children = [
            i
            for i in range(header + 1, _block_end(lines, header, _depth(lines[header][0])) + 1)
            if _is_content(lines[i][0])
        ]
        if not children or lines[children[0]][0].lstrip().startswith("-"):
            return lines
        indent = _depth(lines[children[0]][0])
        out.insert(header + 1, (" " * indent + _PIN, lines[header][1] or "\n"))
    return out


def _pin_tree(node: Any) -> None:
    """The parsed result of rule 13: every hashing block keeps the legacy encoding."""
    if isinstance(node, dict):
        if _hashing_keys(node.get("keys")):
            node["keys"]["hash_encoding"] = "legacy"
        target = node.get("target")
        if isinstance(target, dict) and isinstance(target.get("dimension"), dict):
            target["dimension"]["hash_encoding"] = "legacy"
        for value in node.values():
            _pin_tree(value)
    elif isinstance(node, list):
        for item in node:
            _pin_tree(item)


def _params_block(lines: list[tuple[str, str]]) -> tuple[int, int, int] | str | None:
    """The root ``params:`` block: ``(header, last content line, key indent)``.

    Returns:
        ``None`` when the document has no root ``params``; ``"unsupported"`` when it is
        not a block mapping.
    """
    header = next((i for i, (b, _) in enumerate(lines) if re.match(r"^params\s*:", b)), None)
    if header is None:
        return None
    if not _PARAMS_HEADER.match(lines[header][0]):
        return "unsupported"
    last = indent = None
    for index in range(header + 1, len(lines)):
        body = lines[index][0]
        if not _is_content(body):
            continue
        depth = len(body) - len(body.lstrip(" "))
        if depth == 0:
            break
        if indent is None:
            if body.lstrip().startswith("-"):
                return "unsupported"
            indent = depth
        last = index
    return "unsupported" if last is None or indent is None else (header, last, indent)


def scan_tier(file: str, raw: dict[str, Any], lines: list[tuple[str, str]]) -> Tier:
    """What ``file`` contributes to the scope chain of the references below it."""
    block = _params_block(lines)
    found = _defaults_entries(lines)
    convertible = (
        frozenset(e.key for e in found[1]) if found and block != "unsupported" else frozenset()
    )
    defaults = raw.get("defaults")
    target = defaults.get("target") if isinstance(defaults, dict) else None
    passed_down = target if isinstance(target, dict) else {}
    return Tier(
        file,
        _declared_names(raw),
        convertible,
        passed_down.get("schema_drift"),
        passed_down.get("on_drift"),
    )


def _param_type(value: Any) -> tuple[str, bool]:
    """The ``ParamSpec`` type a ``defaults:`` value migrates to, and whether to quote it.

    Dates and timestamps stay strings, as v1 substituted their text.
    """
    if isinstance(value, bool):
        return "bool", False
    if isinstance(value, int):
        return "int", False
    if isinstance(value, float):
        return "float", False
    if isinstance(value, list):
        return "list[string]", False
    return "string", isinstance(value, date | datetime)


def _spec_lines(entry: _Entry, key_indent: int, step: int) -> list[str]:
    type_name, quote = _param_type(entry.parsed)
    value = json.dumps(entry.value) if quote else entry.value
    lead = " " * key_indent
    inner = " " * (key_indent + step)
    return [
        f"{lead}{entry.key}:",
        f"{inner}name: {entry.key}",
        f"{inner}type: {type_name}",
        f"{inner}default: {value}{entry.rest}",
    ]


def _convert_defaults(lines: list[tuple[str, str]], keys: set[str]) -> list[tuple[str, str]]:
    """Rule 8: move the named ``defaults:`` keys into ``params:`` as ParamSpecs."""
    found = _defaults_entries(lines)
    block = _params_block(lines)
    assert found is not None and block != "unsupported"
    header, entries = found
    chosen = [entry for entry in entries if entry.key in keys]
    removed = {entry.index for entry in chosen}
    step = chosen[0].indent
    eol = lines[header][1] or "\n"
    end = next(
        (
            i
            for i in range(header + 1, len(lines))
            if _is_content(lines[i][0]) and lines[i][0][:1] != " "
        ),
        len(lines),
    )
    keeps_block = any(_is_content(lines[i][0]) and i not in removed for i in range(header + 1, end))
    out: list[tuple[str, str]] = []
    for index, pair in enumerate(lines):
        if index == header:
            if block is None:
                out.append(("params:", eol))
                for entry in chosen:
                    out.extend((text, eol) for text in _spec_lines(entry, step, step))
                if keeps_block:
                    out.append(("", eol))
            if not keeps_block:
                continue
        if index not in removed:
            out.append(pair)
        if isinstance(block, tuple) and index == block[1]:
            if not pair[1]:
                out[-1] = (pair[0], "\n")
            texts = [t for entry in chosen for t in _spec_lines(entry, block[2], step)]
            out.extend((text, pair[1] or "\n") for text in texts[:-1])
            out.append((texts[-1], pair[1]))
    return out


def _convert_tree(expected: dict[str, Any], lines: list[tuple[str, str]], keys: set[str]) -> None:
    """The parsed result of :func:`_convert_defaults`, for the equivalence check."""
    found = _defaults_entries(lines)
    assert found is not None
    defaults = expected.get("defaults")
    for entry in found[1]:
        if entry.key not in keys:
            continue
        type_name, quote = _param_type(entry.parsed)
        default = entry.value if quote else entry.parsed
        expected.setdefault("params", {})[entry.key] = {
            "name": entry.key,
            "type": type_name,
            "default": default,
        }
        if isinstance(defaults, dict):
            defaults.pop(entry.key, None)
    if isinstance(defaults, dict) and not defaults:
        del expected["defaults"]


def _rewrite_references(
    lines: list[tuple[str, str]], refs: list[_Ref], chain: Sequence[Tier], file: str
) -> list[Rewrite]:
    """Rewrite each bare reference in place on its line, last first.

    Returns:
        The rewrites, in document order.
    """
    rewrites = []
    for ref in reversed(refs):
        rule, _ = _classify(ref.name, chain)
        body, eol = lines[ref.index]
        result = _rewrite(ref.name, ref.fallback, rule)
        dotted = "." in ref.name
        rewrites.append(
            Rewrite(file, ref.index + 1, body[ref.start : ref.end], result, rule, dotted)
        )
        lines[ref.index] = (body[: ref.start] + result + body[ref.end :], eol)
    return rewrites[::-1]


def _means(migrated: str, expected: dict[str, Any]) -> bool:
    """Whether the migrated text parses to the document the rules must produce."""
    try:
        return yaml.safe_load(migrated) == expected
    except yaml.YAMLError:
        return False


def _mapping(text: str) -> dict[str, Any]:
    """The parsed root of any document, v1 or not; empty when it isn't a mapping."""
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError:
        return {}
    return raw if isinstance(raw, dict) else {}


def _document_lines(text: str) -> tuple[dict[str, Any], list[tuple[str, str]]] | None:
    """The parsed root and the lines of a block-mapping v1 document; else ``None``."""
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    if not isinstance(raw, dict) or not _is_v1_version(raw.get("config_version")):
        return None
    lines = _split(text)
    first_key = next((i for i, (b, _) in enumerate(lines) if not _is_preamble(b)), None)
    if first_key is None or not _ROOT_KEY.match(lines[first_key][0]):
        return None
    return raw, lines


def migrate_document(
    text: str,
    suffix: str,
    *,
    weave_exists: Callable[[str], bool] = lambda name: True,
    tiers: Sequence[Tier] | None = None,
    converted: set[str] | None = None,
    report: Report | None = None,
    file: str = "",
    held: bool = False,
) -> str:
    """Apply the rules to one document's text.

    Args:
        text: The document text.
        suffix: Its file extension (``.thread``, ``.yaml``, ...).
        weave_exists: Whether ``<name>.weave`` exists at the project root.
        tiers: The scope chain of the document's references, nearest first, its
            own tier first. By default the chain is the document alone.
        converted: The ``defaults:`` keys of this document that rule 8 converts.
            By default, those its own references resolve to.
        report: Collects each reference rewritten.
        file: The document's path in ``report``.
        held: Leave the document as v1, because one below needs a key it holds.

    Returns:
        The migrated text, or ``text`` unchanged when it is not a v1 document.
    """
    suffix = suffix.lower()
    bom = BOM if text.startswith(BOM) else ""
    body_text = text[len(bom) :]
    try:
        raw = yaml.safe_load(body_text)
    except yaml.YAMLError:
        return text
    if not isinstance(raw, dict) or not _is_v1_version(raw.get("config_version")):
        return text
    kind = KIND_BY_SUFFIX.get(suffix) or (_yaml_kind(raw) if suffix in YAML_SUFFIXES else None)
    if kind is None:
        return text

    lines = _split(body_text)
    first_key = next((i for i, (b, _) in enumerate(lines) if not _is_preamble(b)), None)
    if first_key is None or not _ROOT_KEY.match(lines[first_key][0]):
        # Not a block mapping at column 0 (flow style, JSON, indented): not migrated.
        return text

    own = scan_tier(file, raw, lines)
    chain: Sequence[Tier] = tiers if tiers is not None else [own]
    refs = _find_refs(lines)
    if converted is None:
        converted = {
            ref.name.partition(".")[0] for ref in refs if _classify(ref.name, chain)[1] == file
        }
    converted = converted & own.defaults

    # Rule 2: bump every 1.x config_version outside block scalars.
    scalar = _scalar_content(lines)
    for index, (body, eol) in enumerate(lines):
        match = None if index in scalar else _VERSION_LINE.match(body)
        if match:
            value = "'2.0'" if match["value"].startswith("'") else '"2.0"'
            lines[index] = (f"{match['lead']}{value}{match['rest']}", eol)

    # Rule 4: loom weave entries.
    rewritten: set[int] = set()
    if kind == "loom" and isinstance(raw.get("weaves"), list):
        rewritten = _rewrite_weave_entries(lines, raw["weaves"], weave_exists)

    # Rules 6-10: the bare-reference rewrite.
    rewrites = _rewrite_references(lines, refs, chain, file)

    # Rule 11: move defaults.audit_columns under defaults.target.
    lines = _move_audit_columns(lines)

    # Rule 12: move execution.log_level and execution.trace under telemetry.
    lines = _move_logging_keys(lines)

    # Rule 13: pin the legacy hash encoding on blocks that compute key hashes.
    lines = _pin_hash_encoding(lines, raw)
    pre_conversion = list(lines)

    # Rule 3: drop the root type line naming a kind.
    removed: int | None = None
    if raw.get("type") in KINDS:
        removed = next(
            (
                i
                for i, (b, _) in enumerate(lines)
                if (m := _ROOT_KEY.match(b)) and m["key"] == "type"
            ),
            None,
        )

    # Rule 1: insert kind before the first root key line.
    insert: list[tuple[str, str]] = []
    if "kind" not in raw:
        insert = [(f"kind: {kind}", lines[first_key][1] or "\n")]

    # Inserting before the first key, then removing a root type line that was that
    # first key, is the page's "kind takes the place of a dropped root type:".
    out = [
        *(pair for i, pair in enumerate(lines[:first_key]) if i != removed),
        *insert,
        *(pair for i, pair in enumerate(lines[first_key:], first_key) if i != removed),
    ]
    if converted:
        out = _convert_defaults(out, converted)
    joined = "".join(body + eol for body, eol in out)

    # The line edits must mean exactly what the rules say; otherwise not migrated.
    pending = (pre_conversion, converted) if converted else None
    expected = _expected(raw, kind, rewritten, chain, pending)
    found = _Found()
    if _means(joined, expected) and kind not in ("params", "warp"):
        # Rule 14: rename the option and key vocabulary.
        drift = _drift_plan(expected, chain[1:], found)
        joined = _rename_vocabulary(joined, drift)
        expected = _rename_tree(expected, found, drift)
    blocked = held or bool(found.split) or any(not p.migrated for p in found.parameterized)
    migrated = not blocked and _means(joined, expected)
    if report is not None:
        report.parameterized.extend(
            replace(p, file=file, migrated=migrated) for p in found.parameterized
        )
        report.split.extend(replace(s, file=file) for s in found.split)
    if not migrated:
        if report is not None:
            report.skipped.append(file)
        return text
    if report is not None:
        report.rewrites.extend(rewrites)
        report.reviews.extend(replace(r, file=file) for r in found.reviews)
    return bom + joined


def project_name(folder: str) -> str:
    """Derive the ``weevr.yaml`` name from the project folder's name (rule 5)."""
    stem = folder.removesuffix(".weevr")
    name = _NAME_UNSAFE.sub("_", stem)
    if not name:
        return "project"
    if not ("A" <= name[0] <= "Z" or "a" <= name[0] <= "z"):
        name = f"project_{name}"
    return name[:100]


def _is_migratable(relative: Path) -> bool:
    """Whether a file is handled by the rules: a document extension, not hidden.

    Files under a folder whose name starts with ``.``, and ``.platform`` files,
    are copied unchanged.
    """
    suffix = relative.suffix.lower()
    if any(part.startswith(".") for part in relative.parent.parts) or relative.name == ".platform":
        return False
    return suffix in KIND_BY_SUFFIX or suffix in YAML_SUFFIXES


def _children(raw: dict[str, Any], weave_exists: Callable[[str], bool]) -> set[str]:
    """The files a document references: ``ref:`` paths and loom weaves named by file."""
    found: set[str] = set()

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            ref = node.get("ref")
            if isinstance(ref, str):
                found.add(ref)
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)

    visit(raw)
    weaves = raw.get("weaves")
    for entry in weaves if isinstance(weaves, list) else ():
        name = (
            entry
            if isinstance(entry, str)
            else entry.get("name")
            if isinstance(entry, dict)
            else None
        )
        if isinstance(name, str) and weave_exists(name):
            found.add(f"{name}.weave")
    return found


def _chains(tiers: dict[str, Tier], parents: dict[str, set[str]]) -> dict[str, list[Tier]]:
    """Each document's scope chain: itself, then the documents above it, nearest first."""
    chains: dict[str, list[Tier]] = {}
    for file in tiers:
        seen, order, frontier = {file}, [file], [file]
        while frontier:
            following = sorted({p for f in frontier for p in parents.get(f, ())} - seen)
            seen.update(following)
            order.extend(following)
            frontier = following
        chains[file] = [tiers[f] for f in order if f in tiers]
    return chains


def migrate_project(source: Path, dest: Path, *, project_id: str) -> Report:
    """Migrate the project folder ``source`` into ``dest``.

    Args:
        source: The v1 project folder (it becomes the v2 project root).
        dest: Where to write the migrated tree.
        project_id: The ``weevr.yaml`` id; tools generate a fresh UUID4.

    Returns:
        The report: every bare reference rewritten, rule-10 fallbacks among them.
    """

    def weave_exists(name: str) -> bool:
        return (source / f"{name}.weave").is_file()

    # Pass 1: read every migratable document and its place in the reference graph.
    docs: dict[str, tuple[str, str]] = {}
    tiers: dict[str, Tier] = {}
    parents: dict[str, set[str]] = {}
    for src in sorted(p for p in source.rglob("*") if p.is_file()):
        relative = src.relative_to(source)
        suffix = src.suffix.lower()
        if not _is_migratable(relative):
            continue
        try:
            text = src.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            continue
        name = relative.as_posix()
        docs[name] = (text, suffix)
        parsed = _document_lines(text[len(BOM) :] if text.startswith(BOM) else text)
        if parsed is not None:
            tiers[name] = scan_tier(name, *parsed)
        # A document already migrated still links the ones above and below it.
        for child in _children(_mapping(text), weave_exists):
            parents.setdefault(child, set()).add(name)
    chains = _chains(tiers, parents)

    # Pass 2: which defaults keys rule 8 converts, per declaring document.
    converted: dict[str, set[str]] = {}
    for name, chain in chains.items():
        parsed = _document_lines(docs[name][0].removeprefix(BOM))
        assert parsed is not None
        for ref in _find_refs(parsed[1]):
            declaring = _classify(ref.name, chain)[1]
            if declaring is not None:
                converted.setdefault(declaring, set()).add(ref.name.partition(".")[0])

    def migrate(name: str, report: Report, held: Collection[str] = ()) -> str:
        text, suffix = docs[name]
        return migrate_document(
            text,
            suffix,
            weave_exists=weave_exists,
            tiers=chains.get(name),
            converted=converted.get(name, set()),
            report=report,
            file=name,
            held=name in held,
        )

    # Pass 3: the documents whose drift setting one below still depends on. They stay v1
    # with it: migrating only one half would let the next run guess the other.
    trial = Report()
    for name in docs:
        migrate(name, trial)
    held = {split.other_file for split in trial.split}

    report = Report()
    for dirpath, dirnames, filenames in os.walk(source):
        dirnames.sort()
        here = Path(dirpath)
        for filename in sorted(filenames):
            src = here / filename
            out = dest / src.relative_to(source)
            out.parent.mkdir(parents=True, exist_ok=True)
            suffix = src.suffix.lower()
            if not _is_migratable(src.relative_to(source)):
                shutil.copyfile(src, out)
                continue
            data = src.read_bytes()
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                out.write_bytes(data)
                continue
            name = src.relative_to(source).as_posix()
            docs[name] = (text, suffix)
            out.write_bytes(migrate(name, report, held).encode())

    dest.mkdir(parents=True, exist_ok=True)
    if not (source / "weevr.yaml").exists():
        (dest / "weevr.yaml").write_bytes(
            (
                "kind: project\n"
                'config_version: "2.0"\n'
                f"id: {project_id}\n"
                f"name: {project_name(source.name)}\n"
            ).encode()
        )
    return report
