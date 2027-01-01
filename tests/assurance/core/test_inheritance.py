"""Inheritance against the documented table, over generated tiers and threads."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from assurance.core import inheritance_model as model
from assurance.vacuity import hit, requires_cases
from weevr.config.inheritance import CascadeTier, apply_tiers

LEVELS = ("project", "loom", "weave")

# --- the model, on worked examples ---------------------------------------------------------


def test_the_nearest_tier_supplies_a_whole_value_and_the_thread_beats_them_all() -> None:
    defaults = [{"write": {"mode": "merge", "keys": ["a"]}}, {"write": {"mode": "append"}}]
    got = model.inherit(defaults, [], {"target": {"alias": "t"}})
    assert got["write"] == {"mode": "append"}
    got = model.inherit(defaults, [], {"target": {"alias": "t"}, "write": {"mode": "overwrite"}})
    assert got["write"] == {"mode": "overwrite"}


def test_naming_lands_in_the_target_unless_the_target_sets_its_own() -> None:
    defaults = [{"naming": {"columns": "snake_case"}}, {"naming": {"columns": "lower"}}]
    assert model.inherit(defaults, [], {"target": {}})["target"]["naming"] == {"columns": "lower"}
    own = {"target": {"naming": {"columns": "upper"}}}
    assert model.inherit(defaults, [], own)["target"]["naming"] == {"columns": "upper"}


def test_audit_columns_merge_by_name_with_the_threads_controls() -> None:
    defaults = [
        {"target": {"audit_columns": {"_a": "1", "_b": "1"}}},
        {"target": {"audit_columns": {"_b": "2"}}},
    ]
    thread = {"target": {"audit_columns": {"_c": "3"}}}
    columns = model.inherit(defaults, [], thread)["target"]["audit_columns"]
    assert columns == {"_a": "1", "_b": "2", "_c": "3"}
    off = {"target": {"audit_columns": {"_c": "3"}, "audit_template_inherit": False}}
    assert model.inherit(defaults, [], off)["target"]["audit_columns"] == {"_c": "3"}
    exclude = {"target": {"audit_columns_exclude": ["_a*"]}}
    assert model.inherit(defaults, [], exclude)["target"]["audit_columns"] == {"_b": "2"}


def test_exports_merge_by_name_and_a_disabled_one_is_removed() -> None:
    defaults = [{"exports": [{"name": "e1", "path": "p"}, {"name": "e2", "path": "p"}]}]
    thread = {
        "target": {},
        "exports": [{"name": "e1", "path": "q"}, {"name": "e2", "enabled": False}],
    }
    assert model.inherit(defaults, [], thread)["exports"] == [{"name": "e1", "path": "q"}]


# --- generated tiers and threads -----------------------------------------------------------

SMALL = st.one_of(st.integers(0, 3), st.sampled_from(["a", "b"]), st.booleans())
VALUES = st.one_of(
    SMALL,
    st.lists(SMALL, max_size=2),
    st.dictionaries(st.sampled_from("xy"), SMALL, max_size=2),
)
COLUMNS = st.dictionaries(st.sampled_from(["_c1", "_c2", "_x1"]), st.sampled_from(["e1", "e2"]))
NAMING = st.fixed_dictionaries({"columns": st.sampled_from(["snake_case", "lower", "upper"])})
POLICIES = st.fixed_dictionaries(
    {},
    optional={
        "on_warp_violation": st.sampled_from(["abort", "warn"]),
        "drift": st.sampled_from(
            [{"tables": "abort"}, {"columns": "add"}, {"tables": "create", "columns": "abort"}]
        ),
        "storage": st.sampled_from(
            [
                {"deletion_vectors": False},
                {"deletion_vectors": None, "v_order": True},
                {"properties": {"a": "1"}, "v_order": False},
                {"properties": {"a": "2", "b": "3"}},
            ]
        ),
    },
)
EXPORTS = st.lists(
    st.fixed_dictionaries(
        {"name": st.sampled_from(["e1", "e2", "e3"])},
        optional={
            "enabled": st.sampled_from([False, False, True]),
            "path": st.sampled_from(["p", "q"]),
        },
    ),
    min_size=1,
    max_size=3,
    unique_by=lambda entry: entry["name"],
)
# Templates as audit-templates.md writes them: flat, or nested under ``columns``.
TEMPLATES = st.dictionaries(
    st.sampled_from(["lineage", "stamp"]),
    st.one_of(COLUMNS, COLUMNS.map(lambda columns: {"columns": columns})),
    max_size=2,
)
CONNECTIONS = st.dictionaries(
    st.sampled_from(["k1", "k2"]), st.fixed_dictionaries({"ws": SMALL}), max_size=2
)
# ``write`` takes its own settings only; the cascade doesn't look at their values.
WRITES = VALUES.map(lambda value: {"match_keys": value})


@st.composite
def tier_defaults(draw: st.DrawFn) -> dict[str, Any] | None:
    block: dict[str, Any] = {}
    for key in ("write", "execution", "tags"):
        if draw(st.booleans()):
            block[key] = draw(WRITES if key == "write" else VALUES)
    if draw(st.booleans()):
        block["naming"] = draw(NAMING)
    if draw(st.booleans()):
        target: dict[str, Any] = copy.deepcopy(draw(POLICIES))
        if draw(st.booleans()):
            target["audit_columns"] = draw(COLUMNS)
        block["target"] = target
    if draw(st.booleans()):
        block["exports"] = draw(EXPORTS)
    return block or None


@st.composite
def tiers(draw: st.DrawFn) -> list[CascadeTier]:
    count = draw(st.integers(0, len(LEVELS)))
    chain = []
    for i in range(count):
        defaults = draw(tier_defaults())
        templates = draw(TEMPLATES) or None
        if templates and draw(st.booleans()):
            # Reference one of the tier's own templates, so its columns reach the result.
            defaults = dict(defaults or {})
            target = dict(defaults.get("target") or {})
            target["audit_template"] = draw(st.sampled_from(sorted(templates)))
            defaults["target"] = target
        chain.append(
            CascadeTier(
                LEVELS[i],
                defaults=defaults,
                audit_templates=templates,
                connections=draw(CONNECTIONS) or None,
            )
        )
    return chain


def _references_a_template(chain: list[CascadeTier]) -> bool:
    return any(((tier.defaults or {}).get("target") or {}).get("audit_template") for tier in chain)


@st.composite
def threads(draw: st.DrawFn) -> dict[str, Any]:
    target: dict[str, Any] = {"alias": "own.table", **copy.deepcopy(draw(POLICIES))}
    if draw(st.booleans()):
        target["naming"] = draw(NAMING)
    if draw(st.booleans()):
        target["audit_columns"] = draw(COLUMNS)
    # Three outcomes of one draw: turning inheritance off is the case that matters.
    inherit = draw(st.sampled_from([False, None, True]))
    if inherit is not None:
        target["audit_template_inherit"] = inherit
    if draw(st.booleans()):
        target["audit_columns_exclude"] = draw(
            st.lists(st.sampled_from(["_c1", "_x*"]), max_size=2)
        )
    thread: dict[str, Any] = {"target": target}
    for key in ("write", "execution"):
        if draw(st.booleans()):
            thread[key] = draw(WRITES if key == "write" else VALUES)
    if draw(st.booleans()):
        thread["exports"] = draw(EXPORTS)
    if draw(st.booleans()):
        thread["connections"] = draw(CONNECTIONS)
    return thread


def _note_cases(chain: list[CascadeTier], thread: dict[str, Any]) -> None:
    blocks = [tier.defaults for tier in chain if tier.defaults]
    if len(blocks) >= 2:
        hit("several_tiers")
    if any("naming" in block for block in blocks) and "naming" not in thread["target"]:
        hit("naming_inherited")
    if any(
        key in (block.get("target") or {})
        for block in blocks
        for key in ("drift", "storage", "on_warp_violation")
    ):
        hit("policy_inherited")
    if thread["target"].get("audit_template_inherit") is False and any(
        (block.get("target") or {}).get("audit_columns") for block in blocks
    ):
        hit("inherit_off")
    if thread["target"].get("audit_columns_exclude"):
        hit("excluded")
    if any(e.get("enabled") is False for b in blocks for e in b.get("exports") or []):
        hit("export_disabled")


def _shared(result: Any, tiers_: list[CascadeTier]) -> list[str]:
    """Paths in ``result`` holding a mutable object that a tier also holds."""
    owned: set[int] = set()

    def collect(value: Any) -> None:
        if isinstance(value, dict | list):
            owned.add(id(value))
            for item in value.values() if isinstance(value, dict) else value:
                collect(item)

    for tier in tiers_:
        collect(tier.defaults)
        collect(tier.audit_templates)
        collect(tier.connections)
    found: list[str] = []

    def walk(value: Any, path: str) -> None:
        if isinstance(value, dict | list):
            if id(value) in owned:
                found.append(path or "/")
            items = value.items() if isinstance(value, dict) else enumerate(value)
            for key, item in items:
                walk(item, f"{path}/{key}")

    walk(result, "")
    return found


@pytest.mark.guarantee("inheritance.most-specific-wins", control="apply the tiers innermost first")
@requires_cases(
    several_tiers=10,
    naming_inherited=6,
    policy_inherited=5,
    inherit_off=1,
    excluded=3,
    export_disabled=6,
)
@example(
    chain=[CascadeTier("loom", {"target": {"audit_columns": {"_c1": "e1"}}})],
    thread={"target": {"alias": "own.table", "audit_template_inherit": False}},
)
@given(chain=tiers(), thread=threads())
def test_a_thread_inherits_as_the_table_says(chain: list[CascadeTier], thread: dict) -> None:
    _note_cases(chain, thread)
    expected = model.inherit(
        [tier.defaults for tier in chain], [tier.connections for tier in chain], thread
    )
    got = model.documented(apply_tiers(chain, copy.deepcopy(thread)))
    want = model.documented(expected)
    if _references_a_template(chain):
        # The model leaves out template merging (where template columns fall among inline
        # ones); the sharing and mutation properties below still cover referenced templates.
        for side in (got, want):
            side["target"].pop("audit_columns", None)
    assert got == want


@given(tiers(), threads())
def test_inheriting_changes_neither_the_tiers_nor_the_thread(
    chain: list[CascadeTier], thread: dict
) -> None:
    def state() -> list:
        return [(t.defaults, t.audit_templates, t.connections) for t in chain]

    before = (copy.deepcopy(state()), copy.deepcopy(thread))
    apply_tiers(chain, thread)
    assert (state(), thread) == before


@requires_cases(referenced_template=4)
@given(tiers(), threads())
def test_a_result_shares_no_mutable_value_with_a_tier(
    chain: list[CascadeTier], thread: dict
) -> None:
    if _references_a_template(chain):
        hit("referenced_template")
    assert _shared(apply_tiers(chain, copy.deepcopy(thread)), chain) == []


@given(tiers(), threads(), threads())
def test_one_threads_result_cant_change_another_threads(
    chain: list[CascadeTier], first: dict, second: dict
) -> None:
    fresh = apply_tiers(chain, copy.deepcopy(second))
    resolved = apply_tiers(chain, copy.deepcopy(first))

    def scribble(value: Any) -> None:
        if isinstance(value, dict):
            for item in value.values():
                scribble(item)
            value["scribbled"] = True
        elif isinstance(value, list):
            for item in value:
                scribble(item)
            value.append("scribbled")

    scribble(resolved)
    assert apply_tiers(chain, copy.deepcopy(second)) == fresh
