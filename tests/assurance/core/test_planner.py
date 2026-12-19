"""Weave plans against the documented dependency rules, over generated weaves."""

from __future__ import annotations

import random
from collections.abc import Sequence

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from assurance.core import planner_model as model
from assurance.vacuity import hit, requires_cases
from weevr.engine.planner import ExecutionPlan, _topological_sort, build_plan
from weevr.errors.exceptions import ConfigError
from weevr.model.thread import Thread
from weevr.model.weave import ConditionSpec, ThreadEntry

NAMES = [f"t{i}" for i in range(7)]
# Building Thread models per example is slower than Hypothesis's default budget expects.
SLOW = settings(suppress_health_check=[HealthCheck.too_slow])

Weave = tuple[list[str], dict[str, list[str]], dict[str, list[str]]]


# --- the model, on worked examples ---------------------------------------------------------


def test_the_model_puts_each_thread_one_past_its_deepest_dependency() -> None:
    edges = model.dependencies(["a", "b", "c"], {"c": ["a"]}, {"c": ["b"], "b": ["a"]})
    assert edges == {"a": set(), "b": {"a"}, "c": {"a", "b"}}
    assert model.levels(["a", "b", "c"], edges) == {"a": 0, "b": 1, "c": 2}


def test_the_model_measures_the_shortest_cycle() -> None:
    assert model.shortest_cycle({"a": {"a"}}) == 1
    assert model.shortest_cycle({"a": {"b"}, "b": {"c"}, "c": {"a"}}) == 3
    assert model.shortest_cycle({"a": {"b"}, "b": set()}) is None


def test_the_model_finds_cycles_including_a_thread_on_itself() -> None:
    assert model.levels(["a"], {"a": {"a"}}) is None
    assert model.levels(["a", "b", "c"], {"a": {"c"}, "b": {"a"}, "c": {"b"}}) is None
    assert model.is_cycle(["a", "c", "b", "a"], {"a": {"c"}, "b": {"a"}, "c": {"b"}})
    assert not model.is_cycle(["a", "b", "a"], {"a": {"c"}, "b": {"a"}, "c": {"b"}})


# --- generated weaves ----------------------------------------------------------------------


@st.composite
def weaves(draw: st.DrawFn, cycles: bool = True) -> Weave:
    """Thread names, declared dependencies (repeats and self-references allowed) and reads."""
    names = NAMES[: draw(st.integers(1, len(NAMES)))]
    declared: dict[str, list[str]] = {}
    reads: dict[str, list[str]] = {}
    for index, name in enumerate(names):
        pool = names if cycles else names[:index]
        declared[name] = draw(st.lists(st.sampled_from(pool), max_size=4)) if pool else []
        # Reading your own target is not a dependency, so reads come from the others.
        others = [other for other in pool if other != name]
        reads[name] = (
            draw(st.lists(st.sampled_from(others), max_size=2, unique=True)) if others else []
        )
    return names, declared, reads


@st.composite
def rings(draw: st.DrawFn) -> Weave:
    """A weave whose only cycle runs through three or more threads, plus acyclic extras."""
    names, declared, reads = draw(weaves(False))
    size = draw(st.integers(3, len(NAMES)))
    names = NAMES[: max(size, len(names))]
    ring = draw(st.permutations(names))[:size]
    for name in names:
        declared.setdefault(name, [])
        reads.setdefault(name, [])
    for here, there in zip(ring, ring[1:] + ring[:1], strict=True):
        declared[here] = [*declared[here], there]
    return names, declared, reads


def _thread(name: str, reads: Sequence[str]) -> Thread:
    sources = {f"s{i}": {"type": "delta", "alias": f"tbl.{other}"} for i, other in enumerate(reads)}
    return Thread.model_validate(
        {
            "name": name,
            "config_version": "2.0",
            "sources": sources or {"src": {"type": "delta", "alias": "ext.src"}},
            "target": {"alias": f"tbl.{name}"},
        }
    )


def _plan(weave: Weave, order: Sequence[str] | None = None) -> ExecutionPlan:
    names, declared, reads = weave
    order = list(order or names)
    threads = {name: _thread(name, reads[name]) for name in order}
    entries = [ThreadEntry(name=name, dependencies=declared[name] or None) for name in order]
    return build_plan("w", threads, entries)


def _note_shape(weave: Weave) -> None:
    names, declared, reads = weave
    if any(name in declared[name] for name in names):
        hit("self_loop")
    if any(len(deps) != len(set(deps)) for deps in declared.values()):
        hit("repeated_dependency")
    if any(reads[name] for name in names):
        hit("inferred")


def _check(weave: Weave) -> None:
    names, declared, reads = weave
    edges = model.dependencies(names, declared, reads)
    expected = model.levels(names, edges)
    if expected is None:
        hit("cycle")
        shortest = model.shortest_cycle(edges)
        if shortest is not None and shortest >= 3:
            hit("long_cycle")
        with pytest.raises(ConfigError) as info:
            _plan(weave)
        diagnostic = info.value.diagnostics[0]
        assert diagnostic.code == "D101"
        assert model.is_cycle(list(diagnostic.expected), edges), diagnostic.expected
        return
    hit("acyclic")
    plan = _plan(weave)
    groups = plan.execution_order
    placed = [name for group in groups for name in group]
    assert sorted(placed) == sorted(names), "every thread runs exactly once"
    group_of = {name: i for i, group in enumerate(groups) for name in group}
    for name in names:
        for dep in edges[name]:
            assert group_of[dep] < group_of[name], f"{dep} must finish before {name} starts"
    assert group_of == expected, "each thread runs in the earliest group its dependencies allow"
    assert {name: set(deps) for name, deps in plan.dependencies.items()} == edges
    assert all(len(deps) == len(set(deps)) for deps in plan.dependencies.values())


@pytest.mark.guarantee(
    "weave.dependencies-run-first",
    control="release a thread while a dependency is pending; miss cycles of three or more threads",
)
@requires_cases(cycle=14, long_cycle=3, acyclic=2, self_loop=7, repeated_dependency=12, inferred=13)
@SLOW
@given(st.one_of(weaves(), rings()))
def test_a_weave_plans_each_thread_after_its_dependencies(weave: Weave) -> None:
    _note_shape(weave)
    _check(weave)


@pytest.mark.guarantee(
    "weave.dependencies-run-first", control="schedule only the first ready thread of each group"
)
@requires_cases(acyclic=16)
@SLOW
@given(weaves(False))
def test_an_acyclic_weave_always_plans(weave: Weave) -> None:
    _check(weave)


@SLOW
@given(weaves(False), st.randoms(use_true_random=False))
def test_the_order_of_entries_and_dependency_lists_changes_nothing(
    weave: Weave, rnd: random.Random
) -> None:
    names, declared, reads = weave
    shuffled = rnd.sample(names, len(names))
    reordered = {name: rnd.sample(deps, len(deps)) for name, deps in declared.items()}
    assert (
        _plan((names, reordered, reads), shuffled).execution_order == _plan(weave).execution_order
    )


@pytest.mark.guarantee(
    "weave.dependencies-run-first", control="count a repeated dependency entry twice"
)
@requires_cases(repeated_dependency=11)
@given(weaves(False))
def test_a_repeated_dependency_entry_still_schedules_every_thread(weave: Weave) -> None:
    names, declared, _ = weave
    if any(len(deps) != len(set(deps)) for deps in declared.values()):
        hit("repeated_dependency")
    groups = _topological_sort(list(names), declared)
    expected = model.levels(names, model.dependencies(names, declared, {}))
    assert expected is not None
    assert {name: i for i, group in enumerate(groups) for name in group} == expected


# --- several writers of one target ---------------------------------------------------------

SHARED = "tbl.shared"
Shared = tuple[list[str], list[str], dict[str, list[str]], set[str]]


@st.composite
def shared_targets(draw: st.DrawFn) -> Shared:
    """Writers of one target, other threads, consumers of it, declared deps and conditions.

    Declared dependencies only point at threads earlier in a drawn order, so they never cycle.
    """
    diamond = draw(st.booleans())
    writers = [f"w{i}" for i in range(draw(st.integers(3 if diamond else 2, 4)))]
    others = [f"m{i}" for i in range(draw(st.integers(0, 2)))]
    consumers = [f"c{i}" for i in range(draw(st.integers(1, 2)))]
    order = draw(st.permutations([*writers, *others]))
    declared: dict[str, list[str]] = {}
    for index, name in enumerate(order):
        earlier = list(order[:index])
        declared[name] = draw(st.lists(st.sampled_from(earlier), max_size=3)) if earlier else []
    if draw(st.booleans()):
        # Often put the writers in one chain, possibly through the other threads.
        chain = [w for w in order if w in writers]
        for before, after in zip(chain, chain[1:], strict=False):
            if not draw(st.booleans()) or after not in declared:
                declared[after] = [*declared[after], before]
    if diamond:
        # A diamond: two unordered writers, a third after both, the rest after that one.
        first, second, joint, *rest = writers
        declared = {name: [] for name in order}
        declared[joint] = [first, second]
        for after in rest:
            declared[after] = [joint]
    for consumer in consumers:
        declared[consumer] = []
    gating = draw(st.sampled_from(["none", "some", "all"]))
    gated = {
        "none": set(),
        "some": {w for w in writers if draw(st.booleans())},
        "all": set(writers),
    }[gating]
    return writers, consumers, declared, gated


def _shared_plan(case: Shared) -> ExecutionPlan:
    writers, consumers, declared, gated = case
    threads: dict[str, Thread] = {}
    for name in declared:
        reads = ["shared"] if name in consumers else []
        thread = _thread(name, reads).model_dump(by_alias=True, exclude_none=True)
        if name in writers:
            thread["target"] = {"alias": SHARED}
        threads[name] = Thread.model_validate(thread)
    entries = [
        ThreadEntry(
            name=name,
            dependencies=deps or None,
            condition=ConditionSpec(when="true") if name in gated else None,
        )
        for name, deps in declared.items()
    ]
    return build_plan("w", threads, entries)


@pytest.mark.guarantee(
    "weave.dependencies-run-first",
    control=(
        "resolve a chained target to its first writer; skip adjacent writers when checking "
        "the chain; reject writers listed downstream-first"
    ),
)
@requires_cases(chained=5, gated=3, rejected=10, diamond=5)
@SLOW
@given(shared_targets())
def test_a_target_with_several_writers_follows_the_documented_rules(case: Shared) -> None:
    writers, consumers, declared, gated = case
    last = model.last_of_chain(writers, declared)
    all_gated = gated == set(writers)
    if last is None and not all_gated:
        hit("rejected")
        if any(len(set(declared[w]) & set(writers)) >= 2 for w in writers):
            hit("diamond")
        with pytest.raises(ConfigError) as info:
            _shared_plan(case)
        assert info.value.diagnostics[0].code == "D102"
        return
    plan = _shared_plan(case)
    for consumer in consumers:
        upstream_writers = set(plan.dependencies[consumer]) & set(writers)
        if last is not None and all_gated:
            # The docs give both rules and don't say which wins when both apply.
            assert upstream_writers in ({last}, set(writers))
        elif last is not None:
            hit("chained")
            assert upstream_writers == {last}, "consumers wait for the last writer"
        else:
            hit("gated")
            assert upstream_writers == set(writers), "consumers wait for every gated writer"
