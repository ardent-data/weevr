"""Tests for the covering arrays built from a declared spec."""

from __future__ import annotations

import itertools

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from assurance.covering import (
    Factor,
    Spec,
    SpecError,
    allowed_pairs,
    assert_covered,
    histories,
    pairwise,
    reached_pairs,
    reached_transitions,
)
from assurance.vacuity import hit, requires_cases


@st.composite
def specs(draw: st.DrawFn) -> Spec:
    """Specs with 2-5 factors of 2-3 levels, a few forbidden combinations and a step graph."""
    sizes = draw(st.lists(st.integers(2, 3), min_size=2, max_size=5))
    factors = tuple(Factor(f"f{i}", tuple(f"l{n}" for n in range(s))) for i, s in enumerate(sizes))
    level = st.sampled_from(factors).flatmap(
        lambda f: st.tuples(st.just(f.name), st.sampled_from(f.levels))
    )
    forbidden = draw(st.lists(st.lists(level, min_size=2, max_size=3).map(dict), max_size=3))
    steps = [f"s{n}" for n in range(draw(st.integers(1, 4)))]
    nexts = st.lists(st.sampled_from(steps), min_size=1, unique=True).map(tuple)
    then = {step: draw(nexts) for step in steps}
    try:
        return Spec("random", factors, tuple(forbidden), tuple(steps), then, runs=3)
    except SpecError:
        assume(False)
        raise


@requires_cases(forbidden=10, several_configs_dropped=5)
@given(specs())
def test_pairwise_holds_every_allowed_pair_and_no_forbidden_combination(spec: Spec) -> None:
    configs = pairwise(spec)
    if spec.forbidden:
        hit("forbidden")
    if len(configs) < len(spec.configs()) / 2:
        hit("several_configs_dropped")
    assert allowed_pairs(spec) <= reached_pairs(configs)
    for config in configs:
        assert set(config) == {factor.name for factor in spec.factors}
        assert not any(rule.items() <= config.items() for rule in spec.forbidden)


@given(specs())
def test_histories_hold_every_transition_and_only_allowed_ones(spec: Spec) -> None:
    picked = histories(spec)
    assert reached_transitions(picked) == spec.transitions()
    assert all(len(history) == spec.runs and history[0] in spec.start for history in picked)


@given(specs())
def test_the_same_spec_gives_the_same_cases(spec: Spec) -> None:
    assert pairwise(spec) == pairwise(spec)
    assert histories(spec) == histories(spec)


def test_pairwise_is_smaller_than_the_full_product() -> None:
    spec = Spec("f", tuple(Factor(name, (1, 2, 3)) for name in "abcd"))
    assert len(spec.configs()) == 81
    assert 9 <= len(pairwise(spec)) <= 15


def test_one_factor_gives_each_level() -> None:
    spec = Spec("f", (Factor("a", ("x", "y")),))
    assert pairwise(spec) == [{"a": "x"}, {"a": "y"}]


ABC = (Factor("a", (1, 2)), Factor("b", (1, 2)), Factor("c", (1, 2)))


def test_assert_covered_names_each_gap() -> None:
    spec = Spec("merge", ABC, start=("new",), then={"new": ("same",), "same": ("same",)})
    assert_covered(spec, pairwise(spec), histories(spec))
    with pytest.raises(AssertionError, match=r"merge did not reach: pairs .*a=1 \+ b=2"):
        assert_covered(spec, [{"a": 1, "b": 1, "c": 1}], histories(spec))
    with pytest.raises(AssertionError, match="transitions same -> same"):
        assert_covered(spec, pairwise(spec), [("new", "same")])


def test_an_unreachable_pair_is_an_error_not_a_gap() -> None:
    # a=1 + b=1 is allowed, but neither level of c is left for it.
    forbidden = ({"a": 1, "b": 1, "c": 1}, {"a": 1, "b": 1, "c": 2})
    with pytest.raises(SpecError, match=r"leave no case for a=1 \+ b=1"):
        Spec("f", ABC, forbidden)
    directly = Spec("f", ABC, ({"a": 1, "b": 1},))
    assert frozenset({("a", 1), ("b", 1)}) not in reached_pairs(pairwise(directly))


@pytest.mark.parametrize(
    ("build", "fragment"),
    [
        (lambda: Spec("f", (Factor("a", ()),)), "factor 'a' needs distinct levels"),
        (lambda: Spec("f", (Factor("a", (1, 1)),)), "factor 'a' needs distinct levels"),
        (lambda: Spec("f", (Factor("a", (1,)), Factor("a", (2,)))), "repeated factor a"),
        (lambda: Spec("f", ABC, ({"z": 1},)), "unknown level 1 of factor 'z'"),
        (lambda: Spec("f", ABC, ({"a": 9},)), "unknown level 9 of factor 'a'"),
        (lambda: Spec("f", ABC, ({},)), "empty forbidden combination"),
        (lambda: Spec("f", (), start=("x",), then={}), "no next steps declared for x"),
        (lambda: Spec("f", (), then={"x": ("x",)}), "need a start step"),
        (lambda: Spec("f", (), start=("x",), then={"x": ("x",)}, runs=1), "at least two runs"),
        (
            lambda: Spec(
                "f", (), start=("x",), then={"x": ("y",), "y": ("z",), "z": ("z",)}, runs=2
            ),
            "no history of 2 runs has y -> z",
        ),
        (lambda: Spec("big", tuple(Factor(f"f{i}", (1, 2)) for i in range(15))), "32768 comb"),
    ],
)
def test_spec_errors_name_the_family_and_the_problem(build, fragment: str) -> None:
    with pytest.raises(SpecError, match=fragment) as info:
        build()
    assert str(info.value).startswith(("f:", "big:"))


def test_only_the_real_walks_count_against_the_limit() -> None:
    # 14 steps ** 4 runs is over the limit, but the chain allows one walk per start.
    names = [f"s{n}" for n in range(14)]
    chain = {step: (after,) for step, after in itertools.pairwise([*names, names[-1]])}
    chain[names[-1]] = (names[-1],)
    spec = Spec("chain", (), start=tuple(names), then=chain, runs=4)
    assert len(spec.walks()) == 14
    dense = {step: tuple(names) for step in names}
    with pytest.raises(SpecError, match="chain: over 20000 histories of 4 runs"):
        Spec("chain", (), start=tuple(names), then=dense, runs=4)


def test_none_and_false_are_levels_of_their_own() -> None:
    spec = Spec("f", (Factor("a", (None, False, "x")), Factor("b", ("y", "z"))))
    assert len(pairwise(spec)) == 6
    assert {config["a"] for config in pairwise(spec)} == {None, False, "x"}
