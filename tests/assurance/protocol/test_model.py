"""The protocol model: every scenario ends as declared."""

from __future__ import annotations

import ast

import pytest

from assurance.protocol import model, tlc
from assurance.registry import REGISTRY_PATH, load_registry

SCENARIOS = model.scenarios()


def test_every_scenario_sets_exactly_the_models_constants() -> None:
    declared = set(model.constants())
    assert declared, "no constants read from the model"
    for scenario in SCENARIOS:
        assert set(scenario.constants) == declared, scenario.name


def test_every_scenario_expects_clean_or_a_model_invariant() -> None:
    for scenario in SCENARIOS:
        assert scenario.expect in ("clean", *model.INVARIANTS), scenario.name


def _tests_in(file: str) -> set[str]:
    tree = ast.parse((model.HERE / file).read_text())
    return {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}


def test_every_counterexample_has_a_replay_against_the_engine() -> None:
    for scenario in SCENARIOS:
        if scenario.expect == "clean":
            continue
        assert scenario.replay, f"{scenario.name} has no replay"
        file, _, name = scenario.replay.partition("::")
        assert name in _tests_in(file), f"{scenario.name}: no test {scenario.replay}"


def test_a_relaxed_assumption_is_a_registered_one() -> None:
    registered = {a.name for a in load_registry(REGISTRY_PATH).assumptions()}
    for scenario in SCENARIOS:
        if scenario.assumption is not None:
            assert scenario.assumption in registered, scenario.name


@pytest.mark.tla
@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.name)
def test_a_scenario_ends_as_declared(scenario: model.Scenario) -> None:
    result = tlc.check(model.SPEC, model.config(scenario))
    got = "clean" if result.outcome == "clean" else result.invariant
    assert got == scenario.expect, result.output[-4000:]
