"""The protocol model: every scenario ends as declared."""

from __future__ import annotations

import pytest

from assurance.protocol import model, tlc

SCENARIOS = model.scenarios()


def test_every_scenario_sets_exactly_the_models_constants() -> None:
    declared = set(model.constants())
    assert declared, "no constants read from the model"
    for scenario in SCENARIOS:
        assert set(scenario.constants) == declared, scenario.name


def test_every_scenario_expects_clean_or_a_model_invariant() -> None:
    for scenario in SCENARIOS:
        assert scenario.expect in ("clean", *model.INVARIANTS), scenario.name


@pytest.mark.tla
@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.name)
def test_a_scenario_ends_as_declared(scenario: model.Scenario) -> None:
    result = tlc.check(model.SPEC, model.config(scenario))
    got = "clean" if result.outcome == "clean" else result.invariant
    assert got == scenario.expect, result.output[-4000:]
