"""The known-divergence list stays exact: every entry changes an expected result."""

from __future__ import annotations

import pytest

import assurance.write_path.lanes as lanes_
from assurance.covering import Spec
from assurance.write_path.divergences import DIVERGENCES, of_family
from assurance.write_path.families import FAMILIES
from assurance.write_path.sequences import case_for, case_ids
from assurance.write_path.specs import CDC, MERGE, SCD2, TYPE_1

SPECS = {spec.family: spec for spec in (MERGE, TYPE_1, SCD2, CDC)}
# Families checked outside the sequence runner, each by its own test module.
OTHER_FAMILIES = {"drift"}


def test_every_entry_belongs_to_a_family_and_says_what_differs() -> None:
    for name, entry in DIVERGENCES.items():
        assert entry.name == name
        assert entry.families and set(entry.families) <= set(FAMILIES) | OTHER_FAMILIES
        assert entry.documented and entry.engine and entry.fix


def _results(spec: Spec, divergences: frozenset[str]) -> list:
    results = []
    for case_id in case_ids(spec):
        case = case_for(spec, case_id, None)
        family = FAMILIES[spec.family](case.config)
        lanes = lanes_.pack(
            case.histories,
            case.offset,
            null_keys_match=family.null_keys_match,
            shapes=family.shapes,
        )
        target = None
        batches = family.batches(lanes, case.seed)
        for run, batch in enumerate(batches, start=1):
            target = family.step(target, batch, divergences, run)
            results.append(sorted(target, key=repr))
    return results


@pytest.mark.parametrize("family", sorted(f for f in SPECS if of_family(f)))
def test_every_entry_changes_an_expected_result(family: str) -> None:
    listed = of_family(family)
    with_all = _results(SPECS[family], listed)
    for name in listed:
        assert _results(SPECS[family], listed - {name}) != with_all, f"{name} changes nothing"
