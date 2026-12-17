"""The known-divergence list stays exact: every entry changes an expected result."""

from __future__ import annotations

import assurance.write_path.lanes as lanes_
from assurance.write_path.divergences import DIVERGENCES, of_family
from assurance.write_path.model import merge
from assurance.write_path.sequences import case_for, case_ids, merge_options
from assurance.write_path.specs import MERGE

FAMILIES = {"merge"}


def test_every_entry_belongs_to_a_family_and_says_what_differs() -> None:
    for name, entry in DIVERGENCES.items():
        assert entry.name == name
        assert entry.family in FAMILIES
        assert entry.documented and entry.engine and entry.fix


def _merge_results(divergences: frozenset[str]) -> list:
    results = []
    for case_id in case_ids(MERGE):
        case = case_for(MERGE, case_id, None)
        options = merge_options(case.config)
        lanes = lanes_.pack(case.histories, case.offset)
        flag = bool(case.config["flag_in_source"])
        target = None
        for batch in lanes_.batches(lanes, flag=flag, seed=case.seed):
            target = merge(target, batch, options, divergences)
            results.append(sorted(target, key=repr))
    return results


def test_every_merge_entry_changes_an_expected_result() -> None:
    listed = of_family("merge")
    with_all = _merge_results(listed)
    for name in listed:
        assert _merge_results(listed - {name}) != with_all, f"{name} changes no expected row"
