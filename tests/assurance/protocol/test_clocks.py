"""The clock guard: a failure is excused only by an observed backward clock step."""

from __future__ import annotations

import pytest

from assurance.protocol import engine


def test_a_failure_without_a_clock_step_still_fails() -> None:
    with pytest.raises(AssertionError), engine.comparable_clocks(lambda: True):
        raise AssertionError("row 2 twice")


def test_a_failure_after_a_backward_step_is_an_expected_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    readings = iter([1000.0, 990.0])  # the wall clock went back 10 s
    monkeypatch.setattr(engine.time, "time", lambda: next(readings))
    with (
        pytest.raises(pytest.xfail.Exception, match="stepped back"),
        engine.comparable_clocks(lambda: True),
    ):
        raise AssertionError("row 2 twice")


def test_a_failure_after_a_step_with_another_outcome_still_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    readings = iter([1000.0, 990.0])
    monkeypatch.setattr(engine.time, "time", lambda: next(readings))
    with pytest.raises(AssertionError), engine.comparable_clocks(lambda: False):
        raise AssertionError("row 3 missing")


def test_a_passing_check_passes_whatever_the_clock_did(monkeypatch: pytest.MonkeyPatch) -> None:
    readings = iter([1000.0, 990.0])
    monkeypatch.setattr(engine.time, "time", lambda: next(readings))
    with engine.comparable_clocks(lambda: True):
        pass
