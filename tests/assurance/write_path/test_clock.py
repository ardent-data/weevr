"""The stamp-versus-clock check: a wrong stamp fails unless the clock stepped during its run."""

from __future__ import annotations

import datetime as dt

import pytest

from assurance.write_path.harness import Outcome
from assurance.write_path.sequences import _check_clock

START = dt.datetime(2026, 1, 1, 12, 0, 0, tzinfo=dt.UTC)


def window(seconds: float, steady: float) -> Outcome:
    """A run that took ``seconds`` by the wall clock and ``steady`` by the monotonic one."""
    return Outcome("success", None, (), START, START + dt.timedelta(seconds=seconds), (0.0, steady))


def test_a_stamp_inside_the_window_passes() -> None:
    _check_clock(START + dt.timedelta(seconds=1), window(2, 2), "run 1")


def test_a_stamp_within_the_tolerance_passes() -> None:
    _check_clock(START - dt.timedelta(seconds=4), window(2, 2), "run 1")


def test_a_stamp_outside_a_steady_window_fails() -> None:
    with pytest.raises(AssertionError, match="outside the run's window"):
        _check_clock(START + dt.timedelta(seconds=30), window(2, 2), "run 1")


def test_a_stamp_outside_a_stepped_window_warns() -> None:
    # The wall clock moved back 8 s during a 10 s run.
    with pytest.warns(UserWarning, match="stepped during the run"):
        _check_clock(START - dt.timedelta(seconds=20), window(2, 10), "run 1")
