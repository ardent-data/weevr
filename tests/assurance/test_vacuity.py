"""Tests for the Hypothesis profiles and the anti-vacuity check."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from assurance.hypothesis_profiles import DEFAULT_PROFILE, PROFILES
from assurance.vacuity import hit, requires_cases

pytest_plugins = ["pytester"]


def test_profiles_are_registered() -> None:
    for name in PROFILES:
        settings.get_profile(name)
    assert settings.get_profile("ci").derandomize is True
    assert settings.get_profile("ci").database is None
    assert settings.get_profile("milestone").derandomize is True
    assert settings.get_profile("milestone").max_examples > settings.get_profile("ci").max_examples
    assert settings.get_profile("campaign").derandomize is False


def test_default_profile_is_ci() -> None:
    assert DEFAULT_PROFILE == "ci"
    assert settings.get_current_profile_name() in PROFILES


def test_thresholds_met() -> None:
    @requires_cases(negative=1, positive=1)
    @given(st.integers())
    def prop(n: int) -> None:
        hit("negative" if n < 0 else "positive")

    prop()


def test_threshold_missed_fails_with_counts() -> None:
    @requires_cases(above_a_million=1)
    @given(st.integers(min_value=0, max_value=10))
    def prop(n: int) -> None:
        if n > 1_000_000:
            hit("above_a_million")

    with pytest.raises(AssertionError, match=r"above_a_million: 0 of 1"):
        prop()


def test_hit_outside_a_checked_test_is_an_error() -> None:
    with pytest.raises(RuntimeError, match="requires_cases"):
        hit("anything")


def test_thresholds_must_be_positive() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        requires_cases(label=0)


def test_decorated_property_runs_under_pytest(pytester: pytest.Pytester) -> None:
    pytester.makeconftest('pytest_plugins = ["assurance.hypothesis_profiles"]\n')
    pytester.makepyfile(
        """
        from hypothesis import given, strategies as st
        from assurance.vacuity import hit, requires_cases

        @requires_cases(even=3)
        @given(st.integers())
        def test_prop(n):
            if n % 2 == 0:
                hit("even")
        """
    )
    pytester.runpytest().assert_outcomes(passed=1)


def test_campaign_records_a_seed(pytester: pytest.Pytester) -> None:
    pytester.makeconftest('pytest_plugins = ["assurance.hypothesis_profiles"]\n')
    pytester.makepyfile("def test_nothing():\n    pass\n")
    result = pytester.runpytest("--hypothesis-profile=campaign")
    result.stdout.fnmatch_lines(["*hypothesis campaign seed: *"])


def test_campaign_keeps_a_non_integer_seed(pytester: pytest.Pytester) -> None:
    pytester.makeconftest('pytest_plugins = ["assurance.hypothesis_profiles"]\n')
    pytester.makepyfile("def test_nothing():\n    pass\n")
    result = pytester.runpytest("--hypothesis-profile=campaign", "--hypothesis-seed=random")
    result.assert_outcomes(passed=1)
    result.stdout.fnmatch_lines(["*hypothesis campaign seed: random*"])
