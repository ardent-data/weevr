"""Hypothesis profiles for property tests, and the pytest hooks that select them.

- ``ci`` (default): derandomized, no example database, so every run of the default
  suite and the commit hook tries the same examples.
- ``milestone``: derandomized with a larger budget, for the slower assurance runs.
- ``campaign``: randomized, for hunting new counterexamples; the run's seed is chosen
  up front and printed in the header so a failing campaign can be replayed with
  ``--hypothesis-seed``.
- ``dev``: randomized with the local example database, for working on a property.

Select one with ``HYPOTHESIS_PROFILE=<name>`` or ``--hypothesis-profile=<name>``.
"""

from __future__ import annotations

import os
import random

import pytest
from hypothesis import settings

PROFILE_ENV = "HYPOTHESIS_PROFILE"
DEFAULT_PROFILE = "ci"
PROFILES = ("ci", "milestone", "campaign", "dev")
_SEED_KEY = pytest.StashKey[str]()

settings.register_profile("ci", derandomize=True, database=None, max_examples=50, deadline=None)
settings.register_profile(
    "milestone", derandomize=True, database=None, max_examples=1000, deadline=None
)
settings.register_profile(
    "campaign", derandomize=False, database=None, max_examples=5000, deadline=None, print_blob=True
)
settings.register_profile("dev", max_examples=100, deadline=None, print_blob=True)
settings.load_profile(os.environ.get(PROFILE_ENV, DEFAULT_PROFILE))


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    """Choose a seed for a campaign run that wasn't given one, before Hypothesis reads it."""
    profile = config.getoption("hypothesis_profile", None) or os.environ.get(
        PROFILE_ENV, DEFAULT_PROFILE
    )
    if profile != "campaign":
        return
    seed = config.getoption("hypothesis_seed", None)
    if seed is None:
        seed = random.SystemRandom().randrange(2**32)
        config.option.hypothesis_seed = str(seed)
    config.stash[_SEED_KEY] = str(seed)


def pytest_report_header(config: pytest.Config) -> str | None:
    """Print a campaign run's seed so its failures can be replayed."""
    seed = config.stash.get(_SEED_KEY, None)
    return None if seed is None else f"hypothesis campaign seed: {seed}"
