"""Fixtures for the write-path checks, and a summary of what they covered."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Generator

import pytest
from pyspark.sql import SparkSession

from spark_helpers import build_session

SUMMARY_KEY = "write_path"
_totals: defaultdict[str, defaultdict[str, float]] = defaultdict(lambda: defaultdict(float))


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Generator[SparkSession, None, None]:
    """The local SparkSession the Spark tests share."""
    session = build_session(tmp_path_factory)
    yield session
    session.stop()


@pytest.fixture
def campaign_seed(request: pytest.FixtureRequest) -> str | None:
    """The run's ``--hypothesis-seed`` (a campaign always has one), else None."""
    seed = request.config.getoption("hypothesis_seed", None)
    return None if seed is None else str(seed)


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    """Add up what each sequence covered, from workers too."""
    if report.when != "call":
        return
    for name, value in report.user_properties:
        if name == SUMMARY_KEY and isinstance(value, dict):
            totals = _totals[value["family"]]
            totals["sequences"] += 1
            totals["seconds"] += report.duration
            for field in ("lanes", "runs", "divergent"):
                totals[field] += value[field]


def pytest_terminal_summary(terminalreporter: pytest.TerminalReporter) -> None:
    """One line per family: sequences, lanes, runs, divergent lane results, seconds."""
    if not _totals:
        return
    terminalreporter.section("write-path differential")
    for family, totals in sorted(_totals.items()):
        terminalreporter.write_line(
            f"{family}: {totals['sequences']:.0f} sequences, {totals['lanes']:.0f} lanes, "
            f"{totals['runs']:.0f} runs, {totals['divergent']:.0f} lane results set by a "
            f"known divergence, {totals['seconds']:.0f} s"
        )
