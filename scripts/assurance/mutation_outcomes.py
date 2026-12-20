"""Pytest plugin: record each test's outcome as JSON lines for the mutant scorer.

Loaded with ``-p mutation_outcomes`` (this directory on ``PYTHONPATH``); writes to the file
named by ``MUTATION_OUTCOMES``. One line per report: ``{"nodeid", "failed"}``. A test failed
when any phase (setup, call, teardown) failed, which includes a strict XPASS; an xfail is
not a failure. A module that fails to collect is recorded under its own node id. Under
xdist the controller receives every worker's reports, so one file holds the whole run.
"""

from __future__ import annotations

import json
import os
from typing import Any

ENV = "MUTATION_OUTCOMES"


def _write(nodeid: str, failed: bool) -> None:
    path = os.environ.get(ENV)
    if not path:
        return
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"nodeid": nodeid, "failed": failed}) + "\n")


def pytest_runtest_logreport(report: Any) -> None:
    """Record a test phase's outcome."""
    if os.environ.get("PYTEST_XDIST_WORKER"):
        return  # a worker's own copy; the controller records it
    _write(report.nodeid, bool(report.failed))


def pytest_collectreport(report: Any) -> None:
    """Record a collection failure (a module that no longer imports)."""
    if report.failed and not os.environ.get("PYTEST_XDIST_WORKER"):
        _write(report.nodeid, True)


def read_outcomes(path: str | os.PathLike[str]) -> dict[str, bool]:
    """Fold a recorded file into ``{nodeid: failed}`` (failed if any phase failed)."""
    outcomes: dict[str, bool] = {}
    try:
        with open(path, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
    except FileNotFoundError:
        return outcomes
    for line in lines:
        if not line.strip():
            continue
        try:
            item = json.loads(line)
        except ValueError:
            continue  # a line cut short when the run was killed mid-write
        outcomes[item["nodeid"]] = outcomes.get(item["nodeid"], False) or bool(item["failed"])
    return outcomes
