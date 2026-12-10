"""Tests for the ``guarantee`` marker: names are checked against the registry at collection."""

from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]

REGISTRY = """\
version: 1
entries:
  - name: area.first-promise
    kind: guarantee
    anchor: area-first-promise
  - name: area.second-promise
    kind: guarantee
    anchor: area-second-promise
  - name: runtime.some-precondition
    kind: assumption
    anchor: runtime-some-precondition
    trust_basis: {class: operational-precondition, evidence: "a test"}
"""


@pytest.fixture
def project(pytester: pytest.Pytester) -> pytest.Pytester:
    """A throwaway test project wired to the plugin and a small registry."""
    pytester.makefile(".yaml", guarantees=REGISTRY)
    pytester.makeini(
        "[pytest]\n"
        "markers =\n    guarantee: cites the guarantee a test guards\n"
        "guarantee_registry = guarantees.yaml\n"
    )
    pytester.makeconftest('pytest_plugins = ["assurance.plugin"]\n')
    return pytester


def test_registered_names_collect_and_run(project: pytest.Pytester) -> None:
    project.makepyfile(
        """
        import pytest

        @pytest.mark.guarantee("area.first-promise", "area.second-promise")
        def test_a():
            pass

        @pytest.mark.guarantee("area.first-promise", control="drop the filter")
        def test_b():
            pass

        def test_unmarked():
            pass
        """
    )
    project.runpytest().assert_outcomes(passed=3)


def test_unknown_name_stops_collection(project: pytest.Pytester) -> None:
    project.makepyfile(
        """
        import pytest

        @pytest.mark.guarantee("area.no-such-promise")
        def test_a():
            pass
        """
    )
    result = project.runpytest()
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*test_unknown_name_stops_collection.py::test_a*"])
    result.stderr.fnmatch_lines(["*area.no-such-promise*"])


@pytest.mark.parametrize(
    "marker",
    [
        'guarantee("runtime.some-precondition")',
        "guarantee()",
        "guarantee(42)",
        'guarantee("area.first-promise", control="")',
        'guarantee("area.first-promise", note="x")',
    ],
    ids=["assumption-name", "no-name", "non-string", "empty-control", "unknown-keyword"],
)
def test_malformed_markers_stop_collection(project: pytest.Pytester, marker: str) -> None:
    project.makepyfile(
        f"""
        import pytest

        @pytest.mark.{marker}
        def test_a():
            pass
        """
    )
    assert project.runpytest().ret == pytest.ExitCode.USAGE_ERROR


def test_every_problem_is_reported_at_once(project: pytest.Pytester) -> None:
    project.makepyfile(
        """
        import pytest

        @pytest.mark.guarantee("area.missing-one")
        def test_a():
            pass

        @pytest.mark.guarantee("area.missing-two")
        def test_b():
            pass
        """
    )
    result = project.runpytest()
    result.stderr.fnmatch_lines(["*area.missing-one*"])
    result.stderr.fnmatch_lines(["*area.missing-two*"])
