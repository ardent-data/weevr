"""Tests for the ``guarantee`` marker: names are checked against the registry at collection."""

from __future__ import annotations

import json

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


def test_index_lists_mechanisms_and_controls(project: pytest.Pytester) -> None:
    project.makepyfile(
        """
        import pytest

        @pytest.mark.guarantee("area.first-promise", control="drop the filter")
        def test_controlled():
            pass

        @pytest.mark.guarantee("area.first-promise", "area.second-promise")
        def test_uncontrolled():
            pass
        """
    )
    result = project.runpytest("--collect-only", "--guarantee-index=index.json")
    assert result.ret == pytest.ExitCode.OK
    index = json.loads((project.path / "index.json").read_text())
    assert index["version"] == 1
    by_name = {g["name"]: g for g in index["guarantees"]}
    first = by_name["area.first-promise"]
    assert first["kind"] == "guarantee"
    assert first["complete"] is True
    assert sorted((m["nodeid"].split("::")[-1], m["controlled"]) for m in first["mechanisms"]) == [
        ("test_controlled", True),
        ("test_uncontrolled", False),
    ]
    second = by_name["area.second-promise"]
    assert second["complete"] is False
    assert [m["controlled"] for m in second["mechanisms"]] == [False]
    (assumption,) = index["assumptions"]
    assert assumption == {
        "name": "runtime.some-precondition",
        "trust_basis": {"class": "operational-precondition", "evidence": "a test"},
        "relied_on_by": [],
    }


def test_index_shows_a_guarantee_with_no_mechanism(project: pytest.Pytester) -> None:
    project.makepyfile("def test_unmarked():\n    pass\n")
    project.runpytest("--collect-only", "--guarantee-index=index.json")
    index = json.loads((project.path / "index.json").read_text())
    for guarantee in index["guarantees"]:
        assert guarantee["mechanisms"] == []
        assert guarantee["complete"] is False


def test_invalid_registry_is_a_usage_error(project: pytest.Pytester) -> None:
    project.makefile(".yaml", guarantees="version: 2\nentries: []\n")
    project.makepyfile("def test_a():\n    pass\n")
    result = project.runpytest()
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*Invalid guarantees registry*version*"])
