"""The stability contract of the telemetry record's event vocabulary.

A ``stable`` event's shape changes only at a major release. The committed
snapshot ``stable_event_shapes.json`` records the stable shapes and the major
version they belong to. While the package's major equals the snapshot's and
the package is a final release of that major (or a later minor/patch), the
generated stable shapes must equal the snapshot. A shape change is allowed
only when the major moves, or during the pre-releases that lead up to a
major's first final release (``2.0.0a3``): there the snapshot is refreshed
along with the change. Experimental attributes and events are not part of
the snapshot, so they may change in a minor.

To refresh the snapshot when a change is allowed::

    uv run python -c "import json; from weevr.telemetry.record import stable_shapes; \
print(json.dumps(stable_shapes(), indent=2))"
"""

from __future__ import annotations

import json
import re
from importlib.metadata import version
from pathlib import Path

import pytest

from weevr.telemetry.record import EVENTS, EventName, Stability, stable_shapes

HERE = Path(__file__).parent
SNAPSHOT = HERE / "stable_event_shapes.json"
RECORD_SCHEMA = HERE.parents[2] / "docs" / "schema" / "output" / "record.json"
_VERSION = re.compile(r"^(\d+)\.(\d+)\.(\d+)(.*)$")


def shape_change_allowed(snapshot_major: int, package_version: str) -> bool:
    """Whether a stable event shape may differ from a snapshot taken in ``snapshot_major``.

    Args:
        snapshot_major: The major version the snapshot was taken in.
        package_version: The installed package version (PEP 440 or semver form).

    Returns:
        True when the major moved, or the version is a pre-release of
        ``<major>.0.0`` (the major's shapes are not frozen yet).
    """
    match = _VERSION.match(package_version)
    if match is None:
        raise ValueError(f"unparseable version {package_version!r}")
    major, minor, patch, rest = match.groups()
    if int(major) != snapshot_major:
        return True
    return (minor, patch) == ("0", "0") and rest.lstrip("-.") != ""


@pytest.mark.parametrize(
    ("snapshot_major", "package_version", "allowed"),
    [
        (2, "2.0.0", False),
        (2, "2.1.0", False),
        (2, "2.3.4", False),
        (2, "2.1.0rc1", False),
        (2, "3.0.0", True),
        (2, "3.0.0a1", True),
        (2, "2.0.0a3", True),
        (2, "2.0.0-alpha.3", True),
        (2, "2.0.0rc1", True),
    ],
)
def test_shape_change_rule(snapshot_major: int, package_version: str, allowed: bool) -> None:
    assert shape_change_allowed(snapshot_major, package_version) is allowed


def test_shape_change_rule_rejects_garbage() -> None:
    with pytest.raises(ValueError, match="unparseable"):
        shape_change_allowed(2, "not-a-version")


def _snapshot() -> dict:
    return json.loads(SNAPSHOT.read_text(encoding="utf-8"))


def test_stable_shapes_match_the_snapshot_within_a_major() -> None:
    snapshot = _snapshot()
    current = stable_shapes()
    if (
        current["events"] == snapshot["events"]
        and current["record_fields"] == snapshot["record_fields"]
    ):
        return
    installed = version("weevr-core")
    if shape_change_allowed(snapshot["major"], installed):
        pytest.fail(
            f"stable event shapes changed and {installed} allows it: refresh "
            f"{SNAPSHOT.name} (see this module's docstring)"
        )
    pytest.fail(
        f"a stable event's shape changed within major {snapshot['major']} ({installed}); "
        "mark the change experimental, deprecate the event, or wait for the next major"
    )


def test_snapshot_major_is_current() -> None:
    """After a major moves, the snapshot is retaken in it."""
    installed = _VERSION.match(version("weevr-core"))
    assert installed is not None
    assert _snapshot()["major"] == int(installed.group(1))


def test_stable_shapes_exclude_experimental_attributes() -> None:
    shapes = stable_shapes()["events"]
    assert "weevr.step.extras" not in shapes["step_stats"]["attributes"]
    assert "weevr.step.rows_in" in shapes["step_stats"]["attributes"]
    assert "weevr.diagnostic.hint" not in shapes["diagnostic"]["attributes"]


def test_stable_shapes_cover_exactly_the_stable_events() -> None:
    stable = {n.value for n, s in EVENTS.items() if s.stability is Stability.STABLE}
    assert set(stable_shapes()["events"]) == stable


def test_published_schema_lists_every_event_with_its_marker() -> None:
    published = json.loads(RECORD_SCHEMA.read_text(encoding="utf-8"))
    events = published["events"]
    assert set(events) == {e.value for e in EventName}
    for name, entry in events.items():
        assert entry["stability"] == EVENTS[EventName(name)].stability.value
        assert "weevr.stability" in entry["attributes"]
        for attribute in entry["attributes"].values():
            assert {"type", "required", "stability"} <= set(attribute)
