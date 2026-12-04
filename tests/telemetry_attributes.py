"""The emitted-attribute check, shared by every test that collects telemetry.

Feed it whatever a run emitted — spans (with their links and events),
measurements and records — and it returns each attribute that breaks the
published list: a name that is not published, a value of the wrong type, or a
tier-2 attribute where only tier 1 is allowed (span and link attributes,
metric labels). Used by the stored-run test, the Spark runs and the event
goldens.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from weevr.telemetry.attributes import attribute_spec
from weevr.telemetry.record import AttributeTier, is_attribute_type
from weevr.telemetry.tree import node_measurements


def _problems(where: str, attributes: Mapping[str, Any], *, bounded_only: bool) -> list[str]:
    """Problems of one attribute map emitted at ``where``."""
    found: list[str] = []
    for name, value in attributes.items():
        spec = attribute_spec(name)
        if spec is None:
            found.append(f"{where}: {name} is not published")
            continue
        if value is not None and not is_attribute_type(value, spec.type):
            found.append(f"{where}: {name} is not {spec.type}: {value!r}")
        if bounded_only and spec.tier is not AttributeTier.BOUNDED:
            found.append(f"{where}: {name} is tier {int(spec.tier)}")
    return found


def attribute_problems(
    *,
    spans: Iterable[Any] = (),
    measurements: Iterable[Any] = (),
    records: Iterable[Any] = (),
) -> list[str]:
    """Every emitted attribute that breaks the published list.

    Args:
        spans: Execution spans; their links and events are checked too.
        measurements: Measurements; their labels are checked as metric labels.
        records: Telemetry records.

    Returns:
        One line per problem; empty when everything conforms.
    """
    found: list[str] = []
    for span in spans:
        found += _problems(f"span {span.name}", span.attributes, bounded_only=True)
        for link in span.links:
            found += _problems(f"link of {span.name}", link.attributes, bounded_only=True)
        for event in span.events:
            where = f"event {event.name} of {span.name}"
            found += _problems(where, event.attributes, bounded_only=False)
    for measurement in measurements:
        where = f"labels of {measurement.name}"
        found += _problems(where, measurement.labels, bounded_only=True)
    for record in records:
        where = f"record {record.event_name}"
        found += _problems(where, record.attributes, bounded_only=False)
    return found


def tree_measurements(root: Any) -> list[Any]:
    """Every measurement of a telemetry tree, depth-first: stored and derived."""
    found = [*root.measurements, *node_measurements(root)]
    for child in (*getattr(root, "weaves", {}).values(), *getattr(root, "threads", {}).values()):
        found.extend(tree_measurements(child))
    return found
