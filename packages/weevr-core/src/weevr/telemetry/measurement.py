"""Measurements: the numbers a run records, with the instrument that reads them.

A :class:`Measurement` is one value of a metric — rows read, a node's
duration, a lookup's materialize time — tagged with the kind of instrument
(``counter``, ``gauge`` or ``histogram``) chosen when it is recorded. Tree
nodes and ``node_completed``/``action_completed`` records carry them; an
exporter maps them to OTel metrics. Labels hold bounded (tier-1) values
only: config-defined names and enums.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import field_validator

from weevr.model.base import FrozenBase


class InstrumentKind(StrEnum):
    """The OTel instrument a measurement is recorded with."""

    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"


class Measurement(FrozenBase):
    """One recorded value of a ``weevr.*`` metric.

    Attributes:
        name: Metric name under ``weevr.`` (``weevr.rows.read``).
        value: The measured value.
        unit: UCUM unit: ``ms`` for durations, ``{row}`` for row counts.
        kind: The instrument kind: counter, gauge or histogram.
        labels: Bounded dimensions of the value (node kind and name, action
            kind, lookup name); never config-derived free text.
    """

    name: str
    value: int | float
    unit: str
    kind: InstrumentKind
    labels: dict[str, str | int | float | bool] = {}

    @field_validator("name")
    @classmethod
    def _under_weevr(cls, name: str) -> str:
        """Reject a metric name outside the ``weevr.`` namespace."""
        if not name.startswith("weevr."):
            raise ValueError(f"metric name must start with 'weevr.', got {name!r}")
        return name
