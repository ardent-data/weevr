"""The JSON-line form of a telemetry record, shared by every text sink.

One record is one line of JSON. Top-level keys follow the record's field
order and every nested object's keys are sorted, so the same record always
serializes to the same text, whatever order its attributes were added in.
The output is strict JSON: a non-finite float (NaN, infinity) in the body or
attributes is written as null.
"""

from __future__ import annotations

import json
import math
from typing import Any

from weevr.telemetry.record import TelemetryRecord


def _canonical(value: Any) -> Any:
    """Return ``value`` with nested dict keys sorted and non-finite floats as None."""
    if isinstance(value, dict):
        return {key: _canonical(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_canonical(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def to_json_line(record: TelemetryRecord) -> str:
    """Serialize a record to one line of JSON, without a trailing newline.

    Args:
        record: The record.

    Returns:
        Compact, strict JSON with fixed key order; ``None`` fields and
        non-finite floats are written as null.
    """
    data = record.model_dump(mode="json")
    data["attributes"] = _canonical(data["attributes"])
    data["body"] = _canonical(data["body"])
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def from_json_line(line: str) -> TelemetryRecord:
    """Read a record back from :func:`to_json_line` output.

    Args:
        line: One JSON line.

    Returns:
        The record.
    """
    return TelemetryRecord.model_validate_json(line)
