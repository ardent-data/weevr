#!/usr/bin/env python3
"""Generate JSON Schema files from weevr Pydantic models.

Exports Thread, Weave, Loom, Warp and Project schemas to docs/schema/ as individual
JSON files plus a combined weevr.json bundle, and the output-artifact schemas (the
run summary, the run telemetry tree, the execution history, check result and quarantine rows, the
delta sink row and the telemetry record with its event catalog, as serialized) and the published
attribute list (attributes.json) to docs/schema/output/.

Usage:
    python scripts/generate_schema.py          # Generate schema files
    python scripts/generate_schema.py --check  # Verify schemas are up-to-date
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "docs" / "schema"
OUTPUT_DIR = SCHEMA_DIR / "output"

MODELS = {
    "thread": "weevr.model.thread:Thread",
    "weave": "weevr.model.weave:Weave",
    "loom": "weevr.model.loom:Loom",
    "warp": "weevr.model.warp:WarpConfig",
    "project": "weevr.model.project:Project",
}

# Output artifacts: what a run writes, described as serialized (computed fields
# included). Plain strict shapes, not part of the combined config bundle.
OUTPUT_MODELS = {
    "run-summary": "weevr.telemetry.summary:RunSummary",
    "telemetry": "weevr.telemetry.tree:RunTelemetry",
    "execution-history": "weevr.telemetry.history:ExecutionHistoryRow",
    "validation-results": "weevr.telemetry.checks:ValidationResultRow",
    "quarantine": "weevr.telemetry.quarantine:QuarantineRow",
    "delta-sink": "weevr.telemetry.delta_row:DeltaSinkRow",
}


def _import_model(dotted: str) -> type:
    """Import a model class from a dotted module:class path."""
    module_path, class_name = dotted.rsplit(":", 1)
    module = __import__(module_path, fromlist=[class_name])
    return getattr(module, class_name)


def _schemas(models: dict[str, str], mode: str) -> dict[str, dict]:
    """JSON Schema dicts of ``models`` in pydantic's ``mode`` (validation or serialization)."""
    schemas: dict[str, dict] = {}
    for name, dotted in models.items():
        try:
            model_cls = _import_model(dotted)
        except (ImportError, AttributeError) as exc:
            print(f"ERROR: failed to import {dotted}: {exc}", file=sys.stderr)
            sys.exit(1)
        schemas[name] = model_cls.model_json_schema(mode=mode)
    return schemas


def generate() -> dict[str, dict]:
    """Generate JSON Schema dicts for all registered config models."""
    return _schemas(MODELS, "validation")


def generate_record() -> dict:
    """The telemetry record schema, with every event's marker and attribute shape.

    The record's JSON Schema (as serialized) plus an ``events`` annotation: per
    event name, its stability marker, removal version, body type and attributes
    (type, required, stability).
    """
    from weevr.telemetry.record import TelemetryRecord, event_catalog

    schema = TelemetryRecord.model_json_schema(mode="serialization")
    schema["events"] = event_catalog()
    return schema


def generate_attributes() -> dict:
    """The published attribute list: every attribute's tier and type, and the caps."""
    from weevr.telemetry.attributes import attribute_catalog

    return attribute_catalog()


def generate_output() -> dict[str, dict]:
    """Generate the output-artifact files: JSON Schemas as serialized, and the attribute list."""
    schemas = _schemas(OUTPUT_MODELS, "serialization")
    schemas["record"] = generate_record()
    schemas["attributes"] = generate_attributes()
    return schemas


def _render(schema: dict) -> str:
    """A schema as its committed file text."""
    return json.dumps(schema, indent=2, sort_keys=False) + "\n"


def write_output_schemas(schemas: dict[str, dict]) -> None:
    """Write the output-artifact schema files to docs/schema/output/."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, schema in schemas.items():
        (OUTPUT_DIR / f"{name}.json").write_text(_render(schema), encoding="utf-8")


def check_output_schemas(schemas: dict[str, dict]) -> bool:
    """Compare the output-artifact schemas against committed files. True if up-to-date."""
    all_ok = True
    for name, schema in schemas.items():
        path = OUTPUT_DIR / f"{name}.json"
        if not path.exists():
            print(f"MISSING: {path}")
            all_ok = False
        elif path.read_text(encoding="utf-8") != _render(schema):
            print(f"STALE:   {path}")
            all_ok = False
    return all_ok


def write_schemas(schemas: dict[str, dict]) -> None:
    """Write individual and combined schema files to docs/schema/."""
    SCHEMA_DIR.mkdir(parents=True, exist_ok=True)

    for name, schema in schemas.items():
        path = SCHEMA_DIR / f"{name}.json"
        path.write_text(
            json.dumps(schema, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )

    combined = SCHEMA_DIR / "weevr.json"
    combined.write_text(
        json.dumps(schemas, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )


def check_schemas(schemas: dict[str, dict]) -> bool:
    """Compare generated schemas against committed files. Returns True if up-to-date."""
    all_ok = True

    for name, schema in schemas.items():
        path = SCHEMA_DIR / f"{name}.json"
        expected = json.dumps(schema, indent=2, sort_keys=False) + "\n"
        if not path.exists():
            print(f"MISSING: {path}")
            all_ok = False
        elif path.read_text(encoding="utf-8") != expected:
            print(f"STALE:   {path}")
            all_ok = False

    combined = SCHEMA_DIR / "weevr.json"
    expected_combined = json.dumps(schemas, indent=2, sort_keys=False) + "\n"
    if not combined.exists():
        print(f"MISSING: {combined}")
        all_ok = False
    elif combined.read_text(encoding="utf-8") != expected_combined:
        print(f"STALE:   {combined}")
        all_ok = False

    return all_ok


def main() -> None:
    """Generate or check JSON Schema files."""
    check_mode = "--check" in sys.argv
    schemas = generate()
    output = generate_output()

    if check_mode:
        config_ok = check_schemas(schemas)
        if check_output_schemas(output) and config_ok:
            print("JSON schemas are up-to-date.")
        else:
            print(
                "\nJSON schemas are out of date. This usually means a model "
                "file under packages/weevr-core/src/weevr/model/ or a telemetry model under "
                "packages/weevr-core/src/weevr/telemetry/ was changed without regenerating "
                "the schemas.\n\n"
                "To fix, run locally:\n\n"
                "    uv run python scripts/generate_schema.py\n\n"
                "Then commit the updated files in docs/schema/.",
                file=sys.stderr,
            )
            sys.exit(1)
    else:
        write_schemas(schemas)
        write_output_schemas(output)
        print(
            f"Generated {len(schemas) + 1} schema files in {SCHEMA_DIR}/ "
            f"and {len(output)} in {OUTPUT_DIR}/"
        )


if __name__ == "__main__":
    main()
