"""The protocol model's scenarios: load them, write their TLC configs, list its constants."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

HERE = Path(__file__).parent
SPEC = HERE / "IncrementalProtocol.tla"
SCENARIOS = HERE / "scenarios.yaml"
INVARIANTS = ("NoDuplicate", "NoSkip", "ExportsComplete")


@dataclass(frozen=True)
class Scenario:
    """One assumption set: the model's constants, the expected outcome, its replay test, and
    the registered assumption it relaxes (if any)."""

    name: str
    constants: dict[str, Any]
    expect: str
    replay: str | None
    assumption: str | None = None


def constants() -> list[str]:
    """The constants the model declares, in order."""
    block = SPEC.read_text().split("CONSTANTS", 1)[1].split("NONE ==", 1)[0]
    return re.findall(r"^\s+(\w+),?\s*(?:\\\*.*)?$", block, flags=re.M)


def scenarios() -> list[Scenario]:
    """Every scenario in ``scenarios.yaml``, defaults applied."""
    raw = yaml.safe_load(SCENARIOS.read_text())
    out = []
    for name, body in raw["scenarios"].items():
        body = dict(body)
        expect = body.pop("expect")
        replay = body.pop("replay", None)
        assumption = body.pop("assumption", None)
        out.append(Scenario(name, {**raw["defaults"], **body}, expect, replay, assumption))
    return out


def _value(value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return "{" + ", ".join(_value(item) for item in value) + "}"
    return f'"{value}"'


def config(scenario: Scenario) -> str:
    """The scenario's TLC config."""
    lines = ["SPECIFICATION Spec", "CONSTANTS"]
    lines += [f"  {name} = {_value(scenario.constants[name])}" for name in constants()]
    lines += [f"INVARIANTS {' '.join(INVARIANTS)}", "CHECK_DEADLOCK FALSE", ""]
    return "\n".join(lines)
