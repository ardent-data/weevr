"""Workflows that run scripts without syncing pin PyYAML to the version in uv.lock."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PIN = re.compile(r"pyyaml==([0-9][0-9A-Za-z.]*)")


def _locked(package: str) -> str:
    text = (ROOT / "uv.lock").read_text()
    match = re.search(rf'^name = "{package}"\nversion = "([^"]+)"', text, re.MULTILINE)
    assert match, f"{package} not in uv.lock"
    return match.group(1)


def test_workflow_pyyaml_pins_match_the_lock() -> None:
    locked = _locked("pyyaml")
    pins = {
        (path.name, version)
        for path in sorted((ROOT / ".github" / "workflows").glob("*.y*ml"))
        for version in PIN.findall(path.read_text())
    }
    assert pins, "no workflow pins pyyaml; drop this test if none needs to"
    assert {version for _, version in pins} == {locked}, sorted(pins)
