"""Workflows that run scripts without syncing pin PyYAML to the version in uv.lock."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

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


def test_jobs_running_the_protocol_family_cache_the_pinned_tlc_jar() -> None:
    """The TLC cache is keyed by the file that pins the jar, at the path the runner reads."""
    for name in ("assurance.yaml", "spark-tests.yaml"):
        workflow = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
        jobs = [
            job
            for job in workflow["jobs"].values()
            if any("scripts/evidence.py run" in step.get("run", "") for step in job["steps"])
        ]
        assert jobs, f"{name}: no job runs a family"
        for job in jobs:
            steps = job["steps"]
            cache = next(s for s in steps if s.get("name") == "Cache TLC (TLA+ tools)")
            assert "hashFiles('tests/assurance/protocol/tlc.py')" in cache["with"]["key"]
            checks = next(s for s in steps if "scripts/evidence.py run" in s.get("run", ""))
            assert checks["env"]["WEEVR_TLC_CACHE"] == cache["with"]["path"], name
