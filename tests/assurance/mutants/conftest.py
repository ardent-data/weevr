"""Make the mutant tooling in ``scripts/assurance/`` importable from these tests."""

from __future__ import annotations

import sys
from pathlib import Path

ASSURANCE_SCRIPTS = Path(__file__).resolve().parents[3] / "scripts" / "assurance"
if str(ASSURANCE_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(ASSURANCE_SCRIPTS))
