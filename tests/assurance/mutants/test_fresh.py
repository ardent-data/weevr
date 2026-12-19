"""Held-out (fresh) mutants: never on main; scored from a temporary branch."""

from __future__ import annotations

import json
import os
from pathlib import Path

import mutant_library
import mutation
import pytest
import yaml

WRITERS = "packages/weevr/src/weevr/operations/writers.py"


@pytest.mark.skipif(
    os.environ.get("WEEVR_FRESH_MUTANTS") == "1",
    reason="a fresh-mutant branch holds them by design",
)
def test_no_fresh_mutants_are_committed() -> None:
    """Held-out mutants live only on a short-lived branch; on main they'd stop being held out."""
    assert not mutant_library.FRESH_DIR.exists()


def test_a_fresh_plan_has_one_leg_per_fresh_mutant_and_no_mutmut(tmp_path: Path) -> None:
    (tmp_path / "patches").mkdir()
    (tmp_path / "patches" / "held-out.patch").write_text(
        f"--- a/{WRITERS}\n+++ b/{WRITERS}\n@@ -1,1 +1,1 @@\n-old\n+new\n"
    )
    manifest = tmp_path / "fresh.yaml"
    manifest.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "mutants": [
                    {
                        "id": "held-out",
                        "patch": "patches/held-out.patch",
                        "guarantee": "merge.rerun-changes-nothing",
                    }
                ],
            }
        )
    )
    legs = mutation.plan_legs(library_path=manifest, curated=False)
    assert [leg["mutant"] for leg in legs] == ["held-out"]
    assert legs[0]["commands"]


def test_a_missing_fresh_manifest_is_a_clear_error(tmp_path: Path) -> None:
    with pytest.raises(mutant_library.LibraryError, match="unreadable"):
        mutation.plan_legs(library_path=tmp_path / "fresh.yaml", curated=False)


def test_plan_output_is_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert mutation.main(["plan"]) == 0
    legs = json.loads(capsys.readouterr().out)
    assert legs[0]["mutant"] == "mutmut"
