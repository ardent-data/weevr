"""mutmut on the Spark-free core: the merged copy, module scores and floors."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

import mutation
import pytest

CORE = "packages/weevr-core/src/weevr/config/inheritance.py"


def _floors(tmp_path: Path, body: object) -> Path:
    path = tmp_path / "floors.json"
    path.write_text(json.dumps(body))
    return path


def test_the_committed_floors_load() -> None:
    floors = mutation.load_floors()
    assert floors
    assert all(module.startswith("packages/") for module in floors)


@pytest.mark.parametrize(
    "body",
    [
        {"version": 2, "modules": {CORE: 0.5}},
        {"version": 1, "modules": {}},
        {"version": 1, "modules": {CORE: 1.5}},
    ],
)
def test_bad_floor_files_are_rejected(tmp_path: Path, body: object) -> None:
    with pytest.raises(ValueError, match="floors.json"):
        mutation.load_floors(_floors(tmp_path, body))


def test_a_module_maps_into_the_merged_tree() -> None:
    assert mutation.merged_path(CORE) == "src/weevr/config/inheritance.py"
    with pytest.raises(ValueError, match="not a module"):
        mutation.merged_path("scripts/evidence.py")


def test_the_merged_copy_holds_both_packages_and_mutmuts_config(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[3]
    mutation.build_merged_copy(root, tmp_path, [CORE])
    # One weevr tree: weevr-core's config package beside the engine's operations.
    assert (tmp_path / "src" / "weevr" / "config" / "inheritance.py").is_file()
    assert (tmp_path / "src" / "weevr" / "operations").is_dir()
    config = tomllib.loads((tmp_path / "pyproject.toml").read_text())["tool"]["mutmut"]
    assert config["source_paths"] == ["src/"]
    assert config["only_mutate"] == ["*weevr/config/inheritance.py"]
    assert config["pytest_add_cli_args_test_selection"] == mutation.MUTMUT_SELECTION


def _meta(dest: Path, module: str, codes: dict[str, int | None]) -> None:
    meta = dest / "mutants" / f"{mutation.merged_path(module)}.meta"
    meta.parent.mkdir(parents=True, exist_ok=True)
    meta.write_text(json.dumps({"exit_code_by_key": codes}))


def test_a_module_score_counts_timeouts_as_kills_and_untested_as_survivors(
    tmp_path: Path,
) -> None:
    _meta(tmp_path, CORE, {"m_1": 1, "m_2": 36, "m_3": 0, "m_4": 33, "m_5": 34})
    scores = mutation.module_scores(tmp_path, [CORE])
    entry = scores[CORE]
    # killed, timeout -> 2 killed; survived, no tests -> 2 survived; skipped doesn't count
    assert (entry["killed"], entry["survived"], entry["timeout"]) == (2, 2, 1)
    assert entry["score"] == 0.5
    assert entry["survivors"] == ["m_3", "m_4"]


def test_unchecked_mutants_are_an_error(tmp_path: Path) -> None:
    _meta(tmp_path, CORE, {"m_1": 1, "m_2": None})
    with pytest.raises(ValueError, match="not checked"):
        mutation.module_scores(tmp_path, [CORE])


def test_a_module_with_no_results_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="no mutmut results"):
        mutation.module_scores(tmp_path, [CORE])
