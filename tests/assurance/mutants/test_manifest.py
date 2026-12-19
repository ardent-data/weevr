"""The curated mutant library's manifest and its checks."""

from __future__ import annotations

from pathlib import Path

import mutant_library
import mutation
import pytest

IN_SCOPE = "packages/weevr/src/weevr/operations/writers.py"
OUT_OF_SCOPE = "packages/weevr-core/src/weevr/config/inheritance.py"


def _diff(path: str) -> str:
    return f"--- a/{path}\n+++ b/{path}\n@@ -1,1 +1,1 @@\n-old\n+new\n"


def _entry(**overrides: str) -> dict[str, str]:
    entry = {
        "id": "sample-mutant",
        "patch": "patches/sample-mutant.patch",
        "guarantee": "merge.rerun-changes-nothing",
        "risk_class": "data-integrity",
        "provenance": "concern-directed",
    }
    entry.update(overrides)
    return entry


def _write(
    tmp_path: Path, entries: list[dict[str, str]], *, version: int = 1, diff: str = ""
) -> Path:
    import yaml

    patches = tmp_path / "patches"
    patches.mkdir(exist_ok=True)
    for entry in entries:
        name = Path(entry.get("patch", "patches/x.patch")).name
        (patches / name).write_text(diff or _diff(IN_SCOPE))
    path = tmp_path / "library.yaml"
    path.write_text(yaml.safe_dump({"version": version, "mutants": entries}))
    return path


def test_the_curated_library_loads() -> None:
    library = mutant_library.load_library()
    assert len(library.mutants) >= 16
    assert all(m.risk_class == "data-integrity" for m in library.mutants)


def test_a_valid_manifest_loads(tmp_path: Path) -> None:
    library = mutant_library.load_library(_write(tmp_path, [_entry()]))
    mutant = library.get("sample-mutant")
    assert mutant.files() == (IN_SCOPE,)


@pytest.mark.parametrize(
    ("overrides", "problem"),
    [
        ({"id": "Bad_Id"}, "must match"),
        ({"guarantee": "no.such-guarantee"}, "is not registered"),
        ({"risk_class": "semantic"}, "risk_class"),
        ({"provenance": "copied"}, "provenance"),
        ({"extra": "x"}, "unknown key"),
    ],
)
def test_a_bad_entry_is_rejected(tmp_path: Path, overrides: dict[str, str], problem: str) -> None:
    with pytest.raises(mutant_library.LibraryError, match=problem):
        mutant_library.load_library(_write(tmp_path, [_entry(**overrides)]))


def test_a_missing_key_is_rejected(tmp_path: Path) -> None:
    entry = _entry()
    del entry["provenance"]
    with pytest.raises(mutant_library.LibraryError, match="missing key"):
        mutant_library.load_library(_write(tmp_path, [entry]))


def test_a_duplicate_id_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(mutant_library.LibraryError, match="duplicate id"):
        mutant_library.load_library(_write(tmp_path, [_entry(), _entry()]))


def test_an_unsupported_version_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(mutant_library.LibraryError, match="version"):
        mutant_library.load_library(_write(tmp_path, [_entry()], version=2))


def test_a_patch_outside_the_mutation_scope_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, [_entry()], diff=_diff(OUT_OF_SCOPE))
    with pytest.raises(mutant_library.LibraryError, match="outside the mutation family"):
        mutant_library.load_library(path)


def test_a_missing_patch_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, [_entry()])
    (tmp_path / "patches" / "sample-mutant.patch").unlink()
    with pytest.raises(mutant_library.LibraryError, match="does not exist"):
        mutant_library.load_library(path)


def test_a_fresh_manifest_takes_only_id_patch_and_guarantee(tmp_path: Path) -> None:
    entry = {
        "id": "held-out",
        "patch": "patches/held-out.patch",
        "guarantee": "merge.rerun-changes-nothing",
    }
    library = mutant_library.load_library(_write(tmp_path, [entry]), curated=False)
    assert library.get("held-out").provenance is None
    with pytest.raises(mutant_library.LibraryError, match="unknown key"):
        mutant_library.load_library(_write(tmp_path, [_entry()]), curated=False)


def test_check_apply_names_a_patch_that_does_not_apply(tmp_path: Path) -> None:
    library = mutant_library.load_library(_write(tmp_path, [_entry()]))
    problems = mutation.check_apply(mutant_library.ROOT, library)
    assert len(problems) == 1
    assert problems[0].startswith("sample-mutant: sample-mutant.patch does not apply")
