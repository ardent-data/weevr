"""Tests for scripts/evidence.py: evidence keys, record bodies and the trusted lookup."""

from __future__ import annotations

import io
import json
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import patch

import input_fingerprint
import pytest
from evidence import (
    ASSURANCE_WORKFLOW,
    DIGEST,
    RECORD_PREFIX,
    SCHEMA,
    SPARK_TESTS_WORKFLOW,
    assurance_plan,
    body_mismatch,
    environment_from_lock,
    evidence_key,
    key_parts,
    lookup,
    make_body,
    mutation_module,
    parts_from_json,
    plan,
    read_record_body,
    select_record,
)

REPO_ID = 1151043568
FORK_ID = 99
KEY = "a" * 64
NAME = f"{RECORD_PREFIX}{KEY}"
WORKFLOW_PATH = SPARK_TESTS_WORKFLOW


def _artifact(
    run_id: int,
    *,
    name: str = NAME,
    expired: bool = False,
    head_repo: int = REPO_ID,
    created: str = "2026-11-20T10:00:00Z",
) -> dict[str, Any]:
    return {
        "id": run_id * 10,
        "name": name,
        "expired": expired,
        "created_at": created,
        "workflow_run": {"id": run_id, "head_repository_id": head_repo, "repository_id": REPO_ID},
    }


def _run(
    run_id: int,
    *,
    path: str = WORKFLOW_PATH,
    conclusion: str | None = "success",
    head_repo: int = REPO_ID,
) -> dict[str, Any]:
    return {
        "id": run_id,
        "path": path,
        "conclusion": conclusion,
        "html_url": f"https://github.com/o/r/actions/runs/{run_id}",
        "head_sha": f"sha{run_id}",
        "event": "pull_request",
        "head_repository": {"id": head_repo},
    }


def _runs(*runs: dict[str, Any]):
    by_id = {r["id"]: r for r in runs}
    return lambda run_id: by_id[run_id]


def _body(run_id: int, **overrides: Any) -> dict[str, Any]:
    """The record body run ``run_id`` would have written."""
    return {"schema": SCHEMA, "key": KEY, "sha": f"sha{run_id}", **overrides}


def _bodies(**by_run: dict[str, Any]):
    """A body reader keyed by artifact id; runs without an entry get a matching body."""

    def read(artifact_id: int) -> dict[str, Any]:
        run_id = artifact_id // 10
        return by_run.get(f"r{run_id}", _body(run_id))

    return read


def _select(artifacts: list[dict], runs, bodies=None):
    found, _ = select_record(artifacts, runs, REPO_ID, KEY, bodies or _bodies(), WORKFLOW_PATH)
    return found


def _zip(body: dict[str, Any] | str, name: str = "evidence.json") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(name, body if isinstance(body, str) else json.dumps(body))
    return buf.getvalue()


def test_trusted_record_is_selected() -> None:
    found = _select([_artifact(1)], _runs(_run(1)))
    assert found is not None
    assert found["run_id"] == 1
    assert found["run_url"].endswith("/runs/1")


@pytest.mark.parametrize(
    ("artifact", "run"),
    [
        pytest.param(_artifact(1, expired=True), _run(1), id="expired"),
        pytest.param(_artifact(1, head_repo=FORK_ID), _run(1), id="fork-artifact"),
        pytest.param(_artifact(1), _run(1, head_repo=FORK_ID), id="fork-run"),
        pytest.param(_artifact(1), _run(1, path=".github/workflows/docs.yml"), id="other-workflow"),
        pytest.param(_artifact(1), _run(1, conclusion="failure"), id="failed-run"),
        pytest.param(_artifact(1), _run(1, conclusion=None), id="in-progress-run"),
        pytest.param(_artifact(1, name=f"{NAME}x"), _run(1), id="name-mismatch"),
    ],
)
def test_untrusted_record_is_never_selected(artifact: dict, run: dict) -> None:
    assert _select([artifact], _runs(run)) is None


def test_newest_trusted_record_wins() -> None:
    artifacts = [
        _artifact(1, created="2026-11-19T10:00:00Z"),
        _artifact(2, created="2026-11-20T10:00:00Z"),
        _artifact(3, created="2026-11-21T10:00:00Z", head_repo=FORK_ID),
    ]
    found = _select(artifacts, _runs(_run(1), _run(2), _run(3)))
    assert found is not None
    assert found["run_id"] == 2


def test_untrusted_newest_falls_back_to_older_trusted() -> None:
    artifacts = [
        _artifact(1, created="2026-11-19T10:00:00Z"),
        _artifact(2, created="2026-11-20T10:00:00Z"),
    ]
    runs = _runs(_run(1), _run(2, conclusion="failure"))
    found = _select(artifacts, runs)
    assert found is not None
    assert found["run_id"] == 1


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        pytest.param(_body(1, key="b" * 64), "key mismatch", id="key"),
        pytest.param(_body(1, sha="merge-commit-sha"), "sha mismatch", id="sha"),
        pytest.param(_body(1, sha=""), "sha mismatch", id="empty-sha"),
        pytest.param({"schema": SCHEMA, "key": KEY}, "sha mismatch", id="missing-sha"),
        pytest.param({"schema": SCHEMA, "sha": "sha1"}, "key mismatch", id="missing-key"),
        pytest.param(_body(1, schema=2), "unknown schema", id="unknown-schema"),
        pytest.param({"fingerprint": KEY, "sha": "sha1"}, "unknown schema", id="old-format"),
    ],
)
def test_record_whose_body_disagrees_is_skipped(body: dict, reason: str) -> None:
    found, skipped = select_record(
        [_artifact(1)], _runs(_run(1)), REPO_ID, KEY, _bodies(r1=body), WORKFLOW_PATH
    )
    assert found is None
    assert skipped == [reason]


def test_mismatched_newest_falls_back_to_older_matching_record() -> None:
    artifacts = [
        _artifact(1, created="2026-11-19T10:00:00Z"),
        _artifact(2, created="2026-11-20T10:00:00Z"),
    ]
    bodies = _bodies(r2=_body(2, sha="merge-commit-sha"))
    found, skipped = select_record(
        artifacts, _runs(_run(1), _run(2)), REPO_ID, KEY, bodies, WORKFLOW_PATH
    )
    assert found is not None
    assert found["run_id"] == 1
    assert skipped == ["sha mismatch"]


def test_untrusted_run_body_is_never_read() -> None:
    def read(artifact_id: int) -> dict:
        raise AssertionError("body of an untrusted run read")

    found, _ = select_record(
        [_artifact(1)], _runs(_run(1, conclusion="failure")), REPO_ID, KEY, read, WORKFLOW_PATH
    )
    assert found is None


def test_read_record_body() -> None:
    assert read_record_body(_zip(_body(1))) == _body(1)


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"not a zip", id="not-zip"),
        pytest.param(_zip(_body(1), name="other.json"), id="no-record-file"),
        pytest.param(_zip("{not json"), id="not-json"),
        pytest.param(_zip("[1, 2]"), id="not-an-object"),
        pytest.param(_zip(_body(1, pad="x" * (64 * 1024))), id="oversized"),
    ],
)
def test_unreadable_record_body_raises(data: bytes) -> None:
    with pytest.raises(ValueError, match="record body"):
        read_record_body(data)


def _zip_fetcher(**by_artifact: bytes):
    def fetch_bytes(endpoint: str) -> bytes:
        artifact_id = int(endpoint.split("/artifacts/")[1].split("/")[0])
        if f"a{artifact_id}" in by_artifact:
            return by_artifact[f"a{artifact_id}"]
        return _zip(_body(artifact_id // 10))

    return fetch_bytes


def _fetcher(artifacts: list[dict], runs: list[dict]):
    by_id = {r["id"]: r for r in runs}

    def fetch(endpoint: str) -> dict:
        if "/actions/artifacts" in endpoint:
            assert f"name={NAME}" in endpoint
            return {"total_count": len(artifacts), "artifacts": artifacts}
        return by_id[int(endpoint.rsplit("/", 1)[1])]

    return fetch


def test_lookup_found() -> None:
    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=_zip_fetcher(),
    )
    assert out == {
        "reuse_url": "https://github.com/o/r/actions/runs/7",
        "reuse_run_id": "7",
        "reason": "found",
    }


def test_lookup_reports_skipped_records() -> None:
    stale = _zip(_body(7, sha="merge-commit-sha"))
    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=_zip_fetcher(a70=stale),
    )
    assert out == {
        "reuse_url": "",
        "reuse_run_id": "",
        "reason": "no-record (1 skipped: sha mismatch)",
    }


def test_lookup_unreadable_body_is_a_full_run_not_a_failure() -> None:
    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=_zip_fetcher(a70=b"not a zip"),
    )
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")


def test_lookup_body_download_error_is_a_full_run_not_a_failure() -> None:
    def fetch_bytes(endpoint: str) -> bytes:
        raise RuntimeError("HTTP 404")

    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=fetch_bytes,
    )
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")
    assert "HTTP 404" in out["reason"]


def test_lookup_reads_the_artifact_zip_endpoint() -> None:
    seen: list[str] = []

    def fetch_bytes(endpoint: str) -> bytes:
        seen.append(endpoint)
        return _zip(_body(7))

    lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=fetch_bytes,
    )
    assert seen == ["repos/o/r/actions/artifacts/70/zip"]


def test_lookup_no_record() -> None:
    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([], []),
        fetch_bytes=_zip_fetcher(),
    )
    assert out == {"reuse_url": "", "reuse_run_id": "", "reason": "no-record"}


def test_lookup_forced_makes_no_call() -> None:
    def fetch(endpoint: str) -> dict:
        raise AssertionError("no API call expected")

    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=True,
        fetch=fetch,
        fetch_bytes=_zip_fetcher(),
    )
    assert out["reason"] == "forced"
    assert out["reuse_url"] == ""


def test_lookup_api_error_is_a_full_run_not_a_failure() -> None:
    def fetch(endpoint: str) -> dict:
        raise RuntimeError("HTTP 502")

    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=fetch,
        fetch_bytes=_zip_fetcher(),
    )
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")
    assert "HTTP 502" in out["reason"]


@pytest.mark.parametrize("fp", ["", "not-a-digest"])
def test_lookup_rejects_a_missing_or_malformed_key(fp: str) -> None:
    out = lookup(
        fp,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=_fetcher([], []),
        fetch_bytes=_zip_fetcher(),
    )
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")


def test_lookup_error_reason_is_one_line() -> None:
    def fetch(endpoint: str) -> dict:
        raise RuntimeError("line one\nline two")

    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="continuous",
        fresh=False,
        fetch=fetch,
        fetch_bytes=_zip_fetcher(),
    )
    assert "\n" not in out["reason"]


def test_milestone_records_are_trusted_only_from_the_assurance_workflow() -> None:
    artifacts = [_artifact(1)]
    from_pr_workflow = _runs(_run(1))
    from_assurance = _runs(_run(1, path=ASSURANCE_WORKFLOW))
    assert (
        select_record(artifacts, from_pr_workflow, REPO_ID, KEY, _bodies(), ASSURANCE_WORKFLOW)[0]
        is None
    )
    assert select_record(artifacts, from_assurance, REPO_ID, KEY, _bodies(), ASSURANCE_WORKFLOW)[0]
    assert (
        select_record(artifacts, from_assurance, REPO_ID, KEY, _bodies(), WORKFLOW_PATH)[0] is None
    )


def test_lookup_uses_the_profiles_workflow() -> None:
    out = lookup(
        KEY,
        "o/r",
        REPO_ID,
        profile="milestone",
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=_zip_fetcher(),
    )
    assert out["reason"] == "no-record"


# Keys: every part that decides whether a record applies changes the key; nothing else does.

ENV = {"source": "lock", "python": "3.13", "pyspark": "4.1.1", "delta": "4.2.0", "java": "17"}

SCOPES_YAML = """\
version: 1
families:
  - name: suite
    risk_class: other
    paths: ["**"]
    mechanism:
      runs_in: spark-tests
      command: [pytest, -m, "not install_smoke"]
      version_paths: []
      budget_minutes: 60
  - name: writes
    risk_class: data-integrity
    paths: ["pkg/w/**"]
    mechanism:
      command: [pytest, tests/w]
      version_paths: ["tests/w/**"]
      budget_minutes: 5
  - name: later
    risk_class: semantic
    paths: ["pkg/c/**"]
"""


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    """A small git checkout with in-scope, out-of-scope and harness files."""
    files = {
        "pkg/w/writer.py": "x = 1\n",
        "pkg/c/config.py": "y = 1\n",
        "docs/index.md": "hello\n",
        "tests/w/test_w.py": "def test_w():\n    pass\n",
        "scopes.yaml": SCOPES_YAML,
    }
    for rel, text in files.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", "-A")
    return tmp_path


def _key(root: Path, family: str = "writes", profile: str = "targeted", env=None) -> str:
    parts = key_parts(root, family, profile, env or ENV, scopes_path=root / "scopes.yaml")
    return parts["key"]


def test_out_of_scope_change_keeps_the_key(tree: Path) -> None:
    before = _key(tree)
    (tree / "docs" / "index.md").write_text("changed\n")
    (tree / "pkg" / "c" / "config.py").write_text("y = 2\n")
    assert _key(tree) == before


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(lambda t: (t / "pkg/w/writer.py").write_text("x = 2\n"), id="in-scope-file"),
        pytest.param(lambda t: (t / "pkg/w/new.py").write_text("z = 1\n"), id="new-in-scope-file"),
        pytest.param(
            lambda t: (t / "tests/w/test_w.py").write_text("def test_w():\n    assert 1\n"),
            id="mechanism-file",
        ),
        pytest.param(
            lambda t: (t / "scopes.yaml").write_text(
                SCOPES_YAML.replace("command: [pytest, tests/w]", "command: [pytest, -x, tests/w]")
            ),
            id="mechanism-command",
        ),
    ],
)
def test_in_scope_or_mechanism_change_changes_the_key(tree: Path, change) -> None:
    before = _key(tree)
    change(tree)
    assert _key(tree) != before


@pytest.mark.parametrize("field", ["python", "pyspark", "delta", "java"])
def test_environment_change_changes_the_key(tree: Path, field: str) -> None:
    assert _key(tree, env={**ENV, field: "other"}) != _key(tree)


def test_runner_image_is_part_of_the_environment(tree: Path) -> None:
    with_image = {**ENV, "runner_image": "ubuntu24/20261201.1"}
    other_image = {**ENV, "runner_image": "ubuntu24/20261208.1"}
    assert _key(tree, "suite", "milestone", with_image) != _key(
        tree, "suite", "milestone", other_image
    )


def test_profile_changes_the_key(tree: Path) -> None:
    assert _key(tree, profile="targeted") != _key(tree, profile="milestone")


def test_schema_version_is_part_of_the_key() -> None:
    args = {
        "family": "f",
        "profile": "targeted",
        "mechanism": "m",
        "scope": "s",
        "environment": ENV,
    }
    with patch("evidence.SCHEMA", SCHEMA + 1):
        bumped = evidence_key(**args)
    assert bumped != evidence_key(**args)


def test_stub_family_has_no_key(tree: Path) -> None:
    with pytest.raises(ValueError, match="stub"):
        _key(tree, "later")


def test_unknown_profile_is_an_error() -> None:
    with pytest.raises(ValueError, match="profile"):
        evidence_key(family="f", profile="campaign", mechanism="m", scope="s", environment=ENV)


def test_suite_scope_is_the_whole_tree_fingerprint(tree: Path) -> None:
    parts = key_parts(tree, "suite", "continuous", ENV)
    assert parts["scope_fingerprint"] == input_fingerprint.fingerprint(tree)


def test_suite_pr_key_needs_no_declarations(tree: Path) -> None:
    (tree / "scopes.yaml").write_text("not: [valid")
    parts = key_parts(tree, "suite", "continuous", ENV)
    assert DIGEST.match(parts["key"])


def test_make_body_carries_the_key_parts() -> None:
    parts = {"key": KEY, "family": "suite", "profile": "continuous", "environment": ENV}
    body = make_body(parts, run_url="u", sha="s", event="push", extra={"coverage": "91.2"})
    assert body["schema"] == SCHEMA
    assert body["key"] == KEY
    assert body["result"] == "pass"
    assert body["extra"] == {"coverage": "91.2"}
    assert body_mismatch(body, KEY, "s") is None


def test_environment_from_lock(tmp_path: Path) -> None:
    (tmp_path / ".python-version").write_text("3.13\n")
    (tmp_path / "uv.lock").write_text(
        '[[package]]\nname = "pyspark"\nversion = "4.1.1"\n\n'
        '[[package]]\nname = "delta-spark"\nversion = "4.2.0"\n'
    )
    env = environment_from_lock(tmp_path, java="17", runner_image="img")
    assert env == {
        "source": "lock",
        "python": "3.13",
        "pyspark": "4.1.1",
        "delta": "4.2.0",
        "java": "17",
        "runner_image": "img",
    }


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "evidence.py"


def test_cli_record_writes_a_body_whose_key_it_prints(tree: Path) -> None:
    (tree / ".python-version").write_text("3.13\n")
    (tree / "uv.lock").write_text('[[package]]\nname = "pyspark"\nversion = "4.1.1"\n')
    out = tree / "evidence.json"
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--root",
            str(tree),
            "record",
            str(out),
            "suite",
            "--profile",
            "continuous",
            "--run-url",
            "u",
            "--sha",
            "s",
            "--event",
            "push",
            "--extra",
            "coverage=91.2",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    lines = dict(line.split("=", 1) for line in result.stdout.splitlines())
    body = json.loads(out.read_text())
    assert body["key"] == lines["key"]
    assert lines["name"] == f"{RECORD_PREFIX}{lines['key']}"
    assert body["environment"]["pyspark"] == "4.1.1"
    assert body["extra"] == {"coverage": "91.2"}


# plan: the Spark Tests decision for one run.


def _plan(tree: Path, artifacts=None, runs=None, *, fresh=False, scopes=None) -> dict[str, str]:
    return plan(
        tree,
        ENV,
        "o/r",
        REPO_ID,
        fresh=fresh,
        fetch=_any_fetcher(artifacts or [], runs or []),
        fetch_bytes=_key_zip_fetcher(),
        scopes_path=scopes or tree / "scopes.yaml",
    )


_BODY_KEYS: dict[int, str] = {}


def _any_fetcher(artifacts: list[dict], runs: list[dict]):
    by_id = {r["id"]: r for r in runs}

    def fetch(endpoint: str) -> dict:
        if "/actions/artifacts?name=" in endpoint:
            name = endpoint.split("name=")[1].split("&")[0]
            return {"artifacts": [a for a in artifacts if a["name"] == name]}
        return by_id[int(endpoint.rsplit("/", 1)[1])]

    return fetch


def _key_zip_fetcher():
    def fetch_bytes(endpoint: str) -> bytes:
        artifact_id = int(endpoint.split("/artifacts/")[1].split("/")[0])
        return _zip(
            {"schema": SCHEMA, "key": _BODY_KEYS[artifact_id], "sha": f"sha{artifact_id // 10}"}
        )

    return fetch_bytes


def _record_for(key: str, run_id: int, path: str = WORKFLOW_PATH):
    _BODY_KEYS[run_id * 10] = key
    return _artifact(run_id, name=f"{RECORD_PREFIX}{key}"), _run(run_id, path=path)


def test_plan_with_no_records_runs_the_suite_and_the_real_families(tree: Path) -> None:
    out = _plan(tree)
    assert out["reason"] == "no-record"
    assert out["suite_name"] == f"{RECORD_PREFIX}{out['suite_key']}"
    matrix = json.loads(out["targeted_matrix"])
    assert [m["family"] for m in matrix] == ["writes"]
    assert matrix[0]["budget"] == 5
    decisions = {d["family"]: d["decision"] for d in json.loads(out["decisions"])}
    assert decisions == {"suite": "ran", "writes": "ran", "later": "stub"}


def test_plan_reuses_found_evidence(tree: Path) -> None:
    suite_key = key_parts(tree, "suite", "continuous", ENV)["key"]
    writes_key = _key(tree)
    a1, r1 = _record_for(suite_key, 1)
    a2, r2 = _record_for(writes_key, 2)
    out = _plan(tree, [a1, a2], [r1, r2])
    assert out["reason"] == "found"
    assert out["reuse_run_id"] == "1"
    assert json.loads(out["targeted_matrix"]) == []
    decisions = {d["family"]: d["decision"] for d in json.loads(out["decisions"])}
    assert decisions["writes"].startswith("reused ")


def test_plan_fresh_runs_everything(tree: Path) -> None:
    suite_key = key_parts(tree, "suite", "continuous", ENV)["key"]
    a1, r1 = _record_for(suite_key, 1)
    out = _plan(tree, [a1], [r1], fresh=True)
    assert out["reason"] == "forced"
    assert [m["family"] for m in json.loads(out["targeted_matrix"])] == ["writes"]


def test_plan_fails_closed_on_unreadable_declarations(tree: Path) -> None:
    suite_key = key_parts(tree, "suite", "continuous", ENV)["key"]
    a1, r1 = _record_for(suite_key, 1)
    bad = tree / "bad.yaml"
    bad.write_text("version: 7\nfamilies: []\n")
    out = _plan(tree, [a1], [r1], scopes=bad)
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")
    assert json.loads(out["targeted_matrix"]) == []


def test_plan_on_the_real_declarations_runs_the_targeted_families() -> None:
    """With no record to reuse, the write path and the protocol run targeted; mutation never."""
    root = Path(__file__).resolve().parents[1]
    with patch("evidence.input_fingerprint.fingerprint", return_value="0" * 64):
        out = plan(
            root,
            ENV,
            "o/r",
            REPO_ID,
            fresh=False,
            fetch=_any_fetcher([], []),
            fetch_bytes=_key_zip_fetcher(),
        )
    matrix = json.loads(out["targeted_matrix"])
    assert [entry["family"] for entry in matrix] == ["write-path", "protocol"]
    # The targeted job's timeout is the entry's budget, and its record needs the key.
    assert matrix[0]["budget"] == 45
    assert matrix[0]["key"]
    stubs = [d["family"] for d in json.loads(out["decisions"]) if d["decision"] == "stub"]
    assert stubs == []
    # Mutation scoring runs only in the assurance workflow: never on a pull request.
    assert "mutation" not in [d["family"] for d in json.loads(out["decisions"])]


def _real_assurance_plan(profile: str) -> dict[str, str]:
    root = Path(__file__).resolve().parents[1]
    env = {**ENV, "runner_image": "ubuntu24/1"}
    with patch("evidence.input_fingerprint.fingerprint", return_value="0" * 64):
        return assurance_plan(
            root,
            env,
            "o/r",
            REPO_ID,
            profile=profile,
            fresh=True,
            fetch=_any_fetcher([], []),
            fetch_bytes=_key_zip_fetcher(),
        )


def test_a_milestone_fans_mutation_out_into_one_leg_per_curated_mutant() -> None:
    out = _real_assurance_plan("milestone")
    legs = [e for e in json.loads(out["matrix"]) if e["family"] == "mutation"]
    library = mutation_module().mutant_library.load_library()
    assert [leg["mutant"] for leg in legs] == ["mutmut", *(m.id for m in library.mutants)]
    # Every leg carries the family's key and parts, so the report can record evidence once.
    assert len({leg["key"] for leg in legs}) == 1
    assert all(leg["parts"]["family"] == "mutation" for leg in legs)
    assert all(leg["commands"] and leg["budget"] > 60 for leg in legs[1:])
    row = [d for d in json.loads(out["decisions"]) if d["family"] == "mutation"]
    assert row == [{"family": "mutation", "decision": "ran", "reason": "forced"}]


def test_a_campaign_skips_mutation() -> None:
    out = _real_assurance_plan("campaign")
    assert "mutation" not in [e["family"] for e in json.loads(out["matrix"])]
    row = [d for d in json.loads(out["decisions"]) if d["family"] == "mutation"]
    assert row == [{"family": "mutation", "decision": "skipped", "reason": "milestone only"}]


def test_a_milestone_on_the_real_declarations_runs_the_core_properties() -> None:
    """The core properties run in a milestone though pull requests run them elsewhere."""
    root = Path(__file__).resolve().parents[1]
    env = {**ENV, "runner_image": "ubuntu24/1"}
    with patch("evidence.input_fingerprint.fingerprint", return_value="0" * 64):
        out = assurance_plan(
            root,
            env,
            "o/r",
            REPO_ID,
            profile="milestone",
            fresh=True,
            fetch=_any_fetcher([], []),
            fetch_bytes=_key_zip_fetcher(),
        )
    assert "core-properties" in [entry["family"] for entry in json.loads(out["matrix"])]


def test_plan_output_values_are_single_lines(tree: Path) -> None:
    out = _plan(tree)
    assert all("\n" not in value for value in out.values())


# assurance-plan: what a milestone or campaign run runs.


def _assure(tree: Path, profile: str, artifacts=None, runs=None, *, fresh=False):
    env = {**ENV, "runner_image": "ubuntu24/1"}
    return assurance_plan(
        tree,
        env,
        "o/r",
        REPO_ID,
        profile=profile,
        fresh=fresh,
        fetch=_any_fetcher(artifacts or [], runs or []),
        fetch_bytes=_key_zip_fetcher(),
        scopes_path=tree / "scopes.yaml",
    )


def _milestone_key(tree: Path, family: str) -> str:
    env = {**ENV, "runner_image": "ubuntu24/1"}
    return key_parts(tree, family, "milestone", env, scopes_path=tree / "scopes.yaml")["key"]


def test_milestone_runs_every_family_with_a_mechanism_including_the_suite(tree: Path) -> None:
    out = _assure(tree, "milestone")
    matrix = json.loads(out["matrix"])
    assert [m["family"] for m in matrix] == ["suite", "writes"]
    assert all(DIGEST.match(m["key"]) for m in matrix)
    decisions = {d["family"]: d["decision"] for d in json.loads(out["decisions"])}
    assert decisions["later"] == "stub"


def test_milestone_reuses_a_milestone_record_from_the_assurance_workflow(tree: Path) -> None:
    a1, r1 = _record_for(_milestone_key(tree, "suite"), 1, ASSURANCE_WORKFLOW)
    out = _assure(tree, "milestone", [a1], [r1])
    assert [m["family"] for m in json.loads(out["matrix"])] == ["writes"]


def test_milestone_ignores_records_from_the_pull_request_workflow(tree: Path) -> None:
    a1, r1 = _record_for(_milestone_key(tree, "suite"), 1, WORKFLOW_PATH)
    out = _assure(tree, "milestone", [a1], [r1])
    assert [m["family"] for m in json.loads(out["matrix"])] == ["suite", "writes"]


def test_fresh_milestone_runs_everything(tree: Path) -> None:
    a1, r1 = _record_for(_milestone_key(tree, "suite"), 1, ASSURANCE_WORKFLOW)
    out = _assure(tree, "milestone", [a1], [r1], fresh=True)
    assert [m["family"] for m in json.loads(out["matrix"])] == ["suite", "writes"]


def test_campaign_never_looks_up_or_keys(tree: Path) -> None:
    def fetch(endpoint: str) -> dict:
        raise AssertionError("campaign runs make no API call")

    out = assurance_plan(
        tree,
        ENV,
        "o/r",
        REPO_ID,
        profile="campaign",
        fresh=False,
        fetch=fetch,
        fetch_bytes=_key_zip_fetcher(),
        scopes_path=tree / "scopes.yaml",
    )
    matrix = json.loads(out["matrix"])
    assert [m["family"] for m in matrix] == ["suite", "writes"]
    assert {m["key"] for m in matrix} == {""}


def test_milestone_key_depends_on_the_runner_image(tree: Path) -> None:
    env_a = {**ENV, "runner_image": "a"}
    env_b = {**ENV, "runner_image": "b"}
    key_a = key_parts(tree, "suite", "milestone", env_a, scopes_path=tree / "scopes.yaml")
    key_b = key_parts(tree, "suite", "milestone", env_b, scopes_path=tree / "scopes.yaml")
    assert key_a["key"] != key_b["key"]


def test_suite_milestone_key_hashes_its_declared_command(tree: Path) -> None:
    before = _milestone_key(tree, "suite")
    (tree / "scopes.yaml").write_text(
        SCOPES_YAML.replace('command: [pytest, -m, "not install_smoke"]', "command: [pytest]")
    )
    assert _milestone_key(tree, "suite") != before


# Recording what the plan keyed: a job's checkout gains files as it runs.


def _record_cli(tree: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(tree), "record", *args],
        capture_output=True,
        text=True,
    )


def test_record_with_parts_keeps_the_planned_key_after_the_checkout_changes(tree: Path) -> None:
    planned = _plan(tree)
    parts = planned["suite_parts"]
    (tree / "coverage-data").mkdir()
    (tree / "coverage-data" / ".coverage.spark").write_text("data\n")
    assert key_parts(tree, "suite", "continuous", ENV)["key"] != planned["suite_key"]
    out = tree / "evidence.json"
    common = ["--profile", "continuous", "--run-url", "u", "--sha", "s", "--event", "push"]
    result = _record_cli(tree, str(out), "suite", *common, "--parts", parts)
    assert result.returncode == 0, result.stderr
    assert json.loads(out.read_text())["key"] == planned["suite_key"]
    assert f"key={planned['suite_key']}" in result.stdout


@pytest.mark.parametrize(
    "tamper",
    [
        pytest.param(lambda p: {**p, "scope_fingerprint": "0" * 64}, id="altered-part"),
        pytest.param(lambda p: {k: v for k, v in p.items() if k != "environment"}, id="missing"),
    ],
)
def test_parts_that_do_not_hash_to_their_key_are_refused(tree: Path, tamper) -> None:
    parts = json.loads(_plan(tree)["suite_parts"])
    with pytest.raises(ValueError, match="key parts"):
        parts_from_json(json.dumps(tamper(parts)))


def test_record_refuses_parts_for_another_family(tree: Path) -> None:
    parts = _plan(tree)["suite_parts"]
    common = ["--profile", "continuous", "--run-url", "u", "--sha", "s", "--event", "push"]
    result = _record_cli(tree, str(tree / "e.json"), "writes", *common, "--parts", parts)
    assert result.returncode == 1
    assert "key parts are for suite/continuous" in result.stderr


def test_matrix_entries_carry_their_key_parts(tree: Path) -> None:
    (entry,) = json.loads(_plan(tree)["targeted_matrix"])
    assert entry["parts"]["key"] == entry["key"]
    assert parts_from_json(json.dumps(entry["parts"]))["family"] == "writes"
    suite = json.loads(_assure(tree, "milestone")["matrix"])[0]
    assert suite["parts"]["profile"] == "milestone"
    assert suite["parts"]["environment"]["runner_image"] == "ubuntu24/1"


def test_a_fresh_mutant_plan_scores_only_the_fresh_mutants(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    legs = [{"mutant": "held-out", "commands": [["uv", "run", "pytest"]], "budget": 70}]
    with patch("evidence.mutation_module") as module:
        module.return_value.plan_legs.return_value = legs
        module.return_value.mutant_library.FRESH_PATH = tmp_path / "fresh.yaml"
        out = assurance_plan(
            root,
            {**ENV, "runner_image": "ubuntu24/1"},
            "o/r",
            REPO_ID,
            profile="milestone",
            fresh=False,
            fetch=_any_fetcher([], []),
            fetch_bytes=_key_zip_fetcher(),
            mutants="fresh",
        )
    matrix = json.loads(out["matrix"])
    assert matrix == [{"family": "mutation", "key": "", "parts": None, "fresh": True, **legs[0]}]
    assert json.loads(out["decisions"]) == [
        {"family": "mutation", "decision": "ran", "reason": "fresh mutants"}
    ]
    module.return_value.plan_legs.assert_called_once_with(
        library_path=tmp_path / "fresh.yaml", curated=False
    )
