"""Tests for scripts/spark_reuse.py, the Spark Tests reuse-record lookup."""

from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path
from typing import Any

import pytest
from spark_reuse import (
    RECORD_PREFIX,
    WORKFLOW_PATH,
    lookup,
    read_record_body,
    select_record,
    write_record,
)

REPO_ID = 1151043568
FORK_ID = 99
FP = "a" * 64
NAME = f"{RECORD_PREFIX}{FP}"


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
    return {"fingerprint": FP, "sha": f"sha{run_id}", **overrides}


def _bodies(**by_run: dict[str, Any]):
    """A body reader keyed by artifact id; runs without an entry get a matching body."""

    def read(artifact_id: int) -> dict[str, Any]:
        run_id = artifact_id // 10
        return by_run.get(f"r{run_id}", _body(run_id))

    return read


def _select(artifacts: list[dict], runs, bodies=None):
    found, _ = select_record(artifacts, runs, REPO_ID, FP, bodies or _bodies())
    return found


def _zip(body: dict[str, Any] | str, name: str = "spark-pass.json") -> bytes:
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
        pytest.param(_body(1, fingerprint="b" * 64), "fingerprint mismatch", id="fingerprint"),
        pytest.param(_body(1, sha="merge-commit-sha"), "sha mismatch", id="sha"),
        pytest.param(_body(1, sha=""), "sha mismatch", id="empty-sha"),
        pytest.param({"fingerprint": FP}, "sha mismatch", id="missing-sha"),
        pytest.param({"sha": "sha1"}, "fingerprint mismatch", id="missing-fingerprint"),
    ],
)
def test_record_whose_body_disagrees_is_skipped(body: dict, reason: str) -> None:
    found, skipped = select_record([_artifact(1)], _runs(_run(1)), REPO_ID, FP, _bodies(r1=body))
    assert found is None
    assert skipped == [reason]


def test_mismatched_newest_falls_back_to_older_matching_record() -> None:
    artifacts = [
        _artifact(1, created="2026-11-19T10:00:00Z"),
        _artifact(2, created="2026-11-20T10:00:00Z"),
    ]
    bodies = _bodies(r2=_body(2, sha="merge-commit-sha"))
    found, skipped = select_record(artifacts, _runs(_run(1), _run(2)), REPO_ID, FP, bodies)
    assert found is not None
    assert found["run_id"] == 1
    assert skipped == ["sha mismatch"]


def test_untrusted_run_body_is_never_read() -> None:
    def read(artifact_id: int) -> dict:
        raise AssertionError("body of an untrusted run read")

    found, _ = select_record(
        [_artifact(1)], _runs(_run(1, conclusion="failure")), REPO_ID, FP, read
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
        FP,
        "o/r",
        REPO_ID,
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
        FP,
        "o/r",
        REPO_ID,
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
        FP,
        "o/r",
        REPO_ID,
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
        FP,
        "o/r",
        REPO_ID,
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
        FP,
        "o/r",
        REPO_ID,
        fresh=False,
        fetch=_fetcher([_artifact(7)], [_run(7)]),
        fetch_bytes=fetch_bytes,
    )
    assert seen == ["repos/o/r/actions/artifacts/70/zip"]


def test_lookup_no_record() -> None:
    out = lookup(
        FP, "o/r", REPO_ID, fresh=False, fetch=_fetcher([], []), fetch_bytes=_zip_fetcher()
    )
    assert out == {"reuse_url": "", "reuse_run_id": "", "reason": "no-record"}


def test_lookup_forced_makes_no_call() -> None:
    def fetch(endpoint: str) -> dict:
        raise AssertionError("no API call expected")

    out = lookup(FP, "o/r", REPO_ID, fresh=True, fetch=fetch, fetch_bytes=_zip_fetcher())
    assert out["reason"] == "forced"
    assert out["reuse_url"] == ""


def test_lookup_api_error_is_a_full_run_not_a_failure() -> None:
    def fetch(endpoint: str) -> dict:
        raise RuntimeError("HTTP 502")

    out = lookup(FP, "o/r", REPO_ID, fresh=False, fetch=fetch, fetch_bytes=_zip_fetcher())
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")
    assert "HTTP 502" in out["reason"]


@pytest.mark.parametrize("fp", ["", "not-a-digest"])
def test_lookup_rejects_a_missing_or_malformed_fingerprint(fp: str) -> None:
    out = lookup(
        fp, "o/r", REPO_ID, fresh=False, fetch=_fetcher([], []), fetch_bytes=_zip_fetcher()
    )
    assert out["reuse_url"] == ""
    assert out["reason"].startswith("lookup-error: ")


def test_lookup_error_reason_is_one_line() -> None:
    def fetch(endpoint: str) -> dict:
        raise RuntimeError("line one\nline two")

    out = lookup(FP, "o/r", REPO_ID, fresh=False, fetch=fetch, fetch_bytes=_zip_fetcher())
    assert "\n" not in out["reason"]


def test_write_record(tmp_path: Path) -> None:
    out = tmp_path / "record.json"
    write_record(out, fingerprint=FP, run_url="u", sha="s", event="push", coverage="91.2")
    assert json.loads(out.read_text()) == {
        "fingerprint": FP,
        "run_url": "u",
        "sha": "s",
        "event": "push",
        "coverage": "91.2",
    }
