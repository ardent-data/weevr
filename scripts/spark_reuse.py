#!/usr/bin/env python3
"""Find, or write, the record of a passing Spark Tests run for a fingerprint.

A full Spark Tests run that passes uploads a small artifact named
``spark-pass-<fingerprint>`` (see ``scripts/input_fingerprint.py``). A later
run with the same fingerprint looks it up and, when it can trust it, reports
the earlier run instead of testing the same inputs again.

A record is trusted only when all of these hold:

* the artifact name matches exactly and the artifact has not expired;
* the run that uploaded it was triggered from this repository, not a fork
  (``head_repository_id`` is set by GitHub, so a fork PR can't forge it);
* that run is the Spark Tests workflow and concluded ``success``;
* the record's own body names the same fingerprint, and its ``sha`` is the
  head SHA of the run that uploaded it.

A record whose body disagrees is skipped (an older one may still match). A
lookup problem never fails the job: it reports ``lookup-error`` and the
workflow runs in full.

Usage:
    python scripts/spark_reuse.py lookup FINGERPRINT [--fresh]
    python scripts/spark_reuse.py record OUT --fingerprint FP --run-url URL
        --sha SHA --event EVENT --coverage PCT    (one line)

A record's ``--sha`` is the run's head SHA: the pull request's head on
``pull_request`` runs, not the merge commit GitHub tests.

``lookup`` prints ``key=value`` lines for ``$GITHUB_OUTPUT``: ``reuse_url``,
``reuse_run_id`` and ``reason`` (``found``, ``no-record``, ``forced`` or
``lookup-error: <cause>``; ``no-record`` notes how many records were skipped
and why). It reads ``GITHUB_REPOSITORY`` and ``GITHUB_REPOSITORY_ID`` and calls
the API through ``gh api``.

Only the standard library is used.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import subprocess
import sys
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

RECORD_PREFIX = "spark-pass-"
WORKFLOW_PATH = ".github/workflows/spark-tests.yaml"
RECORD_FILE = "spark-pass.json"
# A real record body is a few hundred bytes; anything far larger isn't one.
MAX_RECORD_BYTES = 64 * 1024
DIGEST = re.compile(r"^[0-9a-f]{64}$")

Fetch = Callable[[str], dict[str, Any]]
FetchBytes = Callable[[str], bytes]


def read_record_body(data: bytes) -> dict[str, Any]:
    """Return the JSON body of a downloaded ``spark-pass-*`` artifact zip.

    Raises:
        ValueError: The data isn't a zip holding a JSON object in ``spark-pass.json``
            of at most ``MAX_RECORD_BYTES``.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            size = archive.getinfo(RECORD_FILE).file_size
            if size > MAX_RECORD_BYTES:
                raise ValueError(f"{size} bytes, over {MAX_RECORD_BYTES}")
            body = json.loads(archive.read(RECORD_FILE))
    except (zipfile.BadZipFile, KeyError, ValueError) as exc:
        raise ValueError(f"unreadable record body: {exc}") from exc
    if not isinstance(body, dict):
        raise ValueError("unreadable record body: not a JSON object")
    return body


def _body_mismatch(body: dict[str, Any], fingerprint: str, head_sha: str) -> str | None:
    """Why ``body`` doesn't belong to its artifact name and run, or None when it does."""
    if not body.get("fingerprint") or body.get("fingerprint") != fingerprint:
        return "fingerprint mismatch"
    if not body.get("sha") or body.get("sha") != head_sha:
        return "sha mismatch"
    return None


def select_record(
    artifacts: list[dict[str, Any]],
    fetch_run: Callable[[int], dict[str, Any]],
    repo_id: int,
    fingerprint: str,
    read_body: Callable[[int], dict[str, Any]],
) -> tuple[dict[str, Any] | None, list[str]]:
    """Return the newest trusted record among ``artifacts`` (or None), and why others were skipped.

    ``read_body`` takes an artifact id and returns its record body; it is
    called only for records whose run is already trusted. The skip reasons
    cover records skipped for their body only.
    """
    skipped: list[str] = []
    name = f"{RECORD_PREFIX}{fingerprint}"
    candidates = [
        a
        for a in artifacts
        if a.get("name") == name
        and not a.get("expired", True)
        and (a.get("workflow_run") or {}).get("head_repository_id") == repo_id
    ]
    candidates.sort(key=lambda a: a.get("created_at") or "", reverse=True)
    for artifact in candidates:
        run = fetch_run(int(artifact["workflow_run"]["id"]))
        if not (
            run.get("path") == WORKFLOW_PATH
            and run.get("conclusion") == "success"
            and (run.get("head_repository") or {}).get("id") == repo_id
        ):
            continue
        mismatch = _body_mismatch(
            read_body(int(artifact["id"])), fingerprint, run.get("head_sha", "")
        )
        if mismatch:
            skipped.append(mismatch)
            continue
        found = {
            "run_id": run["id"],
            "run_url": run.get("html_url", ""),
            "sha": run.get("head_sha", ""),
            "event": run.get("event", ""),
        }
        return found, skipped
    return None, skipped


def lookup(
    fingerprint: str,
    repo: str,
    repo_id: int,
    *,
    fresh: bool,
    fetch: Fetch,
    fetch_bytes: FetchBytes,
) -> dict[str, str]:
    """Decide whether this run can reuse an earlier one; never raises."""
    result = {"reuse_url": "", "reuse_run_id": "", "reason": "no-record"}
    if fresh:
        result["reason"] = "forced"
        return result
    try:
        if not DIGEST.match(fingerprint):
            raise ValueError(f"no usable fingerprint ({fingerprint!r})")
        listing = fetch(
            f"repos/{repo}/actions/artifacts?name={RECORD_PREFIX}{fingerprint}&per_page=100"
        )
        found, skipped = select_record(
            listing.get("artifacts", []),
            lambda run_id: fetch(f"repos/{repo}/actions/runs/{run_id}"),
            repo_id,
            fingerprint,
            lambda artifact_id: read_record_body(
                fetch_bytes(f"repos/{repo}/actions/artifacts/{artifact_id}/zip")
            ),
        )
    except Exception as exc:  # any lookup failure means a full run, never a failed job
        cause = " ".join(str(exc).split()) or type(exc).__name__
        result["reason"] = f"lookup-error: {cause}"
        return result
    if found:
        result.update(reuse_url=found["run_url"], reuse_run_id=str(found["run_id"]), reason="found")
    elif skipped:
        result["reason"] = f"no-record ({len(skipped)} skipped: {', '.join(sorted(set(skipped)))})"
    return result


def write_record(
    out: Path, *, fingerprint: str, run_url: str, sha: str, event: str, coverage: str
) -> None:
    """Write the JSON body of a ``spark-pass-<fingerprint>`` artifact."""
    body = {
        "fingerprint": fingerprint,
        "run_url": run_url,
        "sha": sha,
        "event": event,
        "coverage": coverage,
    }
    out.write_text(json.dumps(body, indent=2) + "\n")


def _gh_fetch_bytes(endpoint: str) -> bytes:
    result = subprocess.run(["gh", "api", endpoint], capture_output=True)
    if result.returncode != 0:
        stderr = result.stderr.decode(errors="replace").strip()[:200]
        raise RuntimeError(f"gh api {endpoint.split('?')[0]}: {stderr}")
    return result.stdout


def _gh_fetch(endpoint: str) -> dict[str, Any]:
    return json.loads(_gh_fetch_bytes(endpoint))


def main(argv: list[str] | None = None) -> int:
    """Run the ``lookup`` or ``record`` subcommand."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    find = sub.add_parser("lookup", help="find a trusted passing run")
    find.add_argument("fingerprint")
    find.add_argument("--fresh", action="store_true", help="skip the lookup; run in full")
    rec = sub.add_parser("record", help="write a record body")
    rec.add_argument("out", type=Path)
    for flag in ("--fingerprint", "--run-url", "--sha", "--event", "--coverage"):
        rec.add_argument(flag, required=True)
    args = parser.parse_args(argv)

    if args.command == "record":
        write_record(
            args.out,
            fingerprint=args.fingerprint,
            run_url=args.run_url,
            sha=args.sha,
            event=args.event,
            coverage=args.coverage,
        )
        return 0

    repo = os.environ.get("GITHUB_REPOSITORY", "")
    repo_id = int(os.environ.get("GITHUB_REPOSITORY_ID") or 0)
    out = lookup(
        args.fingerprint,
        repo,
        repo_id,
        fresh=args.fresh,
        fetch=_gh_fetch,
        fetch_bytes=_gh_fetch_bytes,
    )
    for key, value in out.items():
        print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
