#!/usr/bin/env python3
"""Key, write and find evidence records: "family F passed for these inputs".

An evidence record says that a mechanism family's checks passed for one set of inputs.
Its key is a SHA-256 over:

* the record schema version;
* the family name and the profile (``continuous`` for the suite on pull requests and
  pushes, ``targeted`` for a family run in the targeted matrix, ``milestone`` for the
  assurance workflow);
* the mechanism version: what runs the checks (see :func:`mechanism_version`);
* the scope fingerprint: the family's files, hashed as ``scripts/input_fingerprint.py``
  hashes the tree (the whole-tree ``suite`` gets exactly that fingerprint);
* the environment: Python, PySpark, Delta and Java versions, and for milestone records
  the runner image.

A passing run uploads its record as an artifact named ``evidence-<key>``. A later run
with the same key looks it up and, when it can trust it, reports the earlier run instead
of running the same checks again. Evidence is a cache: any doubt is a miss.

A record is trusted only when all of these hold:

* the artifact name matches exactly and the artifact has not expired;
* the run that uploaded it was triggered from this repository, not a fork
  (``head_repository_id`` is set by GitHub, so a fork PR can't forge it);
* that run is the workflow that writes records for the profile (Spark Tests for
  ``continuous`` and ``targeted``, the assurance workflow for ``milestone``) and
  concluded ``success``;
* the record body's schema is known, it names the same key, and its ``sha`` is the head
  SHA of the run that uploaded it.

A record whose body disagrees is skipped (an older one may still match). A lookup
problem never fails the job: it reports ``lookup-error`` and the checks run.

Usage (global options ``--root DIR`` and ``--scopes FILE`` go before the subcommand):
    python scripts/evidence.py key FAMILY --profile P [--java V] [--runner-image I]
    python scripts/evidence.py lookup KEY --profile P [--fresh]
    python scripts/evidence.py record OUT FAMILY --profile P --run-url URL --sha SHA
        --event EVENT [--java V] [--runner-image I] [--extra NAME=VALUE ...] [--parts JSON]
    python scripts/evidence.py plan [--java V] [--fresh]
    python scripts/evidence.py assurance-plan --profile milestone|campaign
        [--mutants curated|fresh]
        [--java V] [--runner-image I] [--fresh]
    python scripts/evidence.py run FAMILY [-- EXTRA_ARGS ...]

``record --parts`` writes the key parts a plan printed instead of hashing the checkout
again, after checking that they hash to their key: a job that ran checks has created
files (coverage data, logs) that would change the scope fingerprint.

``plan`` is the Spark Tests decision for a pull request or push: the suite's key, key parts
and lookup (``suite_key``, ``suite_name``, ``suite_parts``, ``reuse_url``, ``reuse_run_id``,
``reason``), the targeted matrix (``targeted_matrix``: JSON list of
``{"family", "key", "budget", "parts"}`` for each
family with a mechanism whose evidence missed; stubs and the suite never appear), and
``decisions`` (JSON list of ``{"family", "decision", "reason"}`` for the summary). If the
scope declarations can't be read, it fails closed: the suite runs in full and the matrix
is empty. ``assurance-plan`` is the same decision for the assurance workflow: every
family with a mechanism (the suite included, by its declared command); a milestone run
reuses a valid milestone record unless ``--fresh``, a campaign run never reuses. It prints
``matrix`` and ``decisions``. ``run`` runs a declared family's command under ``uv run``,
with any extra arguments appended, and exits with its status.

``key`` and ``record`` print ``key=<hex>`` and ``name=evidence-<hex>`` for
``$GITHUB_OUTPUT``. ``lookup`` prints ``reuse_url``, ``reuse_run_id`` and ``reason``
(``found``, ``no-record``, ``forced`` or ``lookup-error: <cause>``; ``no-record`` notes
how many records were skipped and why). It reads ``GITHUB_REPOSITORY`` and
``GITHUB_REPOSITORY_ID`` and calls the API through ``gh api``.

The CI environment is read from the lock (``source: lock``): Python from
``.python-version``, PySpark and delta-spark from ``uv.lock`` (installed with
``--locked``), Java as the workflow passes it.

The suite's key, record bodies and lookups use only the standard library. Families other
than the suite are read from ``tests/assurance/scopes.yaml``, which needs PyYAML
(``uv run --no-project --with pyyaml==<version in uv.lock>``).
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib
import io
import json
import os
import re
import subprocess
import sys
import zipfile
from collections.abc import Callable, Mapping
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

import input_fingerprint

if TYPE_CHECKING:  # the loader needs PyYAML; import it only to type-check
    import assurance_scopes

SCHEMA = 1
RECORD_PREFIX = "evidence-"
RECORD_FILE = "evidence.json"
# A real record body is a few hundred bytes; anything far larger isn't one.
MAX_RECORD_BYTES = 64 * 1024
DIGEST = re.compile(r"^[0-9a-f]{64}$")

SUITE = "suite"
PROFILES = ("continuous", "targeted", "milestone")
SPARK_TESTS_WORKFLOW = ".github/workflows/spark-tests.yaml"
ASSURANCE_WORKFLOW = ".github/workflows/assurance.yaml"
WORKFLOW_BY_PROFILE = {
    "continuous": SPARK_TESTS_WORKFLOW,
    "targeted": SPARK_TESTS_WORKFLOW,
    "milestone": ASSURANCE_WORKFLOW,
}
# On pull requests and pushes the suite runs in the Spark Tests workflow's own jobs. That
# workflow file is a test input (scripts/input_fingerprint.py), so the whole-tree scope
# already covers what runs the suite; its mechanism version is this fixed label.
SUITE_PR_MECHANISM = "runs_in:spark-tests"

Fetch = Callable[[str], dict[str, Any]]
FetchBytes = Callable[[str], bytes]
SCRIPTS = Path(__file__).resolve().parent


def mutation_module() -> ModuleType:
    """Import the mutant scorer (``scripts/assurance/mutation.py``; needs PyYAML)."""
    assurance = SCRIPTS / "assurance"
    if str(assurance) not in sys.path:
        sys.path.insert(0, str(assurance))
    return importlib.import_module("mutation")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def scopes_module() -> ModuleType:
    """Import the scope declarations' loader (needs PyYAML)."""
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    return importlib.import_module("assurance_scopes")


def scope_fingerprint(root: Path, family: assurance_scopes.Family | None = None) -> str:
    """Hash a family's files as ``input_fingerprint.py`` hashes the tree.

    ``None`` or a whole-tree family gives the whole-tree fingerprint itself.
    """
    if family is None or family.whole_tree:
        return input_fingerprint.fingerprint(root)
    return input_fingerprint.explain(root, select=family.matches).digest


def mechanism_version(root: Path, family: assurance_scopes.Family | None, profile: str) -> str:
    """Hash what runs a family's checks for ``profile``.

    The suite on pull requests and pushes is run by the Spark Tests workflow, which the
    whole-tree scope already hashes, so its version is a fixed label. Otherwise it is the
    declared ``command`` plus the contents of every file the mechanism's ``version_paths``
    globs match (a harness, a model, generators): editing one changes the version.
    """
    if family is None or (profile != "milestone" and family.name == SUITE):
        return _sha256(SUITE_PR_MECHANISM.encode())
    mechanism = family.mechanism
    if mechanism is None:
        raise ValueError(f"family {family.name!r} is a stub: it has no mechanism to run")
    glob_matches = scopes_module().glob_matches
    files = [
        path
        for path in input_fingerprint.list_inputs(root)
        if any(glob_matches(glob, path) for glob in mechanism.version_paths)
    ]
    digest = hashlib.sha256(_canonical(list(mechanism.command)))
    for path in files:
        digest.update(path.encode() + b"\0" + (root / path).read_bytes() + b"\0")
    return digest.hexdigest()


def _lock_version(lock_text: str, package: str) -> str | None:
    name: str | None = None
    for line in lock_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            name = None
        elif stripped.startswith("name = "):
            name = stripped.removeprefix("name = ").strip('"')
        elif name == package and stripped.startswith("version = "):
            return stripped.removeprefix("version = ").strip('"')
    return None


def environment_from_lock(
    root: Path, *, java: str, runner_image: str | None = None
) -> dict[str, str | None]:
    """The CI environment identity, read from what ``uv sync --locked`` installs."""
    lock = (root / "uv.lock").read_text()
    env: dict[str, str | None] = {
        "source": "lock",
        "python": (root / ".python-version").read_text().strip(),
        "pyspark": _lock_version(lock, "pyspark"),
        "delta": _lock_version(lock, "delta-spark"),
        "java": java,
    }
    if runner_image is not None:
        env["runner_image"] = runner_image
    return env


def evidence_key(
    *,
    family: str,
    profile: str,
    mechanism: str,
    scope: str,
    environment: Mapping[str, str | None],
) -> str:
    """The evidence key: a SHA-256 over every part that decides whether a record applies."""
    if profile not in PROFILES:
        raise ValueError(f"unknown profile {profile!r}; one of {', '.join(PROFILES)}")
    parts = {
        "schema": SCHEMA,
        "family": family,
        "profile": profile,
        "mechanism_version": mechanism,
        "scope_fingerprint": scope,
        "environment": dict(environment),
    }
    return _sha256(_canonical(parts))


def _family(name: str, scopes_path: Path | None) -> assurance_scopes.Family | None:
    """The declared family ``name``; ``None`` for the suite when no file is given."""
    if name == SUITE and scopes_path is None:
        return None
    module = scopes_module()
    scopes = module.load_scopes(scopes_path or module.SCOPES_PATH)
    try:
        return scopes.get(name)
    except KeyError:
        raise ValueError(f"no family {name!r} in the scope declarations") from None


def key_parts(
    root: Path,
    family: str,
    profile: str,
    environment: Mapping[str, str | None],
    *,
    scopes_path: Path | None = None,
    declared: assurance_scopes.Family | None = None,
) -> dict[str, Any]:
    """Compute a family's key and the parts it hashes.

    The suite on the pull-request path needs nothing from the scope declarations; every
    other family (and the suite's milestone command) is read from them, unless the
    caller passes the already-loaded ``declared`` family.
    """
    if declared is None and (family != SUITE or profile == "milestone" or scopes_path is not None):
        declared = _family(family, scopes_path)
    mechanism = mechanism_version(root, declared, profile)
    scope = scope_fingerprint(root, declared)
    key = evidence_key(
        family=family,
        profile=profile,
        mechanism=mechanism,
        scope=scope,
        environment=environment,
    )
    return {
        "key": key,
        "family": family,
        "profile": profile,
        "mechanism_version": mechanism,
        "scope_fingerprint": scope,
        "environment": dict(environment),
    }


_PART_FIELDS = ("family", "profile", "mechanism_version", "scope_fingerprint", "environment")


def parts_from_json(text: str) -> dict[str, Any]:
    """Read key parts a plan printed, and check that their key is the hash of the rest.

    A job that records evidence writes the parts its plan keyed rather than hashing its
    own checkout again: by then the checkout holds files the run created (downloaded
    coverage, logs), which would change the scope fingerprint.

    Raises:
        ValueError: The parts are malformed or their key doesn't match them.
    """
    try:
        parts = json.loads(text)
    except ValueError as exc:
        raise ValueError(f"unreadable key parts: {exc}") from exc
    if not isinstance(parts, dict) or any(f not in parts for f in ("key", *_PART_FIELDS)):
        raise ValueError("key parts need key, " + ", ".join(_PART_FIELDS))
    expected = evidence_key(
        family=parts["family"],
        profile=parts["profile"],
        mechanism=parts["mechanism_version"],
        scope=parts["scope_fingerprint"],
        environment=parts["environment"],
    )
    if parts["key"] != expected:
        raise ValueError("key parts don't hash to their key")
    return {name: parts[name] for name in ("key", *_PART_FIELDS)}


def make_body(
    parts: Mapping[str, Any],
    *,
    run_url: str,
    sha: str,
    event: str,
    extra: Mapping[str, str] | None = None,
    created: str | None = None,
) -> dict[str, Any]:
    """The JSON body of an ``evidence-<key>`` artifact for a passing run."""
    return {
        "schema": SCHEMA,
        **dict(parts),
        "result": "pass",
        "sha": sha,
        "run_url": run_url,
        "event": event,
        "created": created or dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "extra": dict(extra or {}),
    }


def read_record_body(data: bytes) -> dict[str, Any]:
    """Return the JSON body of a downloaded ``evidence-*`` artifact zip.

    Raises:
        ValueError: The data isn't a zip holding a JSON object in ``evidence.json`` of at
            most ``MAX_RECORD_BYTES``.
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


def body_mismatch(body: Mapping[str, Any], key: str, head_sha: str) -> str | None:
    """Why ``body`` doesn't belong to its artifact name and run, or None when it does."""
    if body.get("schema") != SCHEMA:
        return "unknown schema"
    if not body.get("key") or body.get("key") != key:
        return "key mismatch"
    if not body.get("sha") or body.get("sha") != head_sha:
        return "sha mismatch"
    return None


def select_record(
    artifacts: list[dict[str, Any]],
    fetch_run: Callable[[int], dict[str, Any]],
    repo_id: int,
    key: str,
    read_body: Callable[[int], dict[str, Any]],
    workflow_path: str,
) -> tuple[dict[str, Any] | None, list[str]]:
    """Return the newest trusted record among ``artifacts`` (or None), and why others were skipped.

    ``read_body`` takes an artifact id and returns its record body; it is called only for
    records whose run is already trusted. The skip reasons cover records skipped for their
    body only.
    """
    skipped: list[str] = []
    name = f"{RECORD_PREFIX}{key}"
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
            run.get("path") == workflow_path
            and run.get("conclusion") == "success"
            and (run.get("head_repository") or {}).get("id") == repo_id
        ):
            continue
        mismatch = body_mismatch(read_body(int(artifact["id"])), key, run.get("head_sha", ""))
        if mismatch:
            skipped.append(mismatch)
            continue
        found = {
            "run_id": run["id"],
            "run_url": run.get("html_url", ""),
            "sha": run.get("head_sha", ""),
            "event": run.get("event", ""),
            "artifact_id": artifact["id"],
        }
        return found, skipped
    return None, skipped


def lookup(
    key: str,
    repo: str,
    repo_id: int,
    *,
    profile: str,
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
        if not DIGEST.match(key):
            raise ValueError(f"no usable key ({key!r})")
        workflow_path = WORKFLOW_BY_PROFILE[profile]
        listing = fetch(f"repos/{repo}/actions/artifacts?name={RECORD_PREFIX}{key}&per_page=100")
        found, skipped = select_record(
            listing.get("artifacts", []),
            lambda run_id: fetch(f"repos/{repo}/actions/runs/{run_id}"),
            repo_id,
            key,
            lambda artifact_id: read_record_body(
                fetch_bytes(f"repos/{repo}/actions/artifacts/{artifact_id}/zip")
            ),
            workflow_path,
        )
    except Exception as exc:  # any lookup failure means the checks run, never a failed job
        cause = " ".join(str(exc).split()) or type(exc).__name__
        result["reason"] = f"lookup-error: {cause}"
        return result
    if found:
        result.update(reuse_url=found["run_url"], reuse_run_id=str(found["run_id"]), reason="found")
    elif skipped:
        result["reason"] = f"no-record ({len(skipped)} skipped: {', '.join(sorted(set(skipped)))})"
    return result


def _decide(
    family: assurance_scopes.Family, parts: Mapping[str, Any] | None, found: Mapping[str, str]
) -> tuple[dict[str, Any] | None, dict[str, str]]:
    """A family's matrix entry (None when reused) and its decision row, from its lookup.

    The entry carries the key parts, so the job that runs the family records exactly
    what was keyed here.
    """
    assert family.mechanism is not None  # callers skip stubs
    if found["reuse_url"]:
        decision = f"reused {found['reuse_url']}"
        return None, {"family": family.name, "decision": decision, "reason": found["reason"]}
    entry = {
        "family": family.name,
        "key": parts["key"] if parts else "",
        "budget": family.mechanism.budget_minutes,
        "parts": dict(parts) if parts else None,
    }
    return entry, {"family": family.name, "decision": "ran", "reason": found["reason"]}


def _stub_row(family: assurance_scopes.Family) -> dict[str, str]:
    return {"family": family.name, "decision": "stub", "reason": "stub"}


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"))


def plan(
    root: Path,
    environment: Mapping[str, str | None],
    repo: str,
    repo_id: int,
    *,
    fresh: bool,
    fetch: Fetch,
    fetch_bytes: FetchBytes,
    scopes_path: Path | None = None,
) -> dict[str, str]:
    """Decide suite reuse and the targeted matrix for one Spark Tests run; never raises."""

    def find(key: str, profile: str) -> dict[str, str]:
        return lookup(
            key, repo, repo_id, profile=profile, fresh=fresh, fetch=fetch, fetch_bytes=fetch_bytes
        )

    out = {
        "suite_key": "",
        "suite_name": "",
        "suite_parts": "",
        "reuse_url": "",
        "reuse_run_id": "",
    }
    decisions: list[dict[str, str]] = []
    matrix: list[dict[str, Any]] = []
    try:
        suite_parts = key_parts(root, SUITE, "continuous", environment)
        suite_key = suite_parts["key"]
    except Exception as exc:  # no key means a full run, never a failed job
        suite = {"reuse_url": "", "reuse_run_id": "", "reason": f"lookup-error: {exc}"}
    else:
        out.update(
            suite_key=suite_key,
            suite_name=f"{RECORD_PREFIX}{suite_key}",
            suite_parts=_json(suite_parts),
        )
        suite = find(suite_key, "continuous")
    try:
        module = scopes_module()
        families = module.load_scopes(scopes_path or module.SCOPES_PATH).families
    except Exception as exc:  # unreadable declarations: run everything we can't vouch for
        cause = " ".join(str(exc).split()) or type(exc).__name__
        suite = {"reuse_url": "", "reuse_run_id": "", "reason": f"lookup-error: {cause}"}
        families = ()
    out.update(suite)
    decisions.append(
        {
            "family": SUITE,
            "decision": "reused" if suite["reuse_url"] else "ran",
            "reason": suite["reason"],
        }
    )
    for family in families:
        if family.whole_tree and family.name == SUITE:
            continue
        if family.mechanism is None:
            decisions.append(_stub_row(family))
            continue
        if family.mechanism.runs_in is not None:
            continue
        try:
            parts = key_parts(root, family.name, "targeted", environment, declared=family)
        except Exception as exc:  # a family we can't key runs
            found = {"reuse_url": "", "reason": f"lookup-error: {exc}"}
            entry, row = _decide(family, None, found)
        else:
            entry, row = _decide(family, parts, find(parts["key"], "targeted"))
        if entry is not None:
            matrix.append(entry)
        decisions.append(row)
    out["targeted_matrix"] = _json(matrix)
    out["decisions"] = _json(decisions)
    return {k: " ".join(v.split()) for k, v in out.items()}


def assurance_plan(
    root: Path,
    environment: Mapping[str, str | None],
    repo: str,
    repo_id: int,
    *,
    profile: str,
    fresh: bool,
    fetch: Fetch,
    fetch_bytes: FetchBytes,
    scopes_path: Path | None = None,
    mutants: str = "curated",
) -> dict[str, str]:
    """Decide which families a milestone or campaign run runs.

    Every family with a mechanism takes part. A milestone run reuses a trusted milestone
    record unless ``fresh``; a campaign run hunts for new counterexamples and never
    reuses or records. A family that runs only here (``runs_in: assurance``, mutation
    scoring) takes part in milestone runs only, fanned out into one matrix entry per
    mutant; reuse is decided for the family as a whole. Raises when the declarations
    can't be read: the run can't decide what to check.

    With ``mutants="fresh"`` the run scores only the held-out mutants committed to a
    temporary branch (``tests/assurance/mutants/fresh/fresh.yaml``), one leg each: no
    other family runs, and nothing is looked up or recorded.
    """
    if profile not in ("milestone", "campaign"):
        raise ValueError(f"unknown assurance profile {profile!r}")
    if mutants not in ("curated", "fresh"):
        raise ValueError(f"unknown mutant set {mutants!r}")
    if mutants == "fresh":
        module = mutation_module()
        legs = module.plan_legs(library_path=module.mutant_library.FRESH_PATH, curated=False)
        matrix = [
            {"family": "mutation", "key": "", "parts": None, "fresh": True, **leg} for leg in legs
        ]
        decisions = [{"family": "mutation", "decision": "ran", "reason": "fresh mutants"}]
        return {"matrix": _json(matrix), "decisions": _json(decisions)}
    module = scopes_module()
    families = module.load_scopes(scopes_path or module.SCOPES_PATH).families
    matrix: list[dict[str, Any]] = []
    decisions: list[dict[str, str]] = []
    for family in families:
        if family.mechanism is None:
            decisions.append(_stub_row(family))
            continue
        fan_out = family.mechanism.runs_in == "assurance"
        if fan_out and profile == "campaign":
            decisions.append(
                {"family": family.name, "decision": "skipped", "reason": "milestone only"}
            )
            continue
        if profile == "campaign":
            matrix.append(
                {"family": family.name, "key": "", "budget": family.mechanism.budget_minutes}
            )
            decisions.append({"family": family.name, "decision": "ran", "reason": "campaign"})
            continue
        parts = key_parts(root, family.name, "milestone", environment, declared=family)
        found = lookup(
            parts["key"],
            repo,
            repo_id,
            profile="milestone",
            fresh=fresh,
            fetch=fetch,
            fetch_bytes=fetch_bytes,
        )
        entry, row = _decide(family, parts, found)
        if entry is not None and fan_out:
            legs = mutation_module().plan_legs(scopes_path=scopes_path)
            matrix.extend({**entry, **leg} for leg in legs)
        elif entry is not None:
            matrix.append(entry)
        decisions.append(row)
    return {"matrix": _json(matrix), "decisions": _json(decisions)}


def run_family(
    root: Path, name: str, scopes_path: Path | None = None, extra: list[str] | None = None
) -> int:
    """Run a declared family's command under ``uv run`` and return its exit status."""
    module = scopes_module()
    family = module.load_scopes(scopes_path or module.SCOPES_PATH).get(name)
    if family.mechanism is None:
        raise ValueError(f"family {name!r} is a stub: it has no mechanism to run")
    argv = ["uv", "run", *family.mechanism.command, *(extra or [])]
    return subprocess.run(argv, cwd=root).returncode


def _gh_fetch_bytes(endpoint: str) -> bytes:
    result = subprocess.run(["gh", "api", endpoint], capture_output=True)
    if result.returncode != 0:
        stderr = result.stderr.decode(errors="replace").strip()[:200]
        raise RuntimeError(f"gh api {endpoint.split('?')[0]}: {stderr}")
    return result.stdout


def _gh_fetch(endpoint: str) -> dict[str, Any]:
    return json.loads(_gh_fetch_bytes(endpoint))


def _repo_context() -> tuple[str, int]:
    """The repository name and id GitHub Actions sets for the run."""
    return os.environ.get("GITHUB_REPOSITORY", ""), int(os.environ.get("GITHUB_REPOSITORY_ID") or 0)


def _environment(args: argparse.Namespace, root: Path) -> dict[str, str | None]:
    return environment_from_lock(root, java=args.java, runner_image=args.runner_image)


def _key_lines(key: str) -> list[str]:
    return [f"key={key}", f"name={RECORD_PREFIX}{key}"]


def _extras(pairs: list[str]) -> dict[str, str]:
    extra: dict[str, str] = {}
    for pair in pairs:
        name, sep, value = pair.partition("=")
        if not sep or not name:
            raise ValueError(f"--extra takes NAME=VALUE, got {pair!r}")
        extra[name] = value
    return extra


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--root", type=Path, default=Path("."), help="checkout root")
    parser.add_argument("--scopes", type=Path, help="scope declarations (default: the repo's)")
    sub = parser.add_subparsers(dest="command", required=True)

    def env_flags(p: argparse.ArgumentParser) -> None:
        p.add_argument("--profile", required=True, choices=PROFILES)
        p.add_argument("--java", default="17", help="Java version the workflow sets up")
        p.add_argument("--runner-image", help="runner image (milestone records)")

    key = sub.add_parser("key", help="print a family's evidence key")
    key.add_argument("family")
    env_flags(key)
    find = sub.add_parser("lookup", help="find a trusted passing run")
    find.add_argument("key")
    find.add_argument("--profile", required=True, choices=PROFILES)
    find.add_argument("--fresh", action="store_true", help="skip the lookup; run the checks")
    rec = sub.add_parser("record", help="write a record body")
    rec.add_argument("out", type=Path)
    rec.add_argument("family")
    env_flags(rec)
    for flag in ("--run-url", "--sha", "--event"):
        rec.add_argument(flag, required=True)
    rec.add_argument("--extra", action="append", default=[], metavar="NAME=VALUE")
    rec.add_argument(
        "--parts", help="key parts a plan printed (JSON); recorded as given, not recomputed"
    )
    decide = sub.add_parser("plan", help="decide suite reuse and the targeted matrix")
    decide.add_argument("--java", default="17", help="Java version the workflow sets up")
    decide.add_argument("--fresh", action="store_true", help="skip lookups; run everything")
    assure = sub.add_parser("assurance-plan", help="decide what an assurance run runs")
    assure.add_argument("--profile", required=True, choices=("milestone", "campaign"))
    assure.add_argument("--java", default="17", help="Java version the workflow sets up")
    assure.add_argument("--runner-image", help="runner image (part of milestone keys)")
    assure.add_argument("--fresh", action="store_true", help="skip lookups; run everything")
    assure.add_argument(
        "--mutants",
        choices=("curated", "fresh"),
        default="curated",
        help="fresh: score only the held-out mutants on this branch",
    )
    run = sub.add_parser("run", help="run a declared family's command")
    run.add_argument("family")
    run.add_argument("extra", nargs=argparse.REMAINDER, help="arguments appended after --")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run one subcommand: key, lookup, record, plan, assurance-plan or run."""
    args = _parser().parse_args(argv)
    root: Path = args.root

    if args.command == "plan":
        try:
            environment = environment_from_lock(root, java=args.java)
        except Exception as exc:  # no environment identity: run everything
            print(f"reason=lookup-error: {' '.join(str(exc).split())}")
            print("targeted_matrix=[]")
            return 0
        decided = plan(
            root,
            environment,
            *_repo_context(),
            fresh=args.fresh,
            fetch=_gh_fetch,
            fetch_bytes=_gh_fetch_bytes,
            scopes_path=args.scopes,
        )
        for name, value in decided.items():
            print(f"{name}={value}")
        return 0

    if args.command == "run":
        extra = args.extra[1:] if args.extra[:1] == ["--"] else args.extra
        return run_family(root, args.family, args.scopes, extra)

    if args.command == "assurance-plan":
        decided = assurance_plan(
            root,
            environment_from_lock(root, java=args.java, runner_image=args.runner_image),
            *_repo_context(),
            profile=args.profile,
            fresh=args.fresh,
            fetch=_gh_fetch,
            fetch_bytes=_gh_fetch_bytes,
            scopes_path=args.scopes,
            mutants=args.mutants,
        )
        for name, value in decided.items():
            print(f"{name}={value}")
        return 0

    if args.command == "lookup":
        out = lookup(
            args.key,
            *_repo_context(),
            profile=args.profile,
            fresh=args.fresh,
            fetch=_gh_fetch,
            fetch_bytes=_gh_fetch_bytes,
        )
        for name, value in out.items():
            print(f"{name}={value}")
        return 0

    try:
        if args.command == "record" and args.parts:
            parts = parts_from_json(args.parts)
            if (parts["family"], parts["profile"]) != (args.family, args.profile):
                raise ValueError(
                    f"key parts are for {parts['family']}/{parts['profile']}, "
                    f"not {args.family}/{args.profile}"
                )
        else:
            parts = key_parts(
                root, args.family, args.profile, _environment(args, root), scopes_path=args.scopes
            )
        if args.command == "record":
            body = make_body(
                parts,
                run_url=args.run_url,
                sha=args.sha,
                event=args.event,
                extra=_extras(args.extra),
            )
            args.out.write_text(json.dumps(body, indent=2) + "\n")
    except Exception as exc:  # report and fail; callers treat a failure as "no key"
        print(f"evidence: {' '.join(str(exc).split())}", file=sys.stderr)
        return 1
    print("\n".join(_key_lines(parts["key"])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
