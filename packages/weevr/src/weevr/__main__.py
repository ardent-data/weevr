"""Command-line entry point: ``python -m weevr run <ref>``.

Runs a config from a scheduled job, a Spark job definition or a CI step, and
exits with a code an orchestrator can branch on:

====  =====================================================================
Code  Meaning
====  =====================================================================
0     Success (and ``partial`` with ``--allow-partial``).
1     Failure: a thread, weave or loom failed, or an unexpected error.
2     Usage error: bad arguments, or a ``--params`` value that isn't a JSON
      object.
3     Partial: some threads failed, others succeeded.
4     Config error: the project or config failed to load or validate. The
      diagnostics are printed to stderr with their codes.
====  =====================================================================

Unless the config turns them off (``telemetry.defaults: false``), the run
reports to the default sinks of a headless run (:mod:`weevr.telemetry.defaults`):
a short plain opening line naming the run, then one JSON line per record, on
standard output while it runs, and its run files, history row and check results
in the project's Run Store when one resolves.
The defaults don't wait on the config: a config that fails to load still
streams its failure and, in the Run Store, leaves a failed run's files and
row. The one-line status is printed after the run's
sinks have closed, so it is always the last line on standard output (and, for
a run that did not succeed, on standard error).

A Spark job definition's main file can call :func:`main` directly::

    import sys
    from weevr.__main__ import main

    sys.exit(main(sys.argv[1:]))

The engine wheel declares no console script: the ``weevr`` command belongs to
weevr-cli.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, NoReturn

from weevr.config.manifest import param_manifest
from weevr.context import Context
from weevr.errors import ConfigError

EXIT_SUCCESS = 0
"""The run succeeded."""
EXIT_FAILURE = 1
"""The run failed, or an unexpected error stopped it."""
EXIT_USAGE = 2
"""The arguments were invalid."""
EXIT_PARTIAL = 3
"""Some threads failed and others succeeded."""
EXIT_CONFIG_ERROR = 4
"""The project or config failed to load or validate."""

_MODES = ("execute", "validate", "plan", "preview")


class _UsageError(Exception):
    """An argument problem argparse can't see (for example a bad ``--params`` value)."""


class _Parser(argparse.ArgumentParser):
    """An argument parser that raises instead of exiting, so :func:`main` returns codes."""

    def error(self, message: str) -> NoReturn:
        """Raise the argument problem for :func:`main` to report."""
        raise _UsageError(message)


def _build_parser() -> _Parser:
    parser = _Parser(prog="python -m weevr", description="Run a weevr config.")
    commands = parser.add_subparsers(dest="command", required=True, parser_class=_Parser)
    run = commands.add_parser("run", help="Run a thread, weave or loom.")
    run.add_argument("ref", help="The config file, relative to the project root.")
    run.add_argument(
        "--project",
        required=True,
        help="Project path, or project name with --workspace and --lakehouse.",
    )
    run.add_argument("--workspace", help="Fabric workspace ID of the project's lakehouse.")
    run.add_argument("--lakehouse", help="Fabric lakehouse ID holding the project.")
    run.add_argument(
        "--params", help="Params as a JSON object, or @path to a JSON file holding one."
    )
    run.add_argument("--mode", choices=_MODES, default="execute", help="Run mode.")
    run.add_argument("--correlation-id", help="Id of the run that started this one.")
    selection = run.add_mutually_exclusive_group()
    selection.add_argument("--tags", action="append", help="Run only threads with these tags.")
    selection.add_argument("--threads", action="append", help="Run only these threads.")
    run.add_argument(
        "--allow-partial",
        action="store_true",
        help="Exit 0 when the run is partial (some threads failed).",
    )
    run.add_argument(
        "--list-params",
        action="store_true",
        help="Print the params the config takes as JSON, and exit without running.",
    )
    orphans = run.add_mutually_exclusive_group()
    orphans.add_argument(
        "--orphan-warps",
        dest="orphan_warps",
        action="store_const",
        const=True,
        default=None,
        help="Validate: check for unused warp files even on a remote project.",
    )
    orphans.add_argument(
        "--no-orphan-warps",
        dest="orphan_warps",
        action="store_const",
        const=False,
        help="Validate: skip the unused-warp check.",
    )
    return parser


def _split(values: list[str] | None) -> list[str] | None:
    """Flatten repeated, comma-separated values; ``None`` when none were given."""
    if not values:
        return None
    return [item.strip() for value in values for item in value.split(",") if item.strip()]


def _parse_params(raw: str | None) -> dict[str, Any] | None:
    """Read ``--params``: inline JSON, or ``@file``; it must be a JSON object."""
    if raw is None:
        return None
    if raw.startswith("@"):
        try:
            raw = Path(raw[1:]).read_text(encoding="utf-8")
        except OSError as exc:
            raise _UsageError(f"--params: can't read {raw[1:]}: {exc}") from exc
    try:
        params = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise _UsageError(f"--params is not valid JSON: {exc}") from exc
    if not isinstance(params, dict):
        raise _UsageError("--params must be a JSON object")
    return params


def _spark_session() -> Any:
    """The active SparkSession, created if needed."""
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def _join(root: Any, ref: str) -> Any:
    """The config at ``ref`` under the Context's project root."""
    return root.join(ref)


def _exit_code(status: str, mode: str, allow_partial: bool) -> int:
    if status == "success":
        return EXIT_SUCCESS
    if status == "partial":
        return EXIT_SUCCESS if allow_partial else EXIT_PARTIAL
    return EXIT_CONFIG_ERROR if mode == "validate" else EXIT_FAILURE


def _print_diagnostics(diagnostics: Sequence[Any]) -> None:
    for diag in diagnostics:
        if getattr(diag, "is_error", True):
            print(f"error: {diag}", file=sys.stderr)


def _status_line(result: Any) -> str:
    line = (
        f"weevr: {result.status} {result.config_type}:{result.config_name} "
        f"in {result.duration_ms / 1000:.1f}s"
    )
    if result.correlation_id:
        line += f" (correlation id {result.correlation_id})"
    return line


def main(argv: Sequence[str] | None = None) -> int:
    """Run ``python -m weevr`` with ``argv`` and return the exit code.

    Args:
        argv: The arguments after the program name; ``sys.argv[1:]`` when
            omitted.

    Returns:
        The exit code (see the module docstring).
    """
    try:
        args = _build_parser().parse_args(list(sys.argv[1:] if argv is None else argv))
        params = _parse_params(args.params)
    except _UsageError as exc:
        print(f"python -m weevr: error: {exc}", file=sys.stderr)
        return EXIT_USAGE

    try:
        try:
            context = Context(
                _spark_session(),
                args.project,
                params=params,
                workspace=args.workspace,
                lakehouse=args.lakehouse,
            )
        except (TypeError, ValueError) as exc:
            # Argument problems surface while the Context is built; the same
            # exceptions raised by a run are run failures.
            print(f"python -m weevr: error: {exc}", file=sys.stderr)
            return EXIT_USAGE
        if args.list_params:
            manifest = param_manifest(
                _join(context.project_root, args.ref), project_root=context.project_root
            )
            print(json.dumps(dataclasses.asdict(manifest), default=str, indent=2))
            return EXIT_SUCCESS
        result = context.run(
            args.ref,
            mode=args.mode,
            tags=_split(args.tags),
            threads=_split(args.threads),
            orphan_warps=args.orphan_warps,
            correlation_id=args.correlation_id,
        )
    except ConfigError as exc:
        _print_diagnostics(exc.diagnostics or [exc])
        return EXIT_CONFIG_ERROR
    except Exception as exc:  # report every other failure as a failed run
        print(f"python -m weevr: run failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_FAILURE

    # Context.run has closed the run's sinks: nothing they write follows this line.
    status_line = _status_line(result)
    print(status_line)
    if result.status != "success":
        # Last on stderr too: Fabric's job error message quotes the last stderr line.
        _print_diagnostics(result.diagnostics)
        print(status_line, file=sys.stderr)
    return _exit_code(result.status, args.mode, args.allow_partial)


if __name__ == "__main__":
    sys.exit(main())
