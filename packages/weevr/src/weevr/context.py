"""Context class — the user-facing entry point for weevr."""

from __future__ import annotations

import importlib.metadata
import logging
import os
import time
import warnings
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

from pyspark.sql import SparkSession

from weevr.config.collect import diagnostics_of
from weevr.config.connection_bindings import with_seed
from weevr.config.connection_references import session_dependent_diagnostics
from weevr.config.connection_registry import ConnectionRegistry, SessionSeed
from weevr.config.document import ResolvedDocument, ScopeRegistries, registry_as_dict
from weevr.config.loader import collect_resolved_config, load_resolved_config
from weevr.config.manifest import param_manifest
from weevr.config.manifest_types import ParamManifest
from weevr.config.param_provenance import RegistryDeclaration
from weevr.config.parser import TYPED_EXTENSIONS, declared_kind
from weevr.config.paths import resolve_fuse_path
from weevr.config.remote import RemoteSource
from weevr.config.root import PROJECT_FILE, project_root_not_found, read_project
from weevr.config.run_store import RunStoreLocation, resolve_run_store
from weevr.config.scoping import resolve_project_connections
from weevr.config.sources import ConfigSource, LocalSource, UriSource
from weevr.config.validation import (
    in_thread,
    partition_diagnostics,
    rename_column_set_diagnostics,
    render_diagnostics,
)
from weevr.delta import delta_table_exists, is_table_alias, probe_delta_table_exists
from weevr.diagnostics import Diagnostic, Severity, diagnostic
from weevr.diagnostics.positions import json_pointer
from weevr.engine.environment import RunEnvironmentRecorder
from weevr.engine.executor import (
    RunObservation,
    execute_thread,
    resolve_target_path,
    resolve_with_block,
)
from weevr.engine.lookups import resolve_lookup_frames
from weevr.engine.planner import (
    build_plan,
    build_producer_map,
    find_in_run_producers,
    resolve_lookup_names,
)
from weevr.engine.project_usage import (
    used_project_registries,
    without_unused_project_column_sets,
)
from weevr.engine.result import LoomResult, ThreadResult, WeaveResult
from weevr.engine.runner import execute_loom, execute_weave, failed_thread_node
from weevr.engine.target_identity import resolve_target_identity, run_target_identities
from weevr.errors import (
    ConfigError,
    ConfigLocationError,
    DataValidationError,
    ExecutionError,
    failure_diagnostics,
    failure_reason,
)
from weevr.model.connection import OneLakeConnection
from weevr.model.execution import LogLevel, resolve_effective_execution
from weevr.model.lookup import Lookup
from weevr.model.loom import Loom
from weevr.model.project import Project, RunStore
from weevr.model.source import Source
from weevr.model.telemetry import SinkDeclaration, TelemetryConfig, resolve_effective_telemetry
from weevr.model.thread import Thread
from weevr.model.weave import ConditionSpec, Weave
from weevr.operations.drift import DriftBaseline
from weevr.operations.quarantine import QuarantineStore
from weevr.operations.table_storage import TableLayout, check_storage
from weevr.result import (
    ExecutionMode,
    LoadedConfig,
    PreviewThreadMetadata,
    RunResult,
    with_derived_load_warnings,
)
from weevr.telemetry import defaults as default_sinks
from weevr.telemetry.attributes import apply_document_rules
from weevr.telemetry.context import Attribution, attribution_scope, install_attribution_filter
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.environment import RunEnvironment
from weevr.telemetry.provenance import with_provenance
from weevr.telemetry.redaction import Redactor, redaction_for_run
from weevr.telemetry.run_lifecycle import TelemetryRun, open_run
from weevr.telemetry.sink import TelemetrySink, identity_attributes, sink_threshold
from weevr.telemetry.sinks import (
    FileSink,
    SinkBuilder,
    build_declared_sinks,
    declared_path,
    declared_table,
)
from weevr.telemetry.sinks.delta import DeltaSink
from weevr.telemetry.sinks.eventhouse import build_eventhouse_sink
from weevr.telemetry.sinks.log4j import Log4jSink, sink_fallback
from weevr.telemetry.sinks.otlp import build_otlp_sink
from weevr.telemetry.sinks.remote_files import run_files_target
from weevr.telemetry.sinks.run_store import RunStoreSink, foreign_project_ids
from weevr.telemetry.span import InstrumentationScope, Resource, generate_trace_id
from weevr.telemetry.summary import RunSummary
from weevr.telemetry.tree import LoomNode, RunTelemetry, ThreadNode, WeaveNode

logger = logging.getLogger(__name__)

_PREVIEW_KEEPS = frozenset({"E137", "E139", "E140", "E141"})
"""Codes a preview reports as they are, not as a failed preview: the run would stop on them."""

_DEFAULT_LAKEHOUSE_FILES = "/lakehouse/default/Files/"
"""Where Tier 1 looks for a project named without a path."""

# Location errors a source probe leaves to other checks: an undefined name and a
# name/GUID mix are the load's (R201, R207); an unseeded default is reported as R205.
_REPORTED_ELSEWHERE = frozenset({"R201", "R203", "R207"})


class Context:
    """Entry point for all weevr operations.

    Wraps a SparkSession with a project reference, resolved parameters,
    and execution configuration. Provides ``run()`` for execution and
    ``load()`` for model inspection.

    Args:
        spark: Active SparkSession (required).
        project: Project identifier. Accepts four forms:

            - **A config source** (e.g. ``InMemorySource(parts)``): the
              project root as given. ``workspace`` and ``lakehouse`` must not
              be passed with it.

            - **Direct path** (e.g., ``"/path/to/sales"``): an absolute path,
              or a relative path to an existing directory, used as-is.
            - **Qualified** (with *workspace* and *lakehouse*): resolved via
              OneLake ABFS path to ``Files/<name>.weevr/``.
            - **Simple name** (e.g., ``"my_project"``): resolved via the
              default lakehouse at ``/lakehouse/default/Files/<name>.weevr/``.

            Whichever form resolves it, the project directory must hold a
            ``weevr.yaml`` (``kind: project``); the ``.weevr`` folder suffix
            is only the naming convention of the name forms. Without one,
            construction fails with ``C209``, listing the location probed.
        params: Runtime parameter overrides. They are the run root of every
            config this Context loads, and each load judges them on its own:
            a param the loaded config neither declares nor references warns
            ``P121``. Shared environment params therefore warn when a config
            doesn't use them.
        log_level: Deprecated: set ``telemetry.level`` in the config, or the
            ``WEEVR_LOG_LEVEL`` environment variable, instead. The console
            (notebook cell) log level — ``"minimal"``, ``"standard"``,
            ``"verbose"`` or ``"debug"``; passing it warns with a
            ``DeprecationWarning``. The level a run uses is the first of this
            argument, ``WEEVR_LOG_LEVEL``, the loaded config's effective
            ``telemetry.level``, and ``"standard"`` (see :attr:`log_level`).
        workspace: Fabric workspace ID for cross-lakehouse resolution.
        lakehouse: Fabric lakehouse ID for cross-lakehouse resolution.
        run_store: Run Store settings that replace the ``run_store`` block of
            ``weevr.yaml`` whole (see :attr:`run_store`).
        strict_params: Overrides every document's ``strict_params:`` for each
            config this Context loads. ``True`` fails the load on a
            ``${param.x}`` no declaration in its chain covers (``P120``) and
            on a param in ``params`` nothing declares or references
            (``P121``); ``False`` keeps both warnings even where a document
            sets ``strict_params: true``. ``None`` (the default) leaves each
            document's setting, most specific wins, absent is lenient. Under
            strict params, pass only the params each run needs, or declare
            the shared ones: a declared param counts as used.
        sinks: Telemetry sinks (:class:`~weevr.telemetry.sink.TelemetrySink`)
            that receive each run's records as it runs, in every mode: the
            sink is opened with the run's identity, sent every record at or
            above its level in execution order, and closed with the run's
            summary — also when the run raises. A sink that raises never
            fails the run: it is logged, counted in
            ``RunSummary.sink_errors`` and reported as ``E120``. The run
            opens when it starts, so a config whose file can't be
            identified as a thread, weave or loom opens none. A scope whose
            ``telemetry.spans`` is off still streams its node and action
            records; only its spans are not collected. These sinks are
            added to the ones the config declares in ``telemetry.sinks``
            and to the invocation's default sinks
            (:mod:`weevr.telemetry.defaults`: in a notebook ``cell``,
            ``log4j`` and ``run_store``, otherwise ``stdout`` and
            ``run_store``), and receive each record before them. A sink
            named like a default replaces that default; the config's
            ``telemetry.defaults: false`` turns the defaults off. weevr
            configures no logging handler: its output goes through sinks.
    """

    def __init__(
        self,
        spark: SparkSession,
        project: str | Path | ConfigSource,
        *,
        params: dict[str, Any] | None = None,
        log_level: str | None = None,
        workspace: str | None = None,
        lakehouse: str | None = None,
        run_store: RunStore | None = None,
        strict_params: bool | None = None,
        sinks: Sequence[TelemetrySink] | None = None,
    ) -> None:
        """Initialize a Context with a SparkSession and project reference."""
        if not isinstance(spark, SparkSession):
            raise TypeError(f"'spark' must be a SparkSession, got {type(spark).__name__}")
        if run_store is not None and not isinstance(run_store, RunStore):
            raise TypeError(f"'run_store' must be a RunStore, got {type(run_store).__name__}")
        self._sinks: tuple[TelemetrySink, ...] = tuple(sinks or ())
        for sink in self._sinks:
            if not isinstance(sink, TelemetrySink):
                raise TypeError(
                    f"'sinks' must hold TelemetrySink objects, got {type(sink).__name__}"
                )
            sink_threshold(sink.level)

        # The argument, then WEEVR_LOG_LEVEL, override the config's
        # telemetry.level. Without either, STANDARD applies provisionally and
        # the effective config level takes over at run()/load().
        if log_level is not None:
            warnings.warn(
                "Context(log_level=...) is deprecated and will be removed in weevr 3.0; "
                "set telemetry.level in the config or the WEEVR_LOG_LEVEL environment "
                "variable instead",
                DeprecationWarning,
                stacklevel=2,
            )
        self._level_override = _level_override(log_level)
        resolved_level = self._level_override or LogLevel.STANDARD

        self._spark = spark
        self._params = params
        self._strict_params = strict_params
        self._log_level = resolved_level
        self._project_root, self._project = self._resolve_project_path(
            project, workspace, lakehouse
        )
        self._run_store_override = run_store
        self._store_schemas: dict[str, bool] = {}
        self._connections: dict[str, OneLakeConnection] | None = None
        self._seed_arguments = (workspace, lakehouse)
        self._seed: SessionSeed | None = None
        self._seed_read = False

    def _resolve_project_path(
        self,
        project: str | Path | ConfigSource,
        workspace: str | None,
        lakehouse: str | None,
    ) -> tuple[ConfigSource, Project]:
        """Resolve the project directory and load its ``weevr.yaml``.

        The directory comes from three tiers: a direct path (absolute, or an
        existing relative directory), then the OneLake path when
        ``workspace`` and ``lakehouse`` are given, then the default
        lakehouse. Whichever tier resolves it, the directory must hold a
        ``weevr.yaml``.

        Args:
            project: Project name or direct path.
            workspace: Optional Fabric workspace ID.
            lakehouse: Optional Fabric lakehouse ID.

        Returns:
            The project root and its project document. Tier 1 and Tier 3
            give a :class:`LocalSource`; Tier 2 a
            :class:`RemoteSource` bound to ``self._spark``.

        Raises:
            ConfigError: No ``weevr.yaml`` at the resolved directory (C209,
                listing what was probed), or it fails to load.
        """
        root, missing_hint = self._project_directory(project, workspace, lakehouse)
        loaded = read_project(root)
        if loaded is None:
            raise project_root_not_found([root.join(PROJECT_FILE)], hint=missing_hint)
        return root, loaded

    def _project_directory(
        self,
        project: str | Path | ConfigSource,
        workspace: str | None,
        lakehouse: str | None,
    ) -> tuple[ConfigSource, str | None]:
        """The project directory named by ``project``, before ``weevr.yaml`` is probed.

        Returns:
            The directory, and the hint for a missing ``weevr.yaml`` there —
            set only when the default-lakehouse tier produced the directory.

        Raises:
            TypeError: ``project`` is a source and ``workspace`` or
                ``lakehouse`` is given too.
        """
        if isinstance(project, ConfigSource):
            if workspace is not None or lakehouse is not None:
                raise TypeError(
                    "Pass either a config source or workspace and lakehouse, not both: "
                    "a config source is the project root as given"
                )
            return project, None
        project_str = str(project)

        # Tier 3: Direct path — absolute, or an existing relative directory when no
        # OneLake location is named (a local folder must not shadow tier 2)
        direct = os.path.isabs(project_str) or (
            workspace is None and lakehouse is None and os.path.isdir(project_str)
        )
        if direct:
            return LocalSource(Path(project_str)), None

        # Normalize: strip .weevr suffix if already present so Tier 1/2
        # don't produce a double extension (e.g. "my_project.weevr.weevr").
        base_name = project_str.removesuffix(".weevr")

        # Tier 2: OneLake qualified — workspace + lakehouse provided
        if workspace and lakehouse:
            uri = (
                f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com"
                f"/{lakehouse}/Files/{base_name}.weevr"
            )
            return RemoteSource(uri, self._spark), None

        # Tier 1: Default lakehouse
        return (
            LocalSource(Path(f"{_DEFAULT_LAKEHOUSE_FILES}{base_name}.weevr")),
            "Add a weevr.yaml to that default lakehouse folder, or pass workspace "
            "and lakehouse, or a direct project path.",
        )

    @property
    def spark(self) -> SparkSession:
        """The underlying SparkSession."""
        return self._spark

    @property
    def params(self) -> dict[str, Any] | None:
        """Runtime parameter overrides."""
        return self._params

    @property
    def log_level(self) -> LogLevel:
        """The console (notebook cell) log level of the config this Context resolved last.

        The first of ``Context(log_level=...)``, the ``WEEVR_LOG_LEVEL``
        environment variable, the last loaded config's effective
        ``telemetry.level``, and ``standard``. It reports, and configures
        nothing: each run's ``cell`` sink takes its level from that run's
        config when the run opens it, so runs of different configs on one
        Context never share a level.
        """
        return self._log_level

    @property
    def project_root(self) -> ConfigSource:
        """Resolved project root as a :class:`ConfigSource`.

        Returns a :class:`LocalSource` when the project is on the
        local filesystem (Tier 1 default lakehouse or Tier 3 direct path)
        and a :class:`RemoteSource` when the project is qualified
        by ``workspace`` and ``lakehouse`` (Tier 2 OneLake).
        """
        return self._project_root

    @property
    def project(self) -> Project:
        """The project document (``weevr.yaml``) at the project root."""
        return self._project

    @property
    def run_store(self) -> RunStoreLocation | None:
        """Where this project's run outputs live, or ``None`` when nowhere.

        Resolved on each access by
        :func:`weevr.config.run_store.resolve_run_store` from the project
        root and ``weevr.yaml``'s ``run_store`` block, which the
        ``run_store`` argument replaces whole. ``run_store.connection`` is
        looked up by name in the top-level connections of the config this
        Context loaded last, then in ``weevr.yaml``'s ``connections``,
        resolved with this Context's params (over the project's defaults)
        and Fabric context. A name neither declares raises
        :class:`~weevr.errors.ConfigLocationError` (``R201``). ``None`` means
        the root implies no store and no connection names one; persistence is
        then skipped, and a thread with rows to quarantine fails (``E134``).
        Tables take the schema form unless the store's lakehouse
        has no schemas, which this Context asks per store base until it gets
        an answer (:meth:`_store_has_schemas`); a lakehouse without schemas
        gets the prefix form.
        """
        registry = self._registry(self._run_store_connections())
        store = resolve_run_store(
            self._project, self._project_root, self._run_store_override, registry=registry
        )
        if store is None or self._store_has_schemas(store.base):
            return store
        return resolve_run_store(
            self._project,
            self._project_root,
            self._run_store_override,
            registry=registry,
            schema_enabled=False,
        )

    def _store_has_schemas(self, base: str) -> bool:
        """Whether the Run Store at ``base`` takes the schema form.

        The lakehouse's answer is kept per base once known. A local store, or
        a lakehouse whose form can't be told
        (:func:`~weevr.config.fabric.lakehouse_has_schemas` gives ``None``),
        takes the schema form, logged at DEBUG, and is asked again next time.
        """
        if base not in self._store_schemas:
            from weevr.config.fabric import lakehouse_has_schemas

            found = lakehouse_has_schemas(self._spark, base)
            if found is None:
                logger.debug("Run Store at '%s': schema form assumed", base)
                return True
            self._store_schemas[base] = found
        return self._store_schemas[base]

    def _quarantine_store(self, correlation_id: str | None) -> QuarantineStore:
        """Where a run keeps rejected rows, or why it can't.

        A store that is missing or can't be resolved fails only a thread that
        has rows to keep, so it is handed over instead of raised.
        """
        missing = self._why_no_run_store()
        try:
            location = self.run_store
        except Exception as exc:
            location, missing = None, f"its Run Store can't be resolved ({failure_reason(exc)})"
        return QuarantineStore(
            location, correlation_id, missing=missing if location is None else None
        )

    def _why_no_run_store(self) -> str:
        """Why :attr:`run_store` is ``None``, for a message."""
        root = self._project_root
        if isinstance(root, UriSource):
            return f"the project's root '{root.uri}' implies no Run Store"
        return "the project is held in memory, so it has no Run Store"

    def _run_store_connections(self) -> dict[str, OneLakeConnection] | None:
        """The connections ``run_store.connection`` is looked up in, nearest first by name.

        The project's connection of that name is resolved only when the
        loaded config doesn't declare it; the project's others are not
        resolved at all.
        """
        loaded = dict(self._connections or {})
        settings = self._run_store_override or self._project.run_store
        name = settings.connection if settings is not None else None
        if name is None or name in loaded:
            return loaded or None
        from weevr.config.fabric import build_fabric_context

        project = resolve_project_connections(
            self._project,
            str(self._project_root.join(PROJECT_FILE)),
            runtime_params=self._params,
            fabric_context=build_fabric_context(self._spark),
            strict_params=self._strict_params,
            names={name},
        )
        return {**(project or {}), **loaded} or None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def load(self, path: str | Path) -> LoadedConfig:
        """Load and validate a config file, returning a model wrapper.

        Parses, resolves, and hydrates the config at *path* (relative to
        the project root) without executing anything. The returned
        :class:`LoadedConfig` exposes the underlying model and, for
        weave/loom configs, a lazily-built execution plan.

        Args:
            path: Path to a config file, relative to the project root.

        Returns:
            A :class:`LoadedConfig` wrapping the hydrated model.
        """
        loaded = self._load(path)
        self._apply_effective_log_level(loaded)
        return loaded

    def _apply_effective_log_level(self, loaded: LoadedConfig) -> None:
        """Record the loaded config's effective ``telemetry.level`` as :attr:`log_level`.

        Nothing else reads it: a run's cell sink takes its level from that
        run's own config (:meth:`_join_declared_sinks`). No-op when
        ``Context(log_level=...)`` or ``WEEVR_LOG_LEVEL`` is in force. The
        level is the loaded config's own ``telemetry:`` block over the
        project's, for a thread, weave or loom alike.
        """
        if self._level_override is not None:
            return
        effective = loaded.document.telemetry.level
        self._log_level = effective

    def run(
        self,
        path: str | Path,
        *,
        mode: str = "execute",
        tags: list[str] | None = None,
        threads: list[str] | None = None,
        sample_rows: int = 100,
        orphan_warps: bool | None = None,
        correlation_id: str | None = None,
    ) -> RunResult:
        """Run a config file in the specified mode.

        Args:
            path: Path to a config file, relative to the project root.
            mode: Execution mode — ``"execute"`` (default), ``"validate"``,
                ``"plan"``, or ``"preview"``.
            tags: Run only threads matching any of these tags.
            threads: Run only threads with these names.
            sample_rows: Maximum rows for preview mode (default 100).
            orphan_warps: Validate mode only: whether to warn (``C315``) about
                ``.warp`` files no thread in the project uses. The check reads
                every config document in the project. ``None`` (default) runs
                it for local and in-memory projects and skips it for remote
                ones, where each read is a network call; ``True`` runs it on
                any project; ``False`` never runs it.
            correlation_id: An id from whatever started this run (a Fabric job
                instance, an Airflow run id), recorded on
                ``RunResult.correlation_id`` and as the ``weevr.correlation_id``
                attribute of the run's root span, so the two runs can be
                joined. Applies in every mode.

        Returns:
            A :class:`RunResult` describing the outcome. In ``"validate"``
            mode, every config problem — load, plan and source existence — is
            in ``RunResult.diagnostics`` and nothing is raised for them, and
            ``RunResult.param_manifest`` lists the params the config takes,
            even when the load fails.

        Raises:
            TypeError: If *correlation_id* is given and is not a string.
            ValueError: If *mode* is invalid or both *tags* and *threads*
                are provided.
            ConfigError: In ``"execute"``, ``"plan"`` and ``"preview"`` modes,
                when the config has problems; ``.diagnostics`` lists them all.
        """
        try:
            resolved_mode = ExecutionMode(mode)
        except ValueError:
            valid = ", ".join(f"'{m.value}'" for m in ExecutionMode)
            raise ValueError(f"Invalid mode '{mode}'. Must be one of: {valid}") from None

        if tags is not None and threads is not None:
            raise ValueError("'tags' and 'threads' are mutually exclusive")
        if correlation_id is not None and not isinstance(correlation_id, str):
            raise TypeError(
                f"'correlation_id' must be a string, got {type(correlation_id).__name__}"
            )

        # Install before the run opens: run_started is mirrored before any scope is set, and
        # a run with no telemetry run sets no run scope, so records logged before its first
        # node would otherwise go unstamped.
        install_attribution_filter()
        environment = RunEnvironmentRecorder(self._spark)
        telemetry_run = self._open_run(path, resolved_mode, correlation_id)
        if telemetry_run is None:
            return self._run_mode(
                path,
                resolved_mode,
                tags,
                threads,
                sample_rows,
                orphan_warps,
                correlation_id,
                environment=environment,
            )
        result: RunResult | None = None
        error: Exception | None = None
        info = telemetry_run.info
        try:
            with attribution_scope(Attribution(run_id=info.run_id, trace_id=info.trace_id)):
                result = self._run_mode(
                    path,
                    resolved_mode,
                    tags,
                    threads,
                    sample_rows,
                    orphan_warps,
                    correlation_id,
                    dispatch=telemetry_run.dispatch,
                    environment=environment,
                )
            return result
        except Exception as exc:
            error = exc
            raise
        finally:
            self._join_unloaded_sinks(telemetry_run.dispatch, result)
            telemetry_run.close(result, error, environment.finish())

    def _run_mode(
        self,
        path: str | Path,
        resolved_mode: ExecutionMode,
        tags: list[str] | None,
        threads: list[str] | None,
        sample_rows: int,
        orphan_warps: bool | None,
        correlation_id: str | None,
        *,
        environment: RunEnvironmentRecorder,
        dispatch: SinkDispatcher | None = None,
    ) -> RunResult:
        """Run a config in a checked mode; the body of :meth:`run`."""
        start_ns = time.monotonic_ns()
        if resolved_mode is ExecutionMode.VALIDATE:
            result = self._with_project(
                self._validate(path, orphan_warps, environment, dispatch), correlation_id
            )
            result.param_manifest = self._param_manifest(path)
            result.duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
            return result

        try:
            loaded = self._load(path)
            self._check_standalone_column_sets(loaded, path)
        except ConfigError as exc:
            # Report the plan problems of the files that did load with the
            # load problems, so one failed run lists everything to fix.
            exc.diagnostics = [*exc.diagnostics, *self._plan_problems(path)]
            raise

        # Single application point for the effective YAML log level —
        # before mode dispatch, so all four modes behave identically.
        self._apply_effective_log_level(loaded)
        dispatch, sink_warnings = self._join_declared_sinks(loaded, dispatch)
        run_warnings = [*self._use_redaction(loaded, dispatch), *sink_warnings]
        self._start_run(loaded, environment, dispatch)
        if dispatch is not None:
            dispatch.set_document(loaded.document)

        try:
            if resolved_mode is ExecutionMode.EXECUTE:
                result = self._run_execute(
                    loaded,
                    tags=tags,
                    thread_names=threads,
                    correlation_id=correlation_id,
                    dispatch=dispatch,
                    environment=environment,
                )
            elif resolved_mode is ExecutionMode.PLAN:
                result = self._run_plan(loaded, tags=tags, thread_names=threads)
            else:
                result = self._run_preview(
                    loaded, tags=tags, thread_names=threads, sample_rows=sample_rows
                )
        except (ExecutionError, DataValidationError) as exc:
            duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
            failed = RunResult(
                status="failure",
                mode=resolved_mode,
                config_type=loaded.config_type,
                config_name=loaded.config_name,
                duration_ms=duration_ms,
                diagnostics=loaded.diagnostics,
                # A run that aborts here (a weave or loom abort, or a
                # plan or preview failure) has no tree, so the failure's
                # diagnostics are run-level ones on the result.
                run_diagnostics=failure_diagnostics(exc),
            )
            _add_run_warnings(failed, run_warnings)
            return self._with_project(failed, correlation_id, loaded, environment)

        _add_run_warnings(result, run_warnings)

        result.duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
        return self._with_project(result, correlation_id, loaded, environment)

    def _orphan_warps(self, orphan_warps: bool | None) -> tuple[list[Diagnostic], list[Diagnostic]]:
        """The validate run's unused-warp check.

        Returns:
            A ``C315`` warning per unused ``.warp`` file, and the run-level
            ``E116`` warning when the check was skipped for a remote project.
        """
        from weevr.config.warp import find_orphan_warps

        root = self._project_root
        if orphan_warps is False:
            return [], []
        if orphan_warps is None and root.kind == "remote":
            skipped = diagnostic(
                "E116",
                "Orphan warp check skipped for a remote project (one read per config "
                "file); pass orphan_warps=True to run it",
                origin=__name__,
            )
            return [], [skipped]
        unused: list[Diagnostic] = []
        for rel in find_orphan_warps(root):
            message = f"Warp file '{rel}' is not used by any thread in the project"
            unused.append(
                diagnostic(
                    "C315",
                    message,
                    file=str(root.join(rel)),
                    hint="Name it from a thread's target.warp, rename it after a target, or "
                    "delete it. A target named with ${...} can't be matched by this check.",
                    origin=__name__,
                )
            )
        return unused, []

    def _execute_result(
        self,
        engine_result: ThreadResult | WeaveResult | LoomResult,
        loaded: LoadedConfig,
        correlation_id: str | None,
        run_diagnostics: list[Diagnostic],
        environment: RunEnvironmentRecorder,
    ) -> RunResult:
        """Wrap an engine result as the execute run's result.

        Run-level diagnostics go on the tree's root. A run whose effective
        ``telemetry.spans`` is off has no tree, so they go on the result.
        The run's environment is finished here, as the engine is done.
        """
        root = engine_result.telemetry if loaded.document.telemetry.spans else None
        telemetry = self._run_telemetry(
            root, correlation_id, run_diagnostics, loaded, environment.finish()
        )
        return RunResult(
            status=engine_result.status,  # type: ignore[arg-type]
            mode=ExecutionMode.EXECUTE,
            config_type=loaded.config_type,
            config_name=loaded.config_name,
            detail=engine_result,
            telemetry=telemetry,
            diagnostics=loaded.diagnostics,
            run_diagnostics=run_diagnostics if telemetry is None else (),
        )

    def _run_telemetry(
        self,
        root: LoomNode | WeaveNode | ThreadNode | None,
        correlation_id: str | None,
        diagnostics: list[Diagnostic],
        loaded: LoadedConfig,
        environment: RunEnvironment,
    ) -> RunTelemetry | None:
        """Wrap the outermost telemetry node of an execute run as its ``RunTelemetry``.

        The load's provenance is recorded on the tree here: the root's param
        provenance and every node's registry tiers
        (:func:`weevr.telemetry.provenance.with_provenance`). So is the run's
        environment, typed and as the OTel ``Resource`` with the project, the
        engine and the config version. The tree is then redacted and capped
        (:func:`weevr.telemetry.attributes.apply_document_rules`), so every
        serialized form of it holds no known secret.

        Args:
            root: The outermost node, or ``None`` when the run recorded none.
            correlation_id: The id the caller passed to ``Context.run``.
            diagnostics: Run-level diagnostics, held on the tree's root.
            loaded: The config that ran.
            environment: The run's environment as it ended.

        Returns:
            The run's telemetry, or ``None`` for a run that recorded none
            (one whose ``telemetry.spans`` is off).
        """
        if root is None:
            return None
        document = loaded.document
        project = self._project
        resource = identity_attributes(
            project_id=str(project.id) if project is not None else None,
            project_name=project.name if project is not None else None,
            engine_version=_engine_version(),
            config_version=loaded.model.config_version,
        )
        telemetry = RunTelemetry(
            trace_id=root.span.trace_id,
            root=with_provenance(root, document),
            source_kind=self._project_root.kind,
            correlation_id=correlation_id,
            resource=Resource(attributes={**resource, **environment.bounded_attributes()}),
            scope=InstrumentationScope(name="weevr", version=_engine_version()),
            diagnostics=diagnostics,
            environment=environment,
        )
        return apply_document_rules(telemetry, redactor=self._redactor(document))

    def _redaction(self, document: ResolvedDocument | None) -> tuple[Redactor, list[Diagnostic]]:
        """The redactor of a run's telemetry output, and the warning turning it off raises.

        The one place ``telemetry.redact`` is read: the loaded config's
        effective setting (its own over the project's). Redaction is on by
        default and before a config has loaded.

        Args:
            document: The loaded config's resolved document; ``None`` before
                the load.

        Returns:
            The redactor, and ``[E123]`` when the config turned redaction off.
        """
        redact = document.telemetry.redact if document is not None else True
        return redaction_for_run(redact=redact)

    def _redactor(self, document: ResolvedDocument | None = None) -> Redactor:
        """The redactor of a run's telemetry output (:meth:`_redaction`)."""
        return self._redaction(document)[0]

    def _use_redaction(
        self, loaded: LoadedConfig, dispatch: SinkDispatcher | None
    ) -> list[Diagnostic]:
        """Apply the loaded config's redaction setting to the run's sinks.

        Called once per run, after the load: the records streamed from here
        on, and the summaries the sinks receive, are ruled with it.

        Returns:
            ``[E123]`` when redaction is off, for the run to report once.
        """
        redactor, warnings_ = self._redaction(loaded.document)
        if dispatch is not None:
            dispatch.set_redactor(redactor)
        return warnings_

    def _start_run(
        self,
        loaded: LoadedConfig,
        environment: RunEnvironmentRecorder,
        dispatch: SinkDispatcher | None,
    ) -> None:
        """Read the run's environment under its config's telemetry settings; emit ``run_started``.

        Called once per run, after the load, its sinks and its redaction are
        known: ``run_started`` reaches every sink, ruled by the config's
        redaction, and carries what the config lets it record — the user
        only when ``telemetry.user_identity`` is on, every Spark setting only
        at ``debug`` or with ``telemetry.spark_conf_dump``.
        """
        settings = loaded.document.telemetry
        started = environment.start(settings, debug=self.log_level is LogLevel.DEBUG)
        if dispatch is not None and dispatch.run is not None:
            version = loaded.model.config_version
            run = dispatch.run.model_copy(
                update={"config_version": version if isinstance(version, str) else None}
            )
            dispatch.run_started(run, started)

    # ------------------------------------------------------------------
    # Telemetry sinks
    # ------------------------------------------------------------------

    def _open_run(
        self, path: str | Path, mode: ExecutionMode, correlation_id: str | None
    ) -> TelemetryRun | None:
        """Open the run on this Context's sinks (:func:`~weevr.telemetry.run_lifecycle.open_run`).

        Telemetry setup never fails the run: a setup error is logged and the
        run goes on without sinks. A bad config path is left to the run,
        which reports it as it would without sinks.

        Returns:
            The open run; ``None`` when the file names no thread, weave or
            loom, or when setting up failed.
        """
        # A bad path is the run's own error, not a telemetry failure: let it raise as it
        # would without sinks.
        location = self._resolve_config_path(path)
        try:
            return open_run(
                self._sinks,
                location,
                name=Path(str(path)).stem,
                mode=mode.value,  # type: ignore[arg-type]
                correlation_id=correlation_id,
                source_kind=self._project_root.kind,
                project=self._project,
                redactor=self._redactor(),
                engine_version=_engine_version(),
            )
        except Exception as exc:
            logger.error(
                "Telemetry run could not open; the run goes on without sinks: %s",
                failure_reason(exc),
                exc_info=exc,
            )
            return None

    def _join_declared_sinks(
        self, loaded: LoadedConfig, dispatch: SinkDispatcher | None
    ) -> tuple[SinkDispatcher | None, list[Diagnostic]]:
        """Add the default sinks and the ones the loaded config declares to the run.

        They join after this Context's sinks. The declared sinks are the
        effective ``telemetry.sinks`` of the config that runs (its own over
        its parents' and the project's); beside them stay this invocation's
        default sinks (:mod:`weevr.telemetry.defaults`), unless a declared
        sink or one of this Context's has a default's name, which replaces
        it, or ``telemetry.defaults`` is off. All are built fresh for this
        run (:func:`~weevr.telemetry.sinks.build_declared_sinks`). A
        ``cell`` sink's level is this run's console level: the override
        (``Context(log_level=...)`` or ``WEEVR_LOG_LEVEL``), else its own
        ``level``, else the config's ``telemetry.level``; in that last case,
        in a loom run, each weave's records show at the weave's own
        effective ``telemetry.level``. The levels are this run's, read from
        its resolved document: nothing is shared across runs. Sinks a weave
        or thread inside the run declares for itself are not added: the run
        delivers to one sink set, its root config's. A declared type with no
        sink yet is skipped, with one warning naming every skipped sink.
        ``run_store`` sinks and ``file`` sinks without a ``path`` write to the
        project's Run Store (:meth:`_run_store_sinks`). Building them never
        fails the run: a sink that fails to build is left out and reported
        as ``E120``, and the others are built. Settings that can't be read
        give the project's own (:meth:`_project_telemetry`).

        Returns:
            The run's dispatcher for the engine to report to (``None``
            without one, or when the run has no sink and no enabled mirror
            logger, :attr:`SinkDispatcher.active`), and the run's sink
            warnings: ``E122`` when an execute run's declared run files are
            skipped for want of a Run Store, ``E121`` when a ``log4j`` sink
            writes to standard output.
        """
        if dispatch is None:
            return None, []
        try:
            telemetry, weave_levels = self._telemetry_settings(loaded)
        except Exception as exc:
            logger.error(
                "The config's telemetry settings could not be read; the run reports to the "
                "project's sinks and the default ones: %s",
                failure_reason(exc),
                exc_info=exc,
            )
            telemetry, weave_levels = self._project_telemetry(), {}
        warnings_ = self._join_sinks(dispatch, telemetry, weave_levels, loaded.document)
        return (dispatch if dispatch.active else None), warnings_

    @staticmethod
    def _telemetry_settings(
        loaded: LoadedConfig,
    ) -> tuple[TelemetryConfig, dict[str, LogLevel]]:
        """The loaded config's effective telemetry, and in a loom each weave's level."""
        document = loaded.document
        weave_levels = (
            {name: child.telemetry.level for name, child in document.children.items()}
            if document.kind == "loom"
            else {}
        )
        return document.telemetry, weave_levels

    def _project_telemetry(self) -> TelemetryConfig:
        """The project's own effective telemetry: what a run whose config didn't load uses."""
        return resolve_effective_telemetry(self._project.telemetry)

    def _join_unloaded_sinks(self, dispatch: SinkDispatcher, result: RunResult | None) -> None:
        """Add the default sinks to a run that ended before its config's sinks joined.

        A run whose config failed to load never reads its ``telemetry``
        block, so it reports under the project's own (``weevr.yaml``): the
        project's sinks and this invocation's default sinks, unless the
        project turns them off or names a sink like one. Its failure still
        reaches them, and a Run Store that resolves from the project still
        gets its run files and history row. Warnings go on ``result``, when
        the run returned one. Never raises.
        """
        try:
            if not dispatch.awaits_sinks:
                return
            warnings_ = self._join_sinks(dispatch, self._project_telemetry(), {}, None)
            if result is not None:
                _add_run_warnings(result, warnings_)
        except Exception as exc:
            logger.error(
                "Default telemetry sinks could not join; the run goes on without them: %s",
                failure_reason(exc),
                exc_info=exc,
            )

    def _join_sinks(
        self,
        dispatch: SinkDispatcher,
        telemetry: TelemetryConfig,
        weave_levels: Mapping[str, LogLevel],
        document: ResolvedDocument | None,
    ) -> list[Diagnostic]:
        """Build the run's default and declared sinks under ``telemetry`` and add them.

        ``document`` is the loaded config, whose targets a ``delta`` sink refuses
        to write to; ``None`` when it failed to load (nothing ran, so there is
        nothing to protect).

        Returns:
            ``E122`` and ``E121`` warnings (:meth:`_join_declared_sinks`).
        """
        built: list[TelemetrySink] = []
        warnings_: list[Diagnostic] = []
        try:
            declarations, from_defaults = default_sinks.with_defaults(
                telemetry.sinks,
                default_sinks.default_sink_names(),
                enabled=telemetry.defaults,
                taken=[sink.name for sink in self._sinks],
            )
            declarations, store, warnings_ = self._run_store_sinks(
                declarations,
                dispatch.run.mode if dispatch.run is not None else None,
                defaults=from_defaults,
            )
            built, skipped = build_declared_sinks(
                declarations,
                console_level=telemetry.level,
                console_override=self._level_override,
                weave_levels=weave_levels,
                builders=self._engine_sink_builders(store, document),
                on_error=dispatch.sink_build_failed,
            )
            if skipped:
                logger.warning(
                    "Telemetry sinks %s are skipped: their types have no sink in this "
                    "version; the run goes on without them",
                    ", ".join(repr(name) for name in skipped),
                )
            fell_back = [s.name for s in built if isinstance(s, Log4jSink) and s.falls_back]
            if fell_back:
                warnings_.append(sink_fallback(fell_back))
        except Exception as exc:
            logger.error(
                "Declared telemetry sinks could not be built; the run goes on without them: %s",
                failure_reason(exc),
                exc_info=exc,
            )
        dispatch.add_sinks(built)
        return warnings_

    def _run_store_sinks(
        self,
        declarations: Mapping[str, SinkDeclaration] | None,
        mode: str | None,
        *,
        defaults: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, SinkDeclaration], RunStoreLocation | None, list[Diagnostic]]:
        """The declarations to build, without the Run Store sinks a run without a store can't.

        A ``run_store`` sink, or a ``file`` sink without a ``path``, writes
        to the project's Run Store. Without one (an in-memory project, or a
        ``run_store.connection`` that fails to resolve) such sinks are left
        out; an execute run reports it once as ``E122`` when a declared sink
        was left out. A default sink left out is not reported: ``E122`` is
        for run files a config asked for, and every in-memory run would
        otherwise warn. A store that fails to resolve is still logged.

        Args:
            declarations: The sinks to build: the declared ones and the
                defaults.
            mode: The run's mode.
            defaults: The names among ``declarations`` that are default sinks.

        Returns:
            The declarations to build, the Run Store when one of them needs
            it, and ``[E122]`` when an execute run left declared ones out.
        """
        found = dict(declarations or {})
        needs_store = [name for name, d in found.items() if _writes_to_run_store(d)]
        if not needs_store:
            return found, None, []
        reason = self._why_no_run_store()
        try:
            store = self.run_store
        except Exception as exc:
            store, reason = None, f"its Run Store could not be resolved ({failure_reason(exc)})"
            logger.warning("Telemetry sinks skip the Run Store: %s", reason)
        if store is not None:
            return found, store, []
        for name in needs_store:
            del found[name]
        declared = [name for name in needs_store if name not in defaults]
        if mode != ExecutionMode.EXECUTE.value or not declared:
            return found, None, []
        names = ", ".join(repr(name) for name in declared)
        skipped = diagnostic(
            "E122",
            f"Run files were not written by telemetry sinks {names}: {reason}",
            hint="Give the file sink a path, or pass Context(run_store=RunStore(connection=...)).",
            origin=__name__,
        )
        return found, None, [skipped]

    def _engine_sink_builders(
        self, store: RunStoreLocation | None, document: ResolvedDocument | None
    ) -> dict[str, SinkBuilder]:
        """The engine-built sinks, by type.

        ``file``, ``run_store``, ``log4j``, ``delta``, ``otlp`` and ``eventhouse``.

        A ``file`` sink writes under its ``path``, else the Run Store's run
        files; an ``abfss://``, relative or ``/lakehouse/…`` path is written
        through Hadoop (:func:`~weevr.telemetry.sinks.remote_files.run_files_target`).

        Args:
            store: The project's Run Store; ``None`` when no sink left to
                build needs it (:meth:`_run_store_sinks`).
            document: The run's resolved document; a ``delta`` sink refuses a
                table that is a target of one of its threads.
        """
        spark = self._spark

        def _file(name: str, declaration: SinkDeclaration) -> TelemetrySink:
            """A file sink at its path, else under the Run Store's run files."""
            path = declared_path(declaration) or _required(store).run_files
            folder, writer = run_files_target(spark, path)
            level = declaration.level or LogLevel.STANDARD
            return FileSink(folder, name=name, level=level, writer=writer)

        def _run_store(name: str, declaration: SinkDeclaration) -> TelemetrySink:
            """A run_store sink over the project's Run Store."""
            level = declaration.level or LogLevel.STANDARD
            return RunStoreSink(spark, _required(store), name=name, level=level)

        def _log4j(name: str, declaration: SinkDeclaration) -> TelemetrySink:
            """A log4j sink on the session's driver JVM."""
            return Log4jSink(spark, name=name, level=declaration.level or LogLevel.STANDARD)

        identities: set[str] | None = None

        def _run_targets() -> set[str]:
            """The run's target identities, computed once for the run."""
            nonlocal identities
            if identities is None:
                identities = (
                    set()
                    if document is None
                    else run_target_identities(spark, document, self._thread_registry)
                )
            return identities

        def _identity(ref: str) -> str | None:
            """A delta sink table's identity, keyed as the run's targets are."""
            if is_table_alias(ref):
                return resolve_target_identity(spark, alias=ref)
            return resolve_target_identity(spark, path=ref)

        def _delta(name: str, declaration: SinkDeclaration) -> TelemetrySink:
            """A delta sink on its table, refusing a table the run writes as a target."""
            level = declaration.level or LogLevel.STANDARD
            return DeltaSink(
                spark,
                declared_table(declaration),
                name=name,
                level=level,
                identity_of=_identity,
                targets=_run_targets,
            )

        return {
            "file": _file,
            "run_store": _run_store,
            "log4j": _log4j,
            "delta": _delta,
            "otlp": build_otlp_sink,
            "eventhouse": build_eventhouse_sink,
        }

    def _run_attributes(
        self, correlation_id: str | None = None, environment: RunEnvironment | None = None
    ) -> dict[str, str | int | float | bool]:
        """Attributes describing this run, set on its root span.

        With the run's environment, its bounded facts too
        (:meth:`RunEnvironment.bounded_attributes`).
        """
        attributes: dict[str, str | int | float | bool] = {
            "weevr.source_kind": self._project_root.kind
        }
        if correlation_id is not None:
            attributes["weevr.correlation_id"] = correlation_id
        if environment is not None:
            attributes.update(environment.bounded_attributes())
        return attributes

    def _with_project(
        self,
        result: RunResult,
        correlation_id: str | None = None,
        loaded: LoadedConfig | None = None,
        environment: RunEnvironmentRecorder | None = None,
    ) -> RunResult:
        """Record the project root and identity the run used on its result.

        An execute run also gets its :attr:`RunResult.run_summary`, derived
        from its tree, or from the result alone when it recorded none, with
        the run's environment as it ended.
        """
        result.project = self._project
        result.project_root = str(self._project_root)
        result.source_kind = self._project_root.kind
        result.correlation_id = correlation_id
        if result.mode is ExecutionMode.EXECUTE and loaded is not None:
            result.run_summary = self._run_summary(
                result, loaded, environment.finish() if environment is not None else None
            )
        return result

    def _run_summary(
        self, result: RunResult, loaded: LoadedConfig, environment: RunEnvironment | None = None
    ) -> RunSummary:
        """The summary of an execute run's result, redacted and capped."""
        project = result.project
        summary = RunSummary.from_telemetry(
            result.telemetry,
            config_name=result.config_name,
            config_kind=loaded.config_type,  # type: ignore[arg-type]
            status=result.status,
            project_id=str(project.id) if project is not None else None,
            project_name=project.name if project is not None else None,
            config_version=loaded.model.config_version,
            engine_version=_engine_version(),
            source_kind=result.source_kind,
            correlation_id=result.correlation_id,
            duration_ms=result.duration_ms,
            diagnostics=result.run_level_diagnostics,
            environment=environment,
        )
        return apply_document_rules(summary, redactor=self._redactor(loaded.document))

    def _check_standalone_column_sets(self, loaded: LoadedConfig, path: str | Path) -> None:
        """Fail a thread run on its own whose rename steps name sets it can't see.

        Loading a thread file only warns about such a set, since the thread
        may be valid inside the weave or loom that defines it. Run on its
        own, though, the thread sees only its own column sets and the
        project's, and the rename would silently do nothing.

        Raises:
            ConfigError: If a rename step names a set the thread can't see.
        """
        model = loaded.model
        if loaded.config_type != "thread" or not isinstance(model, Thread):
            return
        visible = set(loaded.document.effective.column_sets or {})
        errors, _ = partition_diagnostics(
            rename_column_set_diagnostics(model.model_dump(), available_column_sets=visible)
        )
        if errors:
            file = str(self._resolve_config_path(path))
            located = in_thread(errors, loaded.config_name, file=file)
            raise ConfigError(
                "; ".join(d.message for d in located),
                file_path=file,
                diagnostics=located,
            )

    # ------------------------------------------------------------------
    # Execute mode
    # ------------------------------------------------------------------

    def _run_execute(
        self,
        loaded: LoadedConfig,
        *,
        tags: list[str] | None = None,
        thread_names: list[str] | None = None,
        correlation_id: str | None = None,
        dispatch: SinkDispatcher | None = None,
        environment: RunEnvironmentRecorder,
    ) -> RunResult:
        """Execute a resolved config and wrap the result.

        With a sink dispatcher, every collector of the run carries it and
        the run's trace id is the dispatcher's. The run's root spans carry
        its environment's bounded facts.
        """
        trace_id = dispatch.trace_id if dispatch is not None else None
        run_attributes = self._run_attributes(correlation_id, environment.start())
        observation = RunObservation(step_rows=self._counts_step_rows(loaded))
        quarantine_store = self._quarantine_store(correlation_id)
        if loaded.config_type == "thread":
            model = loaded.model
            if not isinstance(model, Thread):
                raise TypeError(f"Expected Thread, got {type(model).__name__}")
            from weevr.telemetry.collector import SpanCollector

            thread_collector = (
                SpanCollector(
                    trace_id or generate_trace_id(),
                    run_attributes,
                    dispatch=dispatch,
                )
                if _collects(loaded, dispatch)
                else None
            )
            if dispatch is not None:
                dispatch.set_progress_total(1)
            # Project column sets the thread renames resolve in the thread,
            # under its span, where a weave would resolve them.
            project_column_sets = used_project_registries(loaded.document).column_sets
            try:
                engine_result = execute_thread(
                    self._spark,
                    model,
                    collector=thread_collector,
                    resolved_params=self._params,
                    registry=self._registry(model.connections),
                    scope=loaded.document.effective,
                    unresolved_column_sets=project_column_sets,
                    observation=observation,
                    quarantine_store=quarantine_store,
                )
            except (ExecutionError, DataValidationError) as exc:
                # The failed thread is the tree: its node holds the error.
                error = f"{type(exc).__name__}: {exc}"
                node = failed_thread_node(
                    thread_collector, None, failure_diagnostics(exc), error=error
                )
                if node is None:
                    raise
                engine_result = ThreadResult(
                    status="failure",
                    thread_name=model.name,
                    rows_written=0,
                    write_mode="",
                    target_path="",
                    telemetry=node,
                    error=error,
                )
            if engine_result.status not in ("success", "failure"):
                raise ExecutionError(
                    f"Unexpected thread execution status: '{engine_result.status}'"
                )
            result = self._execute_result(engine_result, loaded, correlation_id, [], environment)
            result.thread_models = MappingProxyType({loaded.config_name: model})
            return result

        if loaded.config_type == "weave":
            model = loaded.model
            if not isinstance(model, Weave):
                raise TypeError(f"Expected Weave, got {type(model).__name__}")
            weave_threads = loaded.document.weave_threads().get(loaded.config_name, {})
            weave_threads, filter_misses = self._filter_threads(
                weave_threads, tags=tags, thread_names=thread_names
            )

            if not weave_threads:
                return RunResult(
                    status="success",
                    mode=ExecutionMode.EXECUTE,
                    config_type="weave",
                    config_name=loaded.config_name,
                    diagnostics=loaded.diagnostics,
                    run_diagnostics=filter_misses,
                )

            filtered_entries = [e for e in model.threads if e.name in weave_threads]
            document = loaded.document
            project_used = used_project_registries(document, {loaded.config_name: weave_threads})
            weave_lookups = _standalone_weave_lookups(model, project_used)
            plan = build_plan(
                weave_name=loaded.config_name,
                threads=weave_threads,
                thread_entries=filtered_entries,
                lookups=weave_lookups,
            )
            # Build thread condition map from ThreadEntry conditions,
            # keyed by EFFECTIVE name — an aliased entry's condition
            # keyed by its raw name would silently never evaluate
            thread_conditions: dict[str, ConditionSpec] = {}
            for te in model.threads:
                if te.condition is not None:
                    thread_conditions[te.effective_name] = te.condition

            from weevr.telemetry.collector import SpanCollector

            standalone_execution = resolve_effective_execution(None, model.execution)
            weave_collector = (
                SpanCollector(
                    trace_id or generate_trace_id(),
                    run_attributes,
                    dispatch=dispatch,
                )
                if _collects(loaded, dispatch)
                else None
            )
            if dispatch is not None:
                dispatch.set_progress_total(len(weave_threads))

            scope = loaded.document.effective
            engine_result = execute_weave(
                self._spark,
                plan,
                weave_threads,
                collector=weave_collector,
                thread_conditions=thread_conditions if thread_conditions else None,
                params=self._params,
                pre_steps=list(model.pre_steps) if model.pre_steps else None,
                post_steps=list(model.post_steps) if model.post_steps else None,
                lookups=weave_lookups,
                variables=registry_as_dict(scope.variables),
                column_set_defs=without_unused_project_column_sets(
                    scope.column_sets, document.project_scope, project_used
                ),
                registry=self._registry(document.effective.connections),
                execution=standalone_execution,
                weave_name=loaded.config_name,
                effective_lookups=scope.lookups,
                thread_scopes=_thread_scopes(loaded),
                observation=observation,
                quarantine_store=quarantine_store,
            )
            if engine_result.status not in ("success", "failure", "partial"):
                raise ExecutionError(f"Unexpected weave execution status: '{engine_result.status}'")
            if not loaded.document.telemetry.spans:
                engine_result = engine_result.model_copy(update={"telemetry": None})
            result = self._execute_result(
                engine_result, loaded, correlation_id, filter_misses, environment
            )
            result.thread_models = MappingProxyType(dict(weave_threads))
            return result

        # loom
        model = loaded.model
        if not isinstance(model, Loom):
            raise TypeError(f"Expected Loom, got {type(model).__name__}")
        filter_misses: list[Diagnostic] = []

        filtered_weaves: dict[str, Weave] = {}
        filtered_threads: dict[str, dict[str, Thread]] = {}
        weave_models = loaded.document.weaves()
        weave_threads = loaded.document.weave_threads()
        for weave_entry in model.weaves:
            weave_name = weave_entry.effective_name
            weave = weave_models.get(weave_name)
            if weave is None:
                continue
            wt = weave_threads.get(weave_name, {})
            wt, misses = self._filter_threads(wt, tags=tags, thread_names=thread_names)
            filter_misses.extend(misses)
            if wt:
                filtered_weaves[weave_name] = weave
                filtered_threads[weave_name] = wt

        if not filtered_weaves:
            return RunResult(
                status="success",
                mode=ExecutionMode.EXECUTE,
                config_type="loom",
                config_name=loaded.config_name,
                diagnostics=loaded.diagnostics,
                run_diagnostics=filter_misses,
            )

        if dispatch is not None:
            dispatch.set_progress_total(sum(len(t) for t in filtered_threads.values()))
        engine_result = execute_loom(
            self._spark,
            model,
            filtered_weaves,
            filtered_threads,
            params=self._params,
            document=loaded.document,
            run_attributes=run_attributes,
            registry=self._registry(loaded.document.effective.connections),
            observation=observation,
            quarantine_store=quarantine_store,
            dispatch=dispatch,
        )
        result = self._execute_result(
            engine_result, loaded, correlation_id, filter_misses, environment
        )
        merged_threads: dict[str, Any] = {}
        for thread_map in filtered_threads.values():
            merged_threads.update(thread_map)
        result.thread_models = MappingProxyType(merged_threads)
        return result

    # ------------------------------------------------------------------
    # Thread filtering
    # ------------------------------------------------------------------

    @staticmethod
    def _filter_threads(
        all_threads: dict[str, Thread],
        *,
        tags: list[str] | None = None,
        thread_names: list[str] | None = None,
    ) -> tuple[dict[str, Thread], list[Diagnostic]]:
        """Filter threads by tags or explicit names.

        Returns:
            A tuple of (filtered threads dict, diagnostics): an ``E115``
            warning when a filter was given and matched no thread.
        """
        if tags is None and thread_names is None:
            return all_threads, []

        if thread_names is not None:
            requested = set(thread_names)
            filtered = {n: t for n, t in all_threads.items() if n in requested}
        else:
            # tags is guaranteed non-None here — the (None, None) case
            # returns early at line 432-433.
            requested_tags = set(tags)  # type: ignore[arg-type]
            filtered = {
                n: t
                for n, t in all_threads.items()
                if t.tags is not None and requested_tags & set(t.tags)
            }

        if filtered:
            return filtered, []
        return filtered, [diagnostic("E115", "No threads matched filter", origin=__name__)]

    # ------------------------------------------------------------------
    # Validate mode
    # ------------------------------------------------------------------

    def _validate(
        self,
        path: str | Path,
        orphan_warps: bool | None,
        environment: RunEnvironmentRecorder,
        dispatch: SinkDispatcher | None = None,
    ) -> RunResult:
        """Validate mode: report every config, plan and source problem; raise for none.

        Files that fail to load are reported and left out; the plan and
        source checks run on the rest. Only failures that aren't config
        problems (a lost Spark session) raise. The unused-warp check
        (``C315``, or ``E116`` when skipped) runs whatever the outcome.
        """
        loaded, errors = self._load_for_validate(path)
        unused_warps, warp_check_skipped = self._orphan_warps(orphan_warps)
        if loaded is None:
            return RunResult(
                status="failure",
                mode=ExecutionMode.VALIDATE,
                config_type=_display_kind(self._resolve_config_path(path)),
                config_name=Path(str(path)).stem,
                validation_errors=[d.message for d in errors] or None,
                diagnostics=[*errors, *unused_warps],
                run_diagnostics=warp_check_skipped,
            )
        try:
            self._check_standalone_column_sets(loaded, path)
        except ConfigError as exc:
            errors.extend(diagnostics_of([exc]))
        self._apply_effective_log_level(loaded)
        dispatch, sink_warnings = self._join_declared_sinks(loaded, dispatch)
        run_warnings = [*self._use_redaction(loaded, dispatch), *sink_warnings]
        self._start_run(loaded, environment, dispatch)
        try:
            result = self._run_validate(loaded, errors, unused_warps, warp_check_skipped)
        except (ExecutionError, DataValidationError) as exc:
            result = RunResult(
                status="failure",
                mode=ExecutionMode.VALIDATE,
                config_type=loaded.config_type,
                config_name=loaded.config_name,
                diagnostics=[*errors, *loaded.diagnostics, *unused_warps],
                run_diagnostics=[*failure_diagnostics(exc), *warp_check_skipped],
            )
        _add_run_warnings(result, run_warnings)
        return result

    def _param_manifest(self, path: str | Path) -> ParamManifest | None:
        """The params *path* takes, read apart from the load so a failed load still has it.

        Returns ``None`` when a document cannot be read; the load reports why.
        """
        try:
            return param_manifest(self._resolve_config_path(path), project_root=self._project_root)
        except ConfigError as exc:
            logger.debug("No param manifest for %s: %s", path, exc)
            return None

    def _counts_step_rows(self, loaded: LoadedConfig) -> bool:
        """Whether this run counts each pipeline step's rows in and out.

        Read per run from the loaded config's effective telemetry: an
        explicit ``telemetry.step_rows`` wins, else the run's console level
        (``Context(log_level=...)`` or ``WEEVR_LOG_LEVEL`` over the config's
        ``telemetry.level``) counts them at ``verbose`` and ``debug``
        (:meth:`TelemetryConfig.counts_step_rows`). The counts cost one
        metrics stage per step, so they are off by default.
        """
        return loaded.document.telemetry.counts_step_rows(self._level_override)

    def _run_validate(
        self,
        loaded: LoadedConfig,
        load_errors: list[Diagnostic],
        unused_warps: list[Diagnostic],
        warp_check_skipped: list[Diagnostic],
    ) -> RunResult:
        """Check the DAG and source existence of a loaded config, beside its load problems.

        *unused_warps* and *warp_check_skipped* are the unused-warp check's
        findings, listed last.
        """
        diagnostics: list[Diagnostic] = [*load_errors, *loaded.diagnostics]
        validation_errors: list[str] = [d.message for d in load_errors]

        for issue in loaded.validate_plans():
            if issue.diagnostic is not None:
                diagnostics.append(issue.diagnostic)
            if issue.error is None:
                validation_errors.append(issue.message)
            elif loaded.config_type == "weave":
                validation_errors.append(f"DAG validation failed: {issue.message}")
            else:
                validation_errors.append(
                    f"DAG validation failed for weave '{issue.weave_name}': {issue.message}"
                )

        diagnostics.extend(session_dependent_diagnostics(loaded.document, self._session_seed()))

        all_threads = self._collect_all_threads(loaded)
        source_errors = self._source_existence_diagnostics(all_threads)
        diagnostics.extend(source_errors)
        validation_errors.extend(
            d.message for d in source_errors if d.severity is not Severity.INFO
        )
        diagnostics.extend(self._storage_diagnostics(all_threads))
        diagnostics.extend(self._run_store_diagnostics())

        failed = any(d.is_error for d in diagnostics)
        return RunResult(
            status="failure" if failed else "success",
            mode=ExecutionMode.VALIDATE,
            config_type=loaded.config_type,
            config_name=loaded.config_name,
            validation_errors=validation_errors if validation_errors else None,
            diagnostics=[*diagnostics, *unused_warps],
            run_diagnostics=warp_check_skipped,
            thread_models=_thread_models(loaded),
            connection_bindings=with_seed(
                loaded.document.connection_bindings, self._session_seed()
            ),
        )

    def _storage_diagnostics(self, threads: dict[str, Thread]) -> list[Diagnostic]:
        """Compare each existing target table with its thread's ``target.storage``.

        Nothing is altered, whatever ``reconcile`` says, and a target that
        doesn't exist yet or can't be located is left to the run.

        Returns:
            ``S202`` for each difference and ``S204`` for a table whose
            settings can't be read, each naming its thread.
        """
        found: list[Diagnostic] = []
        for name, thread in threads.items():
            layout = TableLayout.of_thread(thread)
            if not layout.declares_settings():
                continue
            try:
                path = resolve_target_path(thread, self._thread_registry(thread), self._spark)
            except (ConfigLocationError, ExecutionError):
                logger.debug("Thread '%s': target not located", name, exc_info=True)
                continue
            if not delta_table_exists(self._spark, path):
                continue
            found += [
                replace(d, node=name, message=f"Thread '{name}': {d.message}")
                for d in check_storage(self._spark, path, layout)
            ]
        return found

    def _run_store_diagnostics(self) -> list[Diagnostic]:
        """Warn (``S201``) when the project's own Run Store schema holds another project's runs.

        Only a ``per_project`` store is checked: a ``shared`` one holds many
        projects by design. A store that can't be resolved or read is left
        to the run that writes it.

        Returns:
            ``[S201]`` naming up to five foreign project ids, else nothing.
        """
        try:
            store = self.run_store
            if store is None or store.layout != "per_project":
                return []
            foreign = foreign_project_ids(self._spark, store)
        except Exception as exc:
            logger.warning("Run Store history could not be checked: %s", failure_reason(exc))
            return []
        if not foreign:
            return []
        return [
            diagnostic(
                "S201",
                f"The Run Store schema '{store.schema}' of project '{store.project_name}' "
                f"already holds execution history of other projects: {', '.join(foreign)}",
                expected=foreign,
                hint="Give this project its own run_store.schema, or use layout: shared.",
                origin=__name__,
            )
        ]

    def _source_existence_diagnostics(self, threads: dict[str, Thread]) -> list[Diagnostic]:
        """Check that all sources referenced by threads exist, as coded diagnostics.

        Existence is a metadata question: Delta sources, including
        connection-form ones, go through the catalog or Delta-log check,
        file sources through a filesystem probe — no reads, no schema
        inference, no Spark jobs.

        Returns:
            One diagnostic per problem source: ``S101`` for a location that
            does not exist, ``S102`` for one whose probe failed, and the
            location error's own code for a connection-form source whose
            location cannot be resolved, except an undefined name (the load
            reports ``R201``) and a value only the session supplies (validate
            reports ``R205``). Each
            names the thread (``node``) and the source alias
            (``resolved_path``); the message gives the location.
        """
        errors: list[Diagnostic] = []
        checked: set[str] = set()
        # Sources another thread in this run writes are created by the run
        # itself, in dependency order — they need not exist yet.
        producers = build_producer_map(threads)

        for thread_name, thread in threads.items():
            for source_name, source in thread.sources.items():
                if source.lookup is not None:
                    continue
                try:
                    location = self._source_location(source, self._thread_registry(thread))
                except ConfigLocationError as exc:
                    cause = exc.diagnostics[0]
                    if cause.code in _REPORTED_ELSEWHERE:
                        continue
                    pointer = json_pointer(("sources", source_name))
                    errors.append(
                        replace(
                            cause,
                            message=f"Source '{source_name}' in thread '{thread_name}': {exc}",
                            node=thread_name,
                            resolved_path=pointer,
                        )
                    )
                    continue
                if location is None:
                    continue
                source_type, resolve_path = location
                if find_in_run_producers(resolve_path, producers, reader=thread_name):
                    continue
                if resolve_path in checked:
                    continue
                checked.add(resolve_path)

                try:
                    exists = self._source_location_exists(source_type, resolve_path)
                except Exception as exc:
                    logger.warning("Existence probe failed for '%s': %s", resolve_path, exc)
                    errors.append(
                        diagnostic(
                            "S102",
                            f"Source '{source_name}' in thread '{thread_name}' "
                            f"could not be verified: {resolve_path}",
                            node=thread_name,
                            resolved_path=json_pointer(("sources", source_name)),
                        )
                    )
                    continue
                if not exists:
                    errors.append(
                        diagnostic(
                            "S101",
                            f"Source '{source_name}' in thread '{thread_name}' "
                            f"not found: {resolve_path}",
                            node=thread_name,
                            resolved_path=json_pointer(("sources", source_name)),
                        )
                    )
        return errors

    def _awaited_in_run_table(
        self,
        thread_name: str,
        thread: Thread,
        lookups: dict[str, Lookup],
        producers: dict[str, list[str]],
    ) -> tuple[str, list[str]] | None:
        """Find a table the thread reads that another thread in the run writes but hasn't yet.

        Checks the thread's own sources and the sources of the lookups it
        uses (lookup-bound sources and ``resolve`` steps). A location that
        can't be resolved or probed is left to the normal read, which
        reports the real error.

        Returns:
            ``(location, writer threads)`` for the first such table, else ``None``.
        """
        bound = {alias for alias, src in thread.sources.items() if src.lookup is not None}
        names = {src.lookup for src in thread.sources.values() if src.lookup is not None}
        names |= resolve_lookup_names(thread) - bound
        candidates = [src for src in thread.sources.values() if src.lookup is None]
        candidates += [lookups[name].source for name in sorted(names) if name in lookups]

        for source in candidates:
            try:
                location = self._source_location(source, self._thread_registry(thread))
            except ValueError:
                continue
            if location is None:
                continue
            source_type, path = location
            writers = find_in_run_producers(path, producers, reader=thread_name)
            if not writers:
                continue
            try:
                exists = self._source_location_exists(source_type, path)
            except Exception as exc:
                # Unknown: don't skip. The normal read reports the real error.
                logger.warning("Preview could not check in-run table '%s': %s", path, exc)
                continue
            if not exists:
                return path, writers
        return None

    def _target_location(self, thread: Thread) -> str | None:
        """A connection-form target's resolved location; ``None`` for other forms or on failure."""
        if thread.target.connection is None:
            return None
        try:
            return self._thread_registry(thread).location(
                thread.target.connection, thread.target.schema_override, thread.target.table
            )
        except ConfigLocationError:
            return None

    def _preview_baseline(self, thread: Thread) -> DriftBaseline:
        """What a run would compare the output with; no table when it can't be read."""
        from weevr.config.warp import build_effective_warp
        from weevr.operations.warp import warp_table_schema
        from weevr.operations.writers import existing_target_schema

        target = thread.target
        warp = thread.warp_binding.warp if thread.warp_binding is not None else None
        table = None
        try:
            location = self._target_location(thread) or target.alias
            if location is None and target.path:
                location = resolve_fuse_path(target.path, self._spark)
            table = existing_target_schema(self._spark, location)
            if table is None and warp is not None and target.warp_init:
                # A run creates the table from the warp before it makes keys.
                engine_columns = list(target.audit_columns or {})
                effective = build_effective_warp(warp.columns, [], engine_columns)
                table = warp_table_schema(effective)
        except Exception:
            logger.debug("Preview can't read the target of '%s'", thread.name, exc_info=True)
        return DriftBaseline(
            table=table, warp=None if warp is None else [column.name for column in warp.columns]
        )

    def _registry(self, effective: Mapping[str, OneLakeConnection] | None) -> ConnectionRegistry:
        """A connection registry over ``effective`` under this Context's session seed."""
        return ConnectionRegistry(effective, self._session_seed())

    def _thread_registry(self, thread: Thread) -> ConnectionRegistry:
        """A thread's connection registry: its own connections under this Context's seed."""
        return self._registry(thread.connections)

    def _source_location(
        self, source: Source, registry: ConnectionRegistry
    ) -> tuple[str, str] | None:
        """Return a source's ``(type, location)`` for an existence probe.

        Connection-form sources are Delta tables at their resolved abfss://
        path; Delta sources use their alias, file sources their path. A
        ``/lakehouse/<mount>/...`` location resolves to the session's mounted
        lakehouse, as the read itself does.

        Returns:
            ``None`` when the source declares no probeable location.

        Raises:
            ConfigLocationError: If a connection-form source can't be resolved.
        """
        if source.connection:
            path = registry.location(source.connection, source.schema_override, source.table)
            return "delta", path
        if source.type is None:
            return None
        path = source.alias if source.type == "delta" else source.path
        if path is None:
            return None
        return source.type, resolve_fuse_path(path, self._spark)

    def _source_location_exists(self, source_type: str, resolve_path: str) -> bool:
        """Job-free existence probe for a single source location.

        Existence, not readability: a location that exists but holds
        nothing parseable (an empty directory for a csv source, say)
        counts as present here, where the old reader-based probe failed
        schema inference and reported it missing. Deliberate — validate
        mode answers "is the config pointed at something real", and
        parse problems surface at execution with a better error. Same
        posture as the catalog-vs-Delta-readable gap documented on
        ``probe_delta_table_exists``.

        A failure to ask, such as a permission or storage error, raises
        rather than answering False, so it isn't reported as a missing
        source.
        """
        if source_type == "delta":
            return probe_delta_table_exists(self._spark, resolve_path)
        jvm: Any = self._spark._jvm  # noqa: SLF001
        jsc: Any = self._spark._jsc  # noqa: SLF001
        location = jvm.org.apache.hadoop.fs.Path(resolve_path)
        fs = location.getFileSystem(jsc.hadoopConfiguration())
        return bool(fs.exists(location))

    def _session_seed(self) -> SessionSeed | None:
        """The session values the connection registry is seeded with, read once.

        The attached lakehouse, else this Context's ``workspace`` and
        ``lakehouse`` arguments (:func:`~weevr.config.fabric.build_session_seed`).
        """
        if not self._seed_read:
            from weevr.config.fabric import build_session_seed

            workspace, lakehouse = self._seed_arguments
            self._seed = build_session_seed(self._spark, workspace=workspace, lakehouse=lakehouse)
            self._seed_read = True
        return self._seed

    @staticmethod
    def _collect_all_threads(loaded: LoadedConfig) -> dict[str, Thread]:
        """Flatten all threads from a resolved config into a single dict."""
        if loaded.config_type == "thread":
            model = loaded.model
            if not isinstance(model, Thread):
                raise TypeError(f"Expected Thread, got {type(model).__name__}")
            return {loaded.config_name: model}

        result: dict[str, Thread] = {}
        for thread_map in loaded.document.weave_threads().values():
            result.update(thread_map)
        return result

    # ------------------------------------------------------------------
    # Plan mode
    # ------------------------------------------------------------------

    def _run_plan(
        self,
        loaded: LoadedConfig,
        *,
        tags: list[str] | None = None,
        thread_names: list[str] | None = None,
    ) -> RunResult:
        """Build and return execution plans without executing."""
        plans: list[Any] = []
        filter_misses: list[Diagnostic] = []

        bindings = with_seed(loaded.document.connection_bindings, self._session_seed())
        if loaded.config_type == "thread":
            return RunResult(
                status="success",
                mode=ExecutionMode.PLAN,
                config_type="thread",
                config_name=loaded.config_name,
                execution_plan=None,
                thread_models=_thread_models(loaded),
                diagnostics=loaded.diagnostics,
                connection_bindings=bindings,
                setting_sources=_setting_sources(loaded),
            )

        if loaded.config_type == "weave":
            model = loaded.model
            if not isinstance(model, Weave):
                raise TypeError(f"Expected Weave, got {type(model).__name__}")
            wt = loaded.document.weave_threads().get(loaded.config_name, {})
            wt, misses = self._filter_threads(wt, tags=tags, thread_names=thread_names)
            filter_misses.extend(misses)
            if wt:
                filtered_entries = [e for e in model.threads if e.name in wt]
                plans.append(
                    build_plan(
                        weave_name=loaded.config_name,
                        threads=wt,
                        thread_entries=filtered_entries,
                        lookups=_standalone_weave_lookups(
                            model,
                            used_project_registries(loaded.document, {loaded.config_name: wt}),
                        ),
                    )
                )

        elif loaded.config_type == "loom":
            model = loaded.model
            if not isinstance(model, Loom):
                raise TypeError(f"Expected Loom, got {type(model).__name__}")
            weave_models = loaded.document.weaves()
            weave_threads = loaded.document.weave_threads()
            for weave_entry in model.weaves:
                weave_name = weave_entry.effective_name
                weave = weave_models.get(weave_name)
                if weave is None:
                    continue
                wt = weave_threads.get(weave_name, {})
                wt, misses = self._filter_threads(wt, tags=tags, thread_names=thread_names)
                filter_misses.extend(misses)
                if wt:
                    filtered_entries = [e for e in weave.threads if e.name in wt]
                    plans.append(
                        build_plan(
                            weave_name=weave_name,
                            threads=wt,
                            thread_entries=filtered_entries,
                            lookups=dict(weave.lookups) if weave.lookups else None,
                        )
                    )

        result = RunResult(
            status="success",
            mode=ExecutionMode.PLAN,
            config_type=loaded.config_type,
            config_name=loaded.config_name,
            execution_plan=plans if plans else None,
            diagnostics=loaded.diagnostics,
            run_diagnostics=filter_misses,
            connection_bindings=bindings,
            setting_sources=_setting_sources(loaded),
        )

        # Thread models for explain() thread detail
        if loaded.config_type in ("weave", "loom"):
            result.thread_models = MappingProxyType(_thread_models(loaded))

        return result

    # ------------------------------------------------------------------
    # Preview mode
    # ------------------------------------------------------------------

    def _run_preview(
        self,
        loaded: LoadedConfig,
        *,
        tags: list[str] | None = None,
        thread_names: list[str] | None = None,
        sample_rows: int = 100,
    ) -> RunResult:
        """Execute with sampled data — no writes, no assertions."""
        from weevr.operations.hashing import compute_keys
        from weevr.operations.key_types import key_inputs
        from weevr.operations.pipeline import ObservationRegistry, run_pipeline
        from weevr.operations.pipeline._observations import (
            ObservationReader,
            timeout_diagnostic,
        )
        from weevr.operations.pipeline.value_mapping import unmapped_value_warnings
        from weevr.operations.readers import read_sources
        from weevr.operations.safe_cast import CastChecks
        from weevr.operations.validation import validate_dataframe
        from weevr.operations.variant_guard import variant_columns, variant_in_target
        from weevr.operations.writers import apply_target_mapping

        step_rows = self._counts_step_rows(loaded)
        all_threads = self._collect_all_threads(loaded)
        all_threads, run_problems = self._filter_threads(
            all_threads, tags=tags, thread_names=thread_names
        )
        scopes = _thread_scopes(loaded)
        # Only the selected threads run, so only they produce tables here.
        producers = build_producer_map(all_threads)

        preview_data: dict[str, Any] = {}
        preview_metadata: dict[str, PreviewThreadMetadata] = {}
        failed = False
        # One reader for the whole preview: a timed-out observation read
        # parks at most one worker for the run.
        reader = ObservationReader()

        for thread_name, thread in all_threads.items():
            casts = CastChecks()
            try:
                # Resolve steps get full lookup frames: matching sampled rows
                # against a sampled lookup would miss most valid keys.
                scope = scopes.get(thread_name)
                visible_lookups = registry_as_dict(scope.lookups) if scope is not None else None
                # Preview doesn't feed one thread's output into the next, so a
                # thread reading a table this run hasn't written yet has
                # nothing to read: report it as skipped, not as a failure.
                waiting = self._awaited_in_run_table(
                    thread_name, thread, visible_lookups or {}, producers
                )
                if waiting is not None:
                    path, writers = waiting
                    produced_by = ", ".join(f"thread '{w}'" for w in writers)
                    run_problems.append(
                        diagnostic(
                            "E117",
                            f"Preview skipped thread '{thread_name}': reads {path}, produced "
                            f"by {produced_by} in this run; not materialized yet",
                            node=thread_name,
                            origin=__name__,
                        )
                    )
                    continue
                lookup_dfs, resolve_lookups = resolve_lookup_frames(
                    thread,
                    visible_lookups or {},
                    {},
                    self._spark,
                    registry=self._thread_registry(thread),
                )
                read_dfs = read_sources(
                    self._spark,
                    {k: v for k, v in thread.sources.items() if k not in lookup_dfs},
                    registry=self._thread_registry(thread),
                )
                frames = {**read_dfs, **lookup_dfs}
                sources_map = {key: frames[key].limit(sample_rows) for key in thread.sources}

                obs_registry = ObservationRegistry(scope="main", step_rows=step_rows)
                if thread.with_:
                    sources_map = resolve_with_block(
                        thread,
                        sources_map,
                        observations=obs_registry,
                        lookups=resolve_lookups or None,
                        casts=casts,
                    )

                df = next(iter(sources_map.values()))
                df = run_pipeline(
                    df,
                    thread.steps,
                    sources_map,
                    lookups=resolve_lookups or None,
                    observations=obs_registry,
                    casts=casts,
                )

                if thread.validations:
                    # Preview discards the per-rule results, so skip their
                    # aggregation. Consequence (chosen behavior): nothing
                    # aborts here — sampled data failing an aborting rule
                    # still renders the quarantine-split view.
                    outcome = validate_dataframe(df, thread.validations, compute_results=False)
                    df = outcome.clean_df

                if thread.keys is not None:
                    baseline = self._preview_baseline(thread)
                    inputs = key_inputs(df, thread, baseline, casts)
                    table_types = {f.name.lower(): f.dataType for f in baseline.table or ()}
                    df = compute_keys(df, thread.keys, inputs, table_types)

                df = apply_target_mapping(
                    df,
                    thread.target,
                    self._spark,
                    location=self._target_location(thread),
                    casts=casts,
                )

                preview_data[thread_name] = df
                variants = variant_columns(df.schema)
                if variants and not thread.target.allow_variant:
                    target = thread.target.alias or thread.target.path or thread.target.table
                    run_problems.append(
                        variant_in_target(thread_name, str(target), variants, thread_name)
                    )

                # Capture preview metadata for enhanced HTML rendering
                meta: PreviewThreadMetadata = {
                    "output_schema": [(name, str(dtype)) for name, dtype in df.dtypes],
                }
                try:
                    meta["samples"] = {"output": df.limit(10).toPandas().to_dict("records")}
                except Exception as exc:
                    if (failed_cast := casts.failure_behind(exc, thread_name)) is not None:
                        # The thread would fail when run, so it fails here.
                        raise failed_cast from exc
                    run_problems.append(_preview_capture_failed(thread_name, "sample", exc))
                # Harvest the steps after the sampling action fulfilled the
                # observations. Sample-scoped by construction (no write in
                # preview). Deliberately OUTSIDE the samples guard with
                # its own guard: a harvest failure records E112 and degrades — it
                # must never demote the thread to errors. Skipped entirely
                # when the sample capture failed: no action executed the
                # plan, so every observation would just time out.
                if "samples" in meta:
                    try:
                        steps = obs_registry.harvest_steps(reader)
                        if steps:
                            meta["steps"] = steps
                        run_problems.extend(unmapped_value_warnings(steps, thread_name))
                    except Exception as exc:
                        run_problems.append(
                            diagnostic(
                                "E112",
                                f"Preview step-stats capture failed for thread "
                                f"'{thread_name}'; its steps are absent",
                                node=thread_name,
                                expected=[type(exc).__name__],
                            )
                        )
                    harvest_timeout = timeout_diagnostic(
                        reader.drain_timeouts(), timeout=reader.timeout, node=thread_name
                    )
                    if harvest_timeout is not None:
                        run_problems.append(harvest_timeout)
                # Row count captured once here so rendering never has to
                # compute it. Rides its own guard — a flaky count must
                # degrade to a missing key (renderers show "(unavailable)")
                # and an E112, never demote the whole thread to errors via
                # the outer try. Unlike the harvest above, deliberately NOT
                # gated on the sample capture: every metadata key degrades
                # independently, so a thread can render a count without a
                # sample table.
                try:
                    meta["row_count"] = df.count()
                except Exception as exc:
                    if (failed_cast := casts.failure_behind(exc, thread_name)) is not None:
                        raise failed_cast from exc
                    run_problems.append(_preview_capture_failed(thread_name, "row count", exc))
                preview_metadata[thread_name] = meta
            except Exception as exc:
                failed = True
                preview_data.pop(thread_name, None)
                coded = isinstance(exc, ExecutionError) and any(
                    d.code in _PREVIEW_KEEPS for d in exc.diagnostics
                )
                failed_cast: Any = exc if coded else casts.failure_behind(exc, thread_name)
                if failed_cast is not None:
                    run_problems += [replace(d, node=thread_name) for d in failed_cast.diagnostics]
                    continue
                run_problems.append(
                    diagnostic(
                        "E118",
                        f"Preview failed for thread '{thread_name}': {failure_reason(exc)}",
                        node=thread_name,
                        expected=[type(exc).__name__],
                        origin=__name__,
                    )
                )
        reader.close()

        status = "failure" if failed and not preview_data else "success"
        if failed and preview_data:
            status = "partial"

        result = RunResult(
            status=status,
            mode=ExecutionMode.PREVIEW,
            config_type=loaded.config_type,
            config_name=loaded.config_name,
            preview_data=preview_data if preview_data else None,
            diagnostics=loaded.diagnostics,
            run_diagnostics=run_problems,
        )
        result.preview_metadata = preview_metadata if preview_metadata else None
        result.thread_models = MappingProxyType(dict(all_threads))
        return result

    # ------------------------------------------------------------------
    # Config assembly
    # ------------------------------------------------------------------

    def _resolve_config_path(self, path: str | Path) -> ConfigSource:
        """Resolve a config path relative to the project root.

        Args:
            path: Config file path, relative to the project root.

        Returns:
            A :class:`ConfigSource` for the config file.
        """
        p = Path(path)
        if p.is_absolute():
            # Absolute paths are always local. A user supplying an absolute
            # filesystem path overrides the project root entirely — even in
            # a Tier 2 OneLake context — because there is no sensible way
            # to interpret a host-filesystem path against an abfss URI.
            return LocalSource(p)
        return self._project_root.join(str(path))

    def _load(self, path: str | Path) -> LoadedConfig:
        """Load a config through the shared loader, injecting this context's inputs.

        Resolves *path* against the project root and passes the context's
        params and Fabric context to :func:`weevr.config.loader.load_resolved_config`
        — the same load ``load_config`` and ``load_resolved`` run. Load warnings
        are logged here.
        """
        from weevr.config.fabric import build_fabric_context

        document, warnings = load_resolved_config(
            self._resolve_config_path(path),
            runtime_params=self._params,
            project_root=self._project_root,
            fabric_context=build_fabric_context(self._spark),
            project=self._project,
            strict_params=self._strict_params,
        )
        warnings = with_derived_load_warnings(document, warnings)
        for warning in render_diagnostics(warnings):
            logger.warning(warning)
        loaded = LoadedConfig.from_document(document, warnings)
        self._remember_connections(loaded)
        return loaded

    def _remember_connections(self, loaded: LoadedConfig) -> None:
        """Keep the connections a loaded config declares for the Run Store.

        Only a config that declares connections replaces the registry, so loading a
        thread or weave afterwards doesn't clear what a loom declared.
        """
        connections = getattr(loaded.model, "connections", None)
        if connections:
            self._connections = connections

    def _plan_problems(self, path: str | Path) -> list[Diagnostic]:
        """Plan problems of the files of a config that do load, for a failed run."""
        loaded, _ = self._load_for_validate(path, log_warnings=False)
        if loaded is None:
            return []
        return [i.diagnostic for i in loaded.validate_plans() if i.diagnostic is not None]

    def _load_for_validate(
        self, path: str | Path, *, log_warnings: bool = True
    ) -> tuple[LoadedConfig | None, list[Diagnostic]]:
        """Load for validate mode: problems are returned, not raised.

        Returns:
            ``(loaded, errors)``: the config without the files that failed,
            or ``None`` when the file itself failed; and the error diagnostics.
        """
        from weevr.config.fabric import build_fabric_context

        document, warnings, errors = collect_resolved_config(
            self._resolve_config_path(path),
            runtime_params=self._params,
            project_root=self._project_root,
            fabric_context=build_fabric_context(self._spark),
            project=self._project,
            strict_params=self._strict_params,
        )
        if document is not None:
            warnings = with_derived_load_warnings(document, warnings)
        if log_warnings:
            for warning in render_diagnostics(warnings):
                logger.warning(warning)
        if document is None:
            return None, errors
        loaded = LoadedConfig.from_document(document, warnings)
        self._remember_connections(loaded)
        return loaded, errors


def _add_run_warnings(result: RunResult, found: Sequence[Diagnostic]) -> None:
    """Record run-level warnings on a result: on its tree's run level, else on the result.

    Args:
        result: The run's result, before its summary is built.
        found: The warnings.
    """
    if not found:
        return
    if result.telemetry is not None:
        telemetry = result.telemetry
        result.telemetry = telemetry.model_copy(
            update={"diagnostics": [*telemetry.diagnostics, *found]}
        )
    else:
        result.add_run_diagnostics(*found)


def _writes_to_run_store(declaration: SinkDeclaration) -> bool:
    """Whether a declared sink writes to the Run Store: ``run_store``, or ``file`` with no path."""
    if declaration.type == "run_store":
        return True
    return declaration.type == "file" and declared_path(declaration) is None


def _required(store: RunStoreLocation | None) -> RunStoreLocation:
    """``store``, which a sink being built needs.

    Raises:
        RuntimeError: There is none (the sink should have been left out).
    """
    if store is None:
        raise RuntimeError("No Run Store was resolved for this run")
    return store


def _collects(loaded: LoadedConfig, dispatch: SinkDispatcher | None) -> bool:
    """Whether a standalone thread or weave run needs a span collector.

    It does when the config's effective ``telemetry.spans`` is on, and,
    with spans off, when the run streams records to sinks: the collector
    carries node and action boundaries to the dispatcher, and the run drops
    its span tree afterwards.
    """
    return loaded.document.telemetry.spans or dispatch is not None


LOG_LEVEL_ENV = "WEEVR_LOG_LEVEL"
"""The environment variable that overrides every config's ``telemetry.level``."""


def _level_override(log_level: str | None) -> LogLevel | None:
    """The level that overrides the config's: the argument, else ``WEEVR_LOG_LEVEL``.

    Args:
        log_level: The ``Context(log_level=...)`` argument.

    Returns:
        The overriding level; ``None`` when neither is set (an empty
        environment variable counts as unset).

    Raises:
        ValueError: If the argument or the environment variable names no level.
    """
    if log_level is not None:
        source, value = "log_level", log_level
    else:
        env = os.environ.get(LOG_LEVEL_ENV, "").strip().lower()
        if not env:
            return None
        source, value = LOG_LEVEL_ENV, env
    try:
        return LogLevel(value)
    except ValueError:
        valid = ", ".join(f"'{v.value}'" for v in LogLevel)
        raise ValueError(f"Invalid {source} '{value}'. Must be one of: {valid}") from None


def _engine_version() -> str | None:
    """The installed engine version, or ``None`` when the distribution is not installed."""
    try:
        return importlib.metadata.version("weevr")
    except importlib.metadata.PackageNotFoundError:
        return None


def _preview_capture_failed(thread_name: str, what: str, exc: Exception) -> Diagnostic:
    """E112 for a preview metadata capture that failed; the key is left absent.

    Args:
        thread_name: The previewed thread.
        what: What was being captured, for the message.
        exc: The exception the capture raised.

    Returns:
        The run-level ``E112`` diagnostic, naming the thread as its node.
    """
    logger.debug("Preview %s capture failed for thread '%s'", what, thread_name, exc_info=True)
    return diagnostic(
        "E112",
        f"Preview {what} capture failed for thread '{thread_name}'; it is absent: "
        f"{failure_reason(exc)}",
        node=thread_name,
        expected=[type(exc).__name__],
    )


def _display_kind(location: ConfigSource) -> str:
    """The kind of a document that failed to load: declared, else by typed extension."""
    return declared_kind(location) or TYPED_EXTENSIONS.get(location.suffix.lower(), "")


def _thread_models(loaded: LoadedConfig) -> dict[str, Thread]:
    """Every thread model a loaded config holds, by effective name.

    A thread config gives itself; a weave its threads; a loom every weave's
    threads, a later weave's thread winning a name clash.
    """
    document = loaded.document
    if isinstance(document.model, Thread):
        return {document.name: document.model}
    merged: dict[str, Thread] = {}
    for threads in document.weave_threads().values():
        merged.update(threads)
    return merged


def _setting_sources(loaded: LoadedConfig) -> dict[str, Mapping[str, RegistryDeclaration]]:
    """By thread, where the ``target`` settings that cascade one by one were declared.

    Names as in :func:`_thread_models`.
    """
    document = loaded.document
    if document.kind == "thread":
        return {document.name: document.provenance.policies}
    weaves = [document] if document.kind == "weave" else document.children.values()
    return {
        name: thread.provenance.policies
        for weave in weaves
        for name, thread in weave.children.items()
    }


def _standalone_weave_lookups(
    weave: Weave, project_used: ScopeRegistries
) -> dict[str, Lookup] | None:
    """The lookups a weave run on its own materializes: its own and the project's it uses.

    With no loom above it, the weave is the scope that reads a used project
    lookup once for the run, as a loom would.
    """
    return {**(project_used.lookups or {}), **(weave.lookups or {})} or None


def _thread_scopes(loaded: LoadedConfig) -> dict[str, ScopeRegistries]:
    """Each thread's effective lookups, column sets and variables, by effective name.

    Read from the resolved config tree. A thread name shared across a loom's
    weaves takes the last weave's thread, matching :func:`_thread_models`.
    """
    document = loaded.document
    if document.kind == "thread":
        return {document.name: document.effective}
    weaves = document.children.values() if document.kind == "loom" else [document]
    return {name: thread.effective for weave in weaves for name, thread in weave.children.items()}
