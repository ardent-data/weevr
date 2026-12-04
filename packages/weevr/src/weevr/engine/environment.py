"""Reading a run's environment from its Spark session and the Fabric run context.

:func:`read_environment` builds a
:class:`~weevr.telemetry.environment.RunEnvironment`;
:class:`RunEnvironmentRecorder` reads one run's environment once, after its
config loads, and ``spark.sql.ansi.enabled`` again when the run ends.

Reading never raises and never changes the session. Every Spark setting is
read on its own, without a default (a default that is not a valid value for a
registered setting makes ``spark.conf.get`` raise), and anything that fails
or returns a non-string reads ``None``. The Fabric run context comes from
``notebookutils.runtime.context``, which only imports inside Fabric; outside
it every Fabric field and the user read ``None``. Workspace, item and
activity ids are read from the run context first and from the ``trident.*``
settings only when it lacks them (a Spark Job Definition has no ``trident.*``
ids). The user comes from the run context only: ``sparkUser()`` names the
service account, not the person.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import logging
import platform
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from weevr.model.telemetry import TelemetryConfig
from weevr.telemetry.environment import (
    ExecutorSizing,
    FabricRunContext,
    RunEnvironment,
    RunUser,
    SparkRuntime,
)
from weevr.telemetry.redaction import Redactor, mask_embedded_secrets

logger = logging.getLogger(__name__)

CURATED_SPARK_CONF: tuple[str, ...] = (
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.files.maxPartitionBytes",
    "spark.databricks.delta.optimizeWrite.enabled",
    "spark.microsoft.delta.optimizeWrite.enabled",
    "spark.databricks.delta.autoCompact.enabled",
    "spark.sql.parquet.vorder.default",
    "spark.microsoft.delta.targetFileSize.adaptive.enabled",
    "spark.microsoft.delta.optimize.fast.enabled",
    "parquet.block.size",
    "spark.synapse.vegas.useCache",
)
"""The Spark settings every run records, in this order (``RunEnvironment.spark_conf``).

Shuffle partitions, adaptive query execution with skew-join handling and
partition coalescing, the broadcast-join threshold, the file split size,
Delta optimize write (both the open-source and the Fabric key), auto compact,
V-Order, adaptive target file size, fast optimize, the Parquet block size and
the Fabric intelligent cache. A setting that is unset records ``None``;
``telemetry.spark_conf`` adds more. The record's shape (setting name to value
or ``None``) is the contract, not this list.
"""

ANSI_SETTING = "spark.sql.ansi.enabled"
"""The setting recorded at run start and at run end."""

_SIZING: Mapping[str, str] = {
    "driver_cores": "spark.driver.cores",
    "driver_memory": "spark.driver.memory",
    "executor_instances": "spark.executor.instances",
    "executor_cores": "spark.executor.cores",
    "executor_memory": "spark.executor.memory",
    "dynamic_allocation_enabled": "spark.dynamicAllocation.enabled",
    "dynamic_allocation_min_executors": "spark.dynamicAllocation.minExecutors",
    "dynamic_allocation_max_executors": "spark.dynamicAllocation.maxExecutors",
    "task_cpus": "spark.task.cpus",
}
""":class:`ExecutorSizing` field to the Spark setting it reads."""

_ALWAYS_REDACT = Redactor()
"""The full settings dump is redacted whatever the run's ``redact`` setting."""


def _expected_failure(exc: Exception) -> bool:
    """Whether a read failed the way a missing fact does: an unset setting, no module.

    Spark raises ``NoSuchElementException`` (``SparkNoSuchElementException``
    on Spark 4) for a setting that is unset; ``notebookutils`` does not
    import outside Fabric, nor ``delta-spark`` metadata where it is absent.
    """
    if isinstance(exc, ImportError):
        return True
    return any(cls.__name__.endswith("NoSuchElementException") for cls in type(exc).__mro__)


def _attempt[T](read: Callable[[], T], what: str) -> T | None:
    """``read()``, or ``None`` when it raises; an unexpected failure is logged at DEBUG.

    Args:
        read: The read.
        what: What it reads, named in the log line.
    """
    try:
        return read()
    except Exception as exc:  # every read is best-effort; nothing a session raises may escape
        if not _expected_failure(exc):
            logger.debug("Could not read %s for the run environment", what, exc_info=exc)
        return None


def _text(value: Any) -> str | None:
    """A read value as text: strings as they are, ``None`` for anything else or empty."""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str | int | float):
        return str(value) or None
    return None


def _flag(value: Any) -> bool | None:
    """A read value as a boolean: ``True``/``False`` or ``"true"``/``"false"``; else ``None``."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    return None


def _conf(spark: Any, key: str) -> str | None:
    """One Spark setting, or ``None`` when it is unset or cannot be read."""
    return _text(_attempt(lambda: spark.conf.get(key), key))


def read_ansi(spark: Any) -> bool | None:
    """Whether ``spark.sql.ansi.enabled`` is on.

    Args:
        spark: The Spark session.

    Returns:
        The setting, or ``None`` when it cannot be read.
    """
    return _flag(_conf(spark, ANSI_SETTING))


def _runtime_context() -> Mapping[str, Any]:
    """``notebookutils.runtime.context``; empty outside Fabric or when it cannot be read."""

    def read() -> Mapping[str, Any]:
        notebookutils = importlib.import_module("notebookutils")
        return dict(notebookutils.runtime.context)

    return _attempt(read, "the Fabric runtime context") or {}


def _delta_version() -> str | None:
    """The installed ``delta-spark`` version, or ``None``."""
    return _attempt(lambda: importlib.metadata.version("delta-spark"), "the Delta version")


def _spark_runtime(spark: Any) -> SparkRuntime:
    """The Spark application and runtime facts of ``spark``."""
    return SparkRuntime(
        application_id=_conf(spark, "spark.app.id"),
        spark_version=_text(_attempt(lambda: spark.version, "the Spark version")),
        delta_version=_delta_version(),
        python_version=platform.python_version(),
        image=_conf(spark, "spark.synapse.vhd.name"),
        native_enabled=_flag(_conf(spark, "spark.native.enabled")),
        resource_profile=_conf(spark, "spark.fabric.resourceProfile"),
        ansi_enabled_at_start=read_ansi(spark),
    )


def _fabric_context(spark: Any, context: Mapping[str, Any]) -> FabricRunContext:
    """The Fabric run context: the runtime context first, ``trident.*`` for missing ids."""

    def pick(key: str, fallback: str | None = None) -> str | None:
        found = _text(context.get(key))
        if found is None and fallback is not None:
            return _conf(spark, fallback)
        return found

    return FabricRunContext(
        workspace_id=pick("currentWorkspaceId", "trident.workspace.id"),
        workspace_name=pick("currentWorkspaceName", "trident.workspace.name"),
        item_id=pick("currentNotebookId", "trident.artifact.id"),
        item_name=pick("currentNotebookName"),
        is_for_interactive=_flag(context.get("isForInteractive")),
        is_for_pipeline=_flag(context.get("isForPipeline")),
        activity_id=pick("activityId", "trident.activity.id"),
        current_run_id=pick("currentRunId"),
        parent_run_id=pick("parentRunId"),
        root_run_id=pick("rootRunId"),
    )


def _user(context: Mapping[str, Any]) -> RunUser | None:
    """The running user from the runtime context; ``None`` when it names none."""
    user = RunUser(id=_text(context.get("userId")), name=_text(context.get("userName")))
    return user if user.id is not None or user.name is not None else None


def _settings(spark: Any, extra: Iterable[str]) -> dict[str, str | None]:
    """The curated settings, then ``extra`` not already among them, each read or ``None``."""
    names = list(dict.fromkeys([*CURATED_SPARK_CONF, *extra]))
    return {name: _conf(spark, name) for name in names}


def _all_settings(spark: Any) -> dict[str, str]:
    """Every Spark setting the session holds, redacted; empty when none can be read.

    The SparkContext's settings, overlaid by the session's runtime ones. A
    value under a sensitive name is masked whole; every other value has the
    credentials written inside it masked (:func:`mask_embedded_secrets`),
    such as a ``-Dpassword=`` JVM option or a connection string's key.
    """
    found: dict[str, str] = {}
    pairs = _attempt(lambda: list(spark.sparkContext.getConf().getAll()), "the Spark conf") or []
    runtime = _attempt(lambda: spark.conf.getAll, "the session's runtime conf")
    if isinstance(runtime, Mapping):
        pairs.extend(runtime.items())
    for pair in pairs:
        if isinstance(pair, tuple) and len(pair) == 2:
            key, value = _text(pair[0]), _text(pair[1])
            if key is not None and value is not None:
                found[key] = value
    redacted = _ALWAYS_REDACT.redact(dict(sorted(found.items())))
    return {key: mask_embedded_secrets(value) for key, value in redacted.items()}


def read_environment(
    spark: Any,
    *,
    spark_conf: Iterable[str] = (),
    conf_dump: bool = False,
    user_identity: bool = True,
) -> RunEnvironment:
    """Read a run's environment. Never raises.

    Args:
        spark: The Spark session.
        spark_conf: Settings to record beyond :data:`CURATED_SPARK_CONF`.
        conf_dump: Whether to record every setting (redacted).
        user_identity: Whether to record the running user.

    Returns:
        The environment; anything that could not be read is ``None``.
    """
    context = _runtime_context()
    return RunEnvironment(
        spark=_spark_runtime(spark),
        fabric=_fabric_context(spark, context),
        sizing=ExecutorSizing(**{field: _conf(spark, key) for field, key in _SIZING.items()}),
        spark_conf=_settings(spark, spark_conf),
        spark_conf_dump=_all_settings(spark) if conf_dump else None,
        user=_user(context) if user_identity else None,
    )


class RunEnvironmentRecorder:
    """One run's environment: read once when the config is known, finished when the run ends.

    Args:
        spark: The run's Spark session.
    """

    def __init__(self, spark: Any) -> None:
        """Bind the recorder to the run's session; nothing is read yet."""
        self._spark = spark
        self._started: RunEnvironment | None = None
        self._finished: RunEnvironment | None = None

    def start(
        self, settings: TelemetryConfig | None = None, *, debug: bool = False
    ) -> RunEnvironment:
        """Read the environment under the run's telemetry settings; later calls return it.

        Args:
            settings: The run's effective telemetry settings; ``None`` when
                its config did not load, which records no user (whether the
                config allows it is unknown).
            debug: Whether the run is at ``debug``, which records every
                setting like ``telemetry.spark_conf_dump``.

        Returns:
            The environment as the run started.
        """
        if self._started is None:
            self._started = self._read(settings, debug)
        return self._started

    def finish(self) -> RunEnvironment:
        """The environment with ``spark.sql.ansi.enabled`` read at run end; read once.

        Starts the recorder, with no settings, when it was not started.

        Returns:
            The run's final environment.
        """
        if self._finished is None:
            started = self.start()
            spark = started.spark.model_copy(update={"ansi_enabled_at_end": read_ansi(self._spark)})
            self._finished = started.model_copy(update={"spark": spark})
        return self._finished

    def _read(self, settings: TelemetryConfig | None, debug: bool) -> RunEnvironment:
        """Read under ``settings``; an empty environment if reading itself fails."""
        try:
            return read_environment(
                self._spark,
                spark_conf=(settings.spark_conf or []) if settings is not None else (),
                conf_dump=debug or (settings is not None and settings.spark_conf_dump),
                user_identity=settings is not None and settings.user_identity,
            )
        except Exception as exc:
            logger.debug("The run environment could not be read: %s", exc, exc_info=exc)
            return RunEnvironment()
