"""The run environment: where a run ran, on what, and as whom.

A :class:`RunEnvironment` is read once per run by the engine
(``weevr.engine.environment``) and carried on the run's ``run_started``
record, its :class:`~weevr.telemetry.tree.RunTelemetry` (typed, and flattened
into the OTel ``Resource``) and its
:class:`~weevr.telemetry.summary.RunSummary`. It holds the facts support
cases start from: the Spark and runtime versions, the Fabric run context,
executor sizing, a curated map of Spark settings and the running user.

Every field is ``None`` when it could not be read; outside Fabric the Fabric
fields and the user are always ``None``. The Fabric run context is recorded,
never acted on.

Bounded facts become tier-1 attributes (:meth:`RunEnvironment.bounded_attributes`):
allowed on the root span and the ``Resource``. The maps (sizing, the Spark
settings, the full settings dump) are tier 2 and go on records only
(:meth:`RunEnvironment.record_attributes`).
"""

from __future__ import annotations

from typing import Any

from pydantic import ConfigDict

from weevr.model.base import FrozenBase


class _EnvironmentModel(FrozenBase):
    """Base of the environment models: frozen, and strict about unknown keys."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class SparkRuntime(_EnvironmentModel):
    """The Spark application and the runtime it runs on.

    Attributes:
        application_id: The Spark application id (``spark.app.id``).
        spark_version: The Spark version.
        delta_version: The installed Delta Lake (``delta-spark``) version.
        python_version: The Python version of the driver.
        image: The Fabric runtime image (``spark.synapse.vhd.name``).
        native_enabled: Whether the native execution engine is on
            (``spark.native.enabled``).
        resource_profile: The Fabric resource profile
            (``spark.fabric.resourceProfile``).
        ansi_enabled_at_start: ``spark.sql.ansi.enabled`` when the run
            started.
        ansi_enabled_at_end: ``spark.sql.ansi.enabled`` when the run ended.
    """

    application_id: str | None = None
    spark_version: str | None = None
    delta_version: str | None = None
    python_version: str | None = None
    image: str | None = None
    native_enabled: bool | None = None
    resource_profile: str | None = None
    ansi_enabled_at_start: bool | None = None
    ansi_enabled_at_end: bool | None = None


class FabricRunContext(_EnvironmentModel):
    """The Fabric run context (``notebookutils.runtime.context``). Recorded, never acted on.

    Attributes:
        workspace_id: The workspace the item runs in.
        workspace_name: That workspace's name.
        item_id: The notebook or Spark Job Definition that runs.
        item_name: That item's name; ``None`` in a Spark Job Definition.
        is_for_interactive: Whether the session is interactive.
        is_for_pipeline: Whether a pipeline started the run.
        activity_id: The Fabric activity id.
        current_run_id: The item run's id; ``None`` for a manual run.
        parent_run_id: The id of the run that started it.
        root_run_id: The id of the outermost run of the chain.
    """

    workspace_id: str | None = None
    workspace_name: str | None = None
    item_id: str | None = None
    item_name: str | None = None
    is_for_interactive: bool | None = None
    is_for_pipeline: bool | None = None
    activity_id: str | None = None
    current_run_id: str | None = None
    parent_run_id: str | None = None
    root_run_id: str | None = None


class ExecutorSizing(_EnvironmentModel):
    """Driver and executor sizing, as the Spark settings hold them (``"56g"``, ``"8"``).

    Attributes:
        driver_cores: ``spark.driver.cores``.
        driver_memory: ``spark.driver.memory``.
        executor_instances: ``spark.executor.instances``.
        executor_cores: ``spark.executor.cores``.
        executor_memory: ``spark.executor.memory``.
        dynamic_allocation_enabled: ``spark.dynamicAllocation.enabled``.
        dynamic_allocation_min_executors: ``spark.dynamicAllocation.minExecutors``.
        dynamic_allocation_max_executors: ``spark.dynamicAllocation.maxExecutors``.
        task_cpus: ``spark.task.cpus``.
    """

    driver_cores: str | None = None
    driver_memory: str | None = None
    executor_instances: str | None = None
    executor_cores: str | None = None
    executor_memory: str | None = None
    dynamic_allocation_enabled: str | None = None
    dynamic_allocation_min_executors: str | None = None
    dynamic_allocation_max_executors: str | None = None
    task_cpus: str | None = None


class RunUser(_EnvironmentModel):
    """The user or service principal the run runs as, from the Fabric run context.

    Attributes:
        id: Its object id.
        name: Its display name.
    """

    id: str | None = None
    name: str | None = None


class RunEnvironment(_EnvironmentModel):
    """Where a run ran, on what, and as whom.

    Attributes:
        spark: The Spark application and runtime.
        fabric: The Fabric run context; every field ``None`` outside Fabric.
        sizing: Driver and executor sizing.
        spark_conf: By setting name, its value or ``None`` when unset: the
            curated settings, then those ``telemetry.spark_conf`` adds.
        spark_conf_dump: Every Spark setting, redacted; ``None`` unless the
            run is at ``debug`` or ``telemetry.spark_conf_dump`` is on.
        user: The running user; ``None`` outside Fabric or when
            ``telemetry.user_identity`` is off.
    """

    spark: SparkRuntime = SparkRuntime()
    fabric: FabricRunContext = FabricRunContext()
    sizing: ExecutorSizing = ExecutorSizing()
    spark_conf: dict[str, str | None] = {}
    spark_conf_dump: dict[str, str] | None = None
    user: RunUser | None = None

    def bounded_attributes(self) -> dict[str, str | int | float | bool]:
        """The tier-1 attributes of the environment; facts that read ``None`` are left out.

        ``weevr.spark.ansi_enabled`` is the value at run start.

        Returns:
            Attribute name to value, for the root span and the ``Resource``.
        """
        spark, fabric, user = self.spark, self.fabric, self.user
        found: dict[str, Any] = {
            "weevr.spark.app_id": spark.application_id,
            "weevr.spark.version": spark.spark_version,
            "weevr.delta.version": spark.delta_version,
            "weevr.python.version": spark.python_version,
            "weevr.spark.image": spark.image,
            "weevr.spark.native_enabled": spark.native_enabled,
            "weevr.spark.resource_profile": spark.resource_profile,
            "weevr.spark.ansi_enabled": spark.ansi_enabled_at_start,
            "weevr.fabric.workspace.id": fabric.workspace_id,
            "weevr.fabric.workspace.name": fabric.workspace_name,
            "weevr.fabric.item.id": fabric.item_id,
            "weevr.fabric.item.name": fabric.item_name,
            "weevr.fabric.is_for_interactive": fabric.is_for_interactive,
            "weevr.fabric.is_for_pipeline": fabric.is_for_pipeline,
            "weevr.fabric.activity_id": fabric.activity_id,
            "weevr.fabric.run_id": fabric.current_run_id,
            "weevr.fabric.parent_run_id": fabric.parent_run_id,
            "weevr.fabric.root_run_id": fabric.root_run_id,
            "weevr.user.id": user.id if user is not None else None,
            "weevr.user.name": user.name if user is not None else None,
        }
        return {name: value for name, value in found.items() if value is not None}

    def record_attributes(self) -> dict[str, Any]:
        """The environment's attributes on a record: the bounded ones and the maps.

        Returns:
            :meth:`bounded_attributes`, plus ``weevr.spark.sizing``,
            ``weevr.spark.conf`` and, when dumped, ``weevr.spark.conf_dump``.
        """
        found: dict[str, Any] = {
            **self.bounded_attributes(),
            "weevr.spark.sizing": self.sizing.model_dump(),
            "weevr.spark.conf": dict(self.spark_conf),
        }
        if self.spark_conf_dump is not None:
            found["weevr.spark.conf_dump"] = dict(self.spark_conf_dump)
        return found
