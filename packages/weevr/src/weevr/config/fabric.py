"""Fabric runtime context provider."""

import logging
from typing import Any

from pyspark.sql import SparkSession

from weevr.config.connection_registry import SessionSeed
from weevr.config.run_store import DEFAULT_LAKEHOUSE

logger = logging.getLogger(__name__)


def build_fabric_context(spark: SparkSession) -> dict[str, str | None]:
    """Extract ${fabric.*} variables from spark.conf.

    Reads trident.* properties from spark.conf to provide
    Fabric runtime context for variable resolution.

    Returns dict with keys: fabric.workspace_id, fabric.lakehouse_id,
    fabric.workspace_name. Values are None if the property is not set.
    """
    ctx = {
        "fabric.workspace_id": _safe_get(spark, "trident.workspace.id"),
        "fabric.lakehouse_id": _safe_get(spark, "trident.lakehouse.id"),
        "fabric.workspace_name": _safe_get(spark, "trident.workspace.name"),
    }
    resolved = {k: v for k, v in ctx.items() if v is not None}
    if resolved:
        logger.info("Fabric context resolved: %s", ", ".join(resolved))
    return ctx


def build_session_seed(
    spark: SparkSession, *, workspace: str | None = None, lakehouse: str | None = None
) -> SessionSeed | None:
    """The run's session values for the connection registry.

    The attached lakehouse (``trident.workspace.id`` / ``trident.lakehouse.id``)
    wins; without one, ``workspace`` and ``lakehouse`` (the ``Context``
    arguments) seed the ``default`` connection when both are given.

    Args:
        spark: The active session.
        workspace: The ``Context(workspace=...)`` argument.
        lakehouse: The ``Context(lakehouse=...)`` argument.

    Returns:
        The seed, or ``None`` when neither the session nor the arguments give
        both a workspace and a lakehouse.
    """
    session_workspace = _safe_get(spark, "trident.workspace.id")
    session_lakehouse = _safe_get(spark, "trident.lakehouse.id")
    if session_workspace is not None and session_lakehouse is not None:
        return SessionSeed(workspace=session_workspace, lakehouse=session_lakehouse)
    if workspace is not None and lakehouse is not None:
        return SessionSeed(workspace=workspace, lakehouse=lakehouse)
    return None


def lakehouse_has_schemas(spark: SparkSession, base: str) -> bool | None:
    """Whether the lakehouse at a Run Store base has schemas, or ``None`` when unknown.

    A schema-enabled lakehouse holds its ``dbo`` schema as a ``Tables/dbo``
    folder (measured on Fabric, with and without tables in it); a lakehouse
    without schemas has none, unless it has a table named ``dbo``, which
    has a ``_delta_log`` and so gives no answer. The check asks the Hadoop
    FileSystem (up to three existence checks) and never raises.

    Args:
        spark: The active session.
        base: A Run Store base: an ``abfss://`` lakehouse, or the default
            lakehouse mount (``/lakehouse/default``, read as a local file).

    Returns:
        ``True`` with a ``Tables/dbo`` folder that is not a Delta table,
        ``False`` with ``Tables/`` but no ``dbo``, ``None`` for any other
        base, a base without ``Tables/`` (the mount outside a notebook, say),
        a ``dbo`` table, or a failure to ask.
    """
    if base == DEFAULT_LAKEHOUSE:
        uri = f"file:{base}"
    elif base.lower().startswith("abfss://"):
        uri = base
    else:
        return None
    return has_schema_folder(spark, uri)


def has_schema_folder(spark: SparkSession, uri: str) -> bool | None:
    """Whether ``uri`` holds a ``Tables/dbo`` schema; see :func:`lakehouse_has_schemas`.

    Args:
        spark: The active session.
        uri: A Hadoop FileSystem URI of the folder holding ``Tables/``.

    Returns:
        ``True`` or ``False`` when ``Tables/`` exists; ``None`` when it does
        not, when ``Tables/dbo`` is a Delta table, or when asking fails
        (logged at DEBUG).
    """
    try:
        jvm: Any = spark._jvm  # noqa: SLF001
        jsc: Any = spark._jsc  # noqa: SLF001
        tables = jvm.org.apache.hadoop.fs.Path(f"{uri}/Tables")
        fs = tables.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(tables):
            return None
        if not fs.exists(jvm.org.apache.hadoop.fs.Path(f"{uri}/Tables/dbo")):
            return False
        if fs.exists(jvm.org.apache.hadoop.fs.Path(f"{uri}/Tables/dbo/_delta_log")):
            return None
        return True
    except Exception:
        logger.debug("Could not tell whether '%s' has schemas", uri, exc_info=True)
        return None


def _safe_get(spark: SparkSession, key: str) -> str | None:
    """Read a spark.conf property, returning None if not set or not a non-empty string."""
    try:
        value = spark.conf.get(key)
        return value if isinstance(value, str) and value else None
    except Exception:
        logger.debug("spark.conf key '%s' not available", key, exc_info=True)
        return None
