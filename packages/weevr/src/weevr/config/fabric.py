"""Fabric runtime context provider."""

import logging

from pyspark.sql import SparkSession

from weevr.config.connection_registry import SessionSeed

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
    arguments) seed the ``default`` connection when both are given. A session
    workspace with no lakehouse still fills connections that omit
    ``workspace``.

    Args:
        spark: The active session.
        workspace: The ``Context(workspace=...)`` argument.
        lakehouse: The ``Context(lakehouse=...)`` argument.

    Returns:
        The seed, or ``None`` when neither the session nor the arguments
        supply anything.
    """
    session_workspace = _safe_get(spark, "trident.workspace.id")
    session_lakehouse = _safe_get(spark, "trident.lakehouse.id")
    if session_lakehouse is not None:
        return SessionSeed(workspace=session_workspace, lakehouse=session_lakehouse)
    if workspace is not None and lakehouse is not None:
        return SessionSeed(workspace=workspace, lakehouse=lakehouse)
    if session_workspace is not None:
        return SessionSeed(workspace=session_workspace)
    return None


def _safe_get(spark: SparkSession, key: str) -> str | None:
    """Read a spark.conf property, returning None if not set or not a non-empty string."""
    try:
        value = spark.conf.get(key)
        return value if isinstance(value, str) and value else None
    except Exception:
        logger.debug("spark.conf key '%s' not available", key, exc_info=True)
        return None
