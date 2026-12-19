"""Fixtures for the protocol checks against the engine."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from pyspark.sql import SparkSession

from spark_helpers import build_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Generator[SparkSession, None, None]:
    """The local SparkSession the protocol checks share."""
    session = build_session(tmp_path_factory)
    yield session
    session.stop()
