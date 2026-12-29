"""Spark fixtures for weevr tests."""

from collections.abc import Generator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_helpers import ansi_on, build_session
from weevr.telemetry import defaults as default_sinks


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """With ANSI mode on, expect the tests marked ``ansi_dependent`` to fail.

    Strictly: one that passes fails the run, so a mark goes when its cause does.
    """
    if not ansi_on():
        return
    for item in items:
        if marker := item.get_closest_marker("ansi_dependent"):
            item.add_marker(pytest.mark.xfail(reason=marker.args[0], strict=True))


@pytest.fixture(autouse=True)
def _no_default_sinks(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run without the invocation's default sinks, unless the test is marked ``default_sinks``.

    Outside a notebook every run would otherwise print JSON lines to stdout
    and write run files and a history row to the project's Run Store, which
    most tests neither expect nor want to pay for. Tests of the defaults
    themselves opt back in with ``@pytest.mark.default_sinks``.
    """
    if request.node.get_closest_marker("default_sinks") is None:
        monkeypatch.setattr(default_sinks, "default_sink_names", tuple)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Generator[SparkSession, None, None]:
    """Session-scoped SparkSession with Delta Lake support (see ``build_session``)."""
    session = build_session(tmp_path_factory)
    yield session
    session.stop()


@pytest.fixture(params=["false", "true"], ids=["ansi-off", "ansi-on"])
def ansi(request: pytest.FixtureRequest, spark: SparkSession) -> Generator[str, None, None]:
    """Run the test with ANSI mode off, then on."""
    before = spark.conf.get("spark.sql.ansi.enabled") or "false"
    spark.conf.set("spark.sql.ansi.enabled", request.param)
    yield request.param
    spark.conf.set("spark.sql.ansi.enabled", before)


@pytest.fixture()
def spark_action_counter(monkeypatch) -> dict[str, int]:
    """Count Spark actions triggered through DataFrame methods.

    Wraps every DataFrame method that launches a job (collect, count,
    first, take, toPandas) and counts outermost invocations only —
    first() delegates to take() which delegates to collect(), and the
    depth guard keeps that chain from counting as three actions.

    Returns a dict whose "total" key holds the running action count.
    """
    from spark_helpers import dataframe_class

    DataFrame = dataframe_class()
    state = {"total": 0, "_depth": 0}

    def _make_wrapper(original):
        def wrapper(self, *args, **kwargs):
            state["_depth"] += 1
            if state["_depth"] == 1:
                state["total"] += 1
            try:
                return original(self, *args, **kwargs)
            finally:
                state["_depth"] -= 1

        return wrapper

    for method_name in ("collect", "count", "first", "take", "toPandas"):
        monkeypatch.setattr(DataFrame, method_name, _make_wrapper(getattr(DataFrame, method_name)))

    return state


@pytest.fixture()
def tmp_delta_path(tmp_path: Path):
    """Function-scoped factory for isolated Delta table paths.

    Returns a callable that produces unique subdirectory paths under tmp_path,
    ensuring each test gets its own isolated Delta table location.
    """

    def _make_path(name: str) -> str:
        table_path = tmp_path / name
        table_path.mkdir(parents=True, exist_ok=True)
        return str(table_path)

    return _make_path


@pytest.fixture(scope="module")
def module_delta_path(tmp_path_factory: pytest.TempPathFactory):
    """Module-scoped factory for Delta source paths shared across a module's tests.

    For read-only sources only: tests in the module share the table, so a test
    that writes to a path from this factory leaks into its neighbours. Targets
    and any table a test mutates belong in ``tmp_delta_path``.
    """
    root = tmp_path_factory.mktemp("module_delta")

    def _make_path(name: str) -> str:
        table_path = root / name
        table_path.mkdir(parents=True, exist_ok=True)
        return str(table_path)

    return _make_path


@pytest.fixture()
def job_counter(spark: SparkSession):
    """Count Spark jobs executed inside a ``with`` block.

    Uses the status tracker's known-job-id set, so it counts real JVM
    jobs — including those launched without a Python-side action call
    (writes, merges, observation-fulfilling actions). Complements
    ``spark_action_counter``, which counts only DataFrame API calls.

    Usage::

        with job_counter() as jc:
            df.write.format("delta").save(path)
        assert jc.jobs == expected
    """

    class _JobCount:
        def __enter__(self):
            tracker = spark.sparkContext.statusTracker()
            self._before = set(tracker.getJobIdsForGroup(None))
            return self

        def __exit__(self, *exc: object) -> bool:
            tracker = spark.sparkContext.statusTracker()
            self._after = set(tracker.getJobIdsForGroup(None))
            return False

        @property
        def jobs(self) -> int:
            return len(self._after - self._before)

    return _JobCount
