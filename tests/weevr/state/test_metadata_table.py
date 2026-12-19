"""Spark integration tests for MetadataTableStore."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from weevr.errors.exceptions import StateError
from weevr.state.metadata_table import MetadataTableStore
from weevr.state.watermark import WatermarkState


class TestMetadataTableStoreInit:
    """Unit tests for MetadataTableStore constructor validation."""

    def test_rejects_backtick_in_path(self) -> None:
        with pytest.raises(StateError, match="backtick"):
            MetadataTableStore("/path/with`backtick/table")

    def test_accepts_normal_path(self) -> None:
        store = MetadataTableStore("/lakehouse/tables/watermarks")
        assert store.table_path == "/lakehouse/tables/watermarks"


class TestCreateRaceRecovery:
    """A failed create waits for a racing thread's commit, and only for that race."""

    RACE_ERROR = "[DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION] Cannot create table"

    @staticmethod
    def _store_failing_create(error: str) -> tuple[MetadataTableStore, MagicMock]:
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError(error)
        return MetadataTableStore("/lakehouse/tables/watermarks"), spark

    @pytest.mark.guarantee(
        "watermark.shared-store-first-use-succeeds",
        control="check once after a lost create race instead of waiting",
    )
    def test_waits_for_the_winner_to_commit(self) -> None:
        store, spark = self._store_failing_create(self.RACE_ERROR)
        with patch.object(store, "_table_exists", side_effect=[False, False, True]) as exists:
            store._ensure_table_exists(spark)
        assert exists.call_count == 3
        assert store._table_ensured

    def test_gives_up_when_the_table_never_appears(self) -> None:
        store, spark = self._store_failing_create(self.RACE_ERROR)
        with (
            patch("weevr.state.metadata_table._CREATE_RACE_WAIT_SECONDS", 0.05),
            patch("weevr.state.metadata_table._CREATE_RACE_POLL_SECONDS", 0.01),
            patch.object(store, "_table_exists", return_value=False),
            pytest.raises(StateError, match="not empty"),
        ):
            store._ensure_table_exists(spark)
        assert not store._table_ensured

    def test_logs_the_wait(self, caplog: pytest.LogCaptureFixture) -> None:
        store, spark = self._store_failing_create(self.RACE_ERROR)
        with (
            caplog.at_level("INFO", logger="weevr.state.metadata_table"),
            patch.object(store, "_table_exists", return_value=True),
        ):
            store._ensure_table_exists(spark)
        assert store.table_path in caplog.text

    def test_other_create_failures_are_checked_once(self) -> None:
        store, spark = self._store_failing_create("storage unavailable")
        with (
            patch.object(store, "_table_exists", return_value=False) as exists,
            pytest.raises(StateError, match="watermark table") as raised,
        ):
            store._ensure_table_exists(spark)
        exists.assert_called_once()
        assert "not empty" not in raised.value.message


@pytest.mark.spark
class TestMetadataTableStore:
    """Integration tests for MetadataTableStore with real Delta tables."""

    def test_auto_creates_table(self, spark: SparkSession, tmp_delta_path) -> None:
        """Writing to a non-existent table path auto-creates the table."""
        path = tmp_delta_path("wm_autocreate")
        store = MetadataTableStore(path)

        state = WatermarkState(
            thread_name="t1",
            watermark_column="updated_at",
            watermark_type="timestamp",
            last_value="2024-01-01T00:00:00",
            last_updated=datetime(2024, 6, 1, tzinfo=UTC),
        )
        store.write(spark, state)

        # Table should now exist and be readable
        df = spark.read.format("delta").load(path)
        assert df.count() == 1

    def test_write_read_roundtrip(self, spark: SparkSession, tmp_delta_path) -> None:
        """Write state then read it back — values must match."""
        path = tmp_delta_path("wm_roundtrip")
        store = MetadataTableStore(path)

        written = WatermarkState(
            thread_name="thread_a",
            watermark_column="ts",
            watermark_type="timestamp",
            last_value="2024-06-15T12:00:00",
            last_updated=datetime(2024, 6, 15, 12, 0, 0, tzinfo=UTC),
            run_id="run-001",
        )
        store.write(spark, written)

        result = store.read(spark, "thread_a")
        assert result is not None
        assert result.thread_name == "thread_a"
        assert result.watermark_column == "ts"
        assert result.watermark_type == "timestamp"
        assert result.last_value == "2024-06-15T12:00:00"
        assert result.run_id == "run-001"

    def test_update_existing(self, spark: SparkSession, tmp_delta_path) -> None:
        """Writing a second state for the same thread updates the existing row."""
        path = tmp_delta_path("wm_update")
        store = MetadataTableStore(path)

        first = WatermarkState(
            thread_name="t1",
            watermark_column="id",
            watermark_type="int",
            last_value="100",
            last_updated=datetime(2024, 1, 1, tzinfo=UTC),
        )
        store.write(spark, first)

        second = WatermarkState(
            thread_name="t1",
            watermark_column="id",
            watermark_type="int",
            last_value="200",
            last_updated=datetime(2024, 2, 1, tzinfo=UTC),
        )
        store.write(spark, second)

        result = store.read(spark, "t1")
        assert result is not None
        assert result.last_value == "200"

        # Should still be exactly one row for this thread
        df = spark.read.format("delta").load(path)
        assert df.filter("thread_name = 't1'").count() == 1

    def test_read_nonexistent_thread(self, spark: SparkSession, tmp_delta_path) -> None:
        """Reading state for a thread that was never written returns None."""
        path = tmp_delta_path("wm_nonexistent")
        store = MetadataTableStore(path)

        # Write one thread so the table exists
        state = WatermarkState(
            thread_name="exists",
            watermark_column="col",
            watermark_type="date",
            last_value="2024-01-01",
            last_updated=datetime(2024, 1, 1, tzinfo=UTC),
        )
        store.write(spark, state)

        result = store.read(spark, "does_not_exist")
        assert result is None

    def test_multiple_threads_isolated(self, spark: SparkSession, tmp_delta_path) -> None:
        """Multiple threads in the same table are isolated from each other."""
        path = tmp_delta_path("wm_multi")
        store = MetadataTableStore(path)

        for name, val in [("thread_x", "10"), ("thread_y", "20")]:
            store.write(
                spark,
                WatermarkState(
                    thread_name=name,
                    watermark_column="seq",
                    watermark_type="long",
                    last_value=val,
                    last_updated=datetime(2024, 1, 1, tzinfo=UTC),
                ),
            )

        x = store.read(spark, "thread_x")
        y = store.read(spark, "thread_y")
        assert x is not None and x.last_value == "10"
        assert y is not None and y.last_value == "20"


@pytest.mark.spark
class TestEnsureDdlOnce:
    """The ensure-DDL runs at most once per store instance."""

    def test_ddl_once_across_reads_and_writes(
        self, spark: SparkSession, tmp_delta_path, monkeypatch
    ) -> None:
        path = tmp_delta_path("wm_ddl_once")
        store = MetadataTableStore(path)
        calls = {"ddl": 0}
        real_sql = spark.sql

        def counting_sql(query, *args, **kwargs):
            if "CREATE TABLE IF NOT EXISTS" in query:
                calls["ddl"] += 1
            return real_sql(query, *args, **kwargs)

        monkeypatch.setattr(spark, "sql", counting_sql)

        state = WatermarkState(
            thread_name="t1",
            watermark_column="ts",
            watermark_type="timestamp",
            last_value="2024-01-01T00:00:00",
            last_updated=datetime(2024, 6, 1, tzinfo=UTC),
        )
        assert store.read(spark, "t1") is None
        store.write(spark, state)
        assert store.read(spark, "t1") is not None
        store.write(spark, state)

        assert calls["ddl"] == 1

    def test_fresh_instance_still_creates_table(self, spark: SparkSession, tmp_delta_path) -> None:
        """The once-guard is per instance — a new store still ensures."""
        path = tmp_delta_path("wm_ddl_fresh")
        first = MetadataTableStore(path)
        state = WatermarkState(
            thread_name="t1",
            watermark_column="ts",
            watermark_type="timestamp",
            last_value="2024-01-01T00:00:00",
            last_updated=datetime(2024, 6, 1, tzinfo=UTC),
        )
        first.write(spark, state)

        second = MetadataTableStore(path)
        assert second.read(spark, "t1") is not None


@pytest.mark.spark
class TestConcurrentTableCreation:
    """Threads sharing a fresh store path all create it successfully."""

    def test_concurrent_first_use_succeeds(self, spark, tmp_path):
        import threading

        path = str(tmp_path / "shared_wm")
        barrier = threading.Barrier(4)
        errors: list[Exception] = []

        def create() -> None:
            barrier.wait()
            try:
                MetadataTableStore(path)._ensure_table_exists(spark)
            except Exception as exc:  # collected and asserted below
                errors.append(exc)

        workers = [threading.Thread(target=create) for _ in range(4)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()

        assert errors == []
        assert spark.read.format("delta").load(path).columns[0] == "thread_name"

    def test_create_failure_with_table_present_is_success(self, spark, tmp_path):
        from unittest.mock import patch

        store = MetadataTableStore(str(tmp_path / "lost_race"))
        real_sql = spark.sql

        def create_then_fail(statement: str) -> None:
            real_sql(statement)
            raise RuntimeError("lost the create race")

        with patch.object(spark, "sql", side_effect=create_then_fail):
            store._ensure_table_exists(spark)

        assert store._table_ensured

    def test_create_failure_without_table_raises_state_error(self, spark, tmp_path):
        from unittest.mock import patch

        from weevr.errors import StateError

        store = MetadataTableStore(str(tmp_path / "never_created"))
        with (
            patch.object(spark, "sql", side_effect=RuntimeError("storage unavailable")),
            pytest.raises(StateError, match="watermark table"),
        ):
            store._ensure_table_exists(spark)
