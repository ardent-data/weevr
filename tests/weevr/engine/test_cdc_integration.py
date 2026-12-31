"""Spark integration tests for CDC merge operations."""

from datetime import UTC, datetime
from typing import Any, Literal
from unittest.mock import MagicMock, patch

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_helpers import create_delta_table
from weevr.engine.executor import execute_thread
from weevr.errors.exceptions import ExecutionError, StateError
from weevr.model.load import CdcConfig, LoadConfig, WatermarkStoreConfig
from weevr.model.source import Source
from weevr.model.target import Target
from weevr.model.thread import Thread
from weevr.model.write import WriteConfig
from weevr.operations.readers import read_cdc_source
from weevr.operations.target_handle import TargetHandle
from weevr.operations.writers import (
    CDC_MARKS,
    CDC_REPLACE_COL,
    _reduce_to_latest_per_key,
    execute_cdc_merge,
)
from weevr.state.metadata_table import MetadataTableStore
from weevr.state.table_properties import TablePropertiesStore
from weevr.state.watermark import WatermarkState

pytestmark = pytest.mark.spark


def _make_cdc_watermark_thread(
    name: str,
    source_path: str,
    target_path: str,
    *,
    wm_store_path: str | None = None,
    watermark_inclusive: bool = False,
    store_type: Literal["table_properties", "metadata_table"] = "metadata_table",
    watermark_format: str | None = None,
) -> Thread:
    """Build a generic-CDC thread that composes with a watermark column.

    Uses ``mode=cdc`` with an explicit operation_column mapping and an
    AEDATTM-style timestamp watermark column.
    """
    if store_type == "metadata_table":
        assert wm_store_path is not None
        wm_store = WatermarkStoreConfig(type="metadata_table", table_path=wm_store_path)
    else:
        wm_store = WatermarkStoreConfig(type="table_properties")

    return Thread(
        name=name,
        config_version="2.0",
        sources={"main": Source(type="delta", alias=source_path)},
        steps=[],
        target=Target(path=target_path),
        write=WriteConfig(mode="merge", match_keys=["id"]),
        load=LoadConfig(
            mode="cdc",
            cdc=CdcConfig(
                operation_column="OPFLAG",
                insert_value="I",
                update_value="U",
                delete_value="D",
                on_delete="hard_delete",
            ),
            watermark_column="AEDATTM",
            watermark_type="timestamp",
            watermark_inclusive=watermark_inclusive,
            watermark_store=wm_store,
            watermark_format=watermark_format,
        ),
    )


class TestCdcGenericMerge:
    """CDC merge with generic (explicit) operation column."""

    def test_insert_update_delete(self, spark: SparkSession, tmp_delta_path) -> None:
        """Generic CDC with all three operation types applied correctly."""
        tgt = tmp_delta_path("cdc_iud_tgt")
        create_delta_table(
            spark,
            tgt,
            [
                {"id": 1, "name": "Alice"},
                {"id": 2, "name": "Bob"},
                {"id": 3, "name": "Charlie"},
            ],
        )

        cdc_df = spark.createDataFrame(
            [
                {"id": 4, "name": "Dave", "op": "I"},
                {"id": 2, "name": "Bobby", "op": "U"},
                {"id": 3, "name": "Charlie", "op": "D"},
            ]
        )

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config)

        assert counts["inserts"] == 1
        assert counts["updates"] == 1
        assert counts["deletes"] == 1

        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["name"] for r in result.collect()}
        assert rows[1] == "Alice"  # unchanged
        assert rows[4] == "Dave"  # inserted
        assert rows[2] == "Bobby"  # updated
        assert 3 not in rows  # hard deleted

    def test_first_cdc_write_creates_table(self, spark: SparkSession, tmp_delta_path) -> None:
        """First CDC write to non-existent target creates the table (excluding deletes)."""
        tgt = tmp_delta_path("cdc_first_tgt")

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alice", "op": "I"},
                {"id": 2, "name": "Bob", "op": "D"},
            ]
        )

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config)

        assert counts["inserts"] == 1
        # The target didn't exist, so the delete removed nothing
        assert counts["deletes"] == 0

        result = spark.read.format("delta").load(tgt)
        assert result.count() == 1
        assert result.collect()[0]["name"] == "Alice"


class TestCdcSoftDelete:
    """CDC with soft delete — delete rows get a flag column set."""

    def test_soft_delete_sets_flag(self, spark: SparkSession, tmp_delta_path) -> None:
        """on_delete=soft_delete sets the flag column instead of removing the row."""
        tgt = tmp_delta_path("cdc_soft_tgt")
        create_delta_table(
            spark,
            tgt,
            [
                {"id": 1, "name": "Alice", "is_deleted": False},
                {"id": 2, "name": "Bob", "is_deleted": False},
            ],
        )

        cdc_df = spark.createDataFrame([{"id": 2, "name": "Bob", "op": "D", "is_deleted": False}])

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="soft_delete",
        )
        write_config = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
        )

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r for r in result.collect()}
        assert result.count() == 2  # Row not physically removed
        assert rows[1]["is_deleted"] is False  # unchanged
        assert rows[2]["is_deleted"] is True  # soft deleted

    def test_hard_delete_removes_row(self, spark: SparkSession, tmp_delta_path) -> None:
        """on_delete=hard_delete physically removes the matching row."""
        tgt = tmp_delta_path("cdc_hard_tgt")
        create_delta_table(
            spark,
            tgt,
            [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}],
        )

        cdc_df = spark.createDataFrame([{"id": 2, "name": "Bob", "op": "D"}])

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="hard_delete",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        assert result.count() == 1
        assert result.collect()[0]["id"] == 1

    def test_soft_delete_active_value_on_insert_and_update(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """soft_delete_active_value is written to inserted/updated rows;
        delete op still sets soft_delete_value."""
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alice", "op": "U", "is_deleted": False},  # re-appears via update
                {"id": 2, "name": "Bobby", "op": "U", "is_deleted": False},  # normal update
                {"id": 3, "name": "Charlie", "op": "I", "is_deleted": False},  # new insert
                {"id": 4, "name": "Dave", "op": "D", "is_deleted": False},  # soft-delete
            ]
        )

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="soft_delete",
        )
        write_config = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
            soft_delete_value=True,
            soft_delete_active_value=False,
        )

        # id=4 doesn't exist in target — create it first so the merge sees it as a target row
        from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

        schema = StructType(
            [
                StructField("id", LongType()),
                StructField("name", StringType()),
                StructField("is_deleted", BooleanType(), nullable=True),
            ]
        )
        tgt2 = tmp_delta_path("cdc_sd_default_tgt2")
        create_delta_table(
            spark,
            tgt2,
            [
                {"id": 1, "name": "Alice", "is_deleted": True},
                {"id": 2, "name": "Bob", "is_deleted": False},
                {"id": 4, "name": "Dave", "is_deleted": False},
            ],
            schema=schema,
        )

        execute_cdc_merge(spark, cdc_df, tgt2, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt2)
        rows = {r["id"]: r for r in result.collect()}
        # id=1 updated: soft_delete_active_value resets the flag to False
        assert rows[1]["is_deleted"] is False
        # id=2 updated normally: soft_delete_active_value written
        assert rows[2]["is_deleted"] is False
        # id=3 inserted: soft_delete_active_value written
        assert rows[3]["is_deleted"] is False
        # id=4 soft-deleted: soft_delete_value (True) written
        assert rows[4]["is_deleted"] is True

    def test_same_commit_replacement_keeps_row_active(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A same-commit delete and insert on a soft-delete target replace the row, active."""
        tgt = tmp_delta_path("cdc_sd_replace_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "is_deleted": False}])
        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alice", "_change_type": "delete", "_commit_version": 5},
                {"id": 1, "name": "Alicia", "_change_type": "insert", "_commit_version": 5},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="soft_delete")
        write_config = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
            soft_delete_value=True,
            soft_delete_active_value=False,
        )

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        rows = [
            (r["id"], r["name"], r["is_deleted"])
            for r in spark.read.format("delta").load(tgt).collect()
        ]
        assert rows == [(1, "Alicia", False)]


class TestCdcInsertOnly:
    """CDC with insert-only operations (no update/delete values)."""

    def test_insert_only_cdc(self, spark: SparkSession, tmp_delta_path) -> None:
        """CDC with only insert_value inserts new rows, ignores existing."""
        tgt = tmp_delta_path("cdc_ins_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "val": "a"}])

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "val": "a_updated", "op": "I"},
                {"id": 2, "val": "b", "op": "I"},
            ]
        )

        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config)

        # id=1 already exists, so its insert changes nothing and isn't counted
        assert counts["inserts"] == 1
        result = spark.read.format("delta").load(tgt)
        assert result.count() == 2


class TestCdcMultiChangeWindowGeneric:
    """Generic CDC windows with multiple changes per key reduce by watermark order."""

    @staticmethod
    def _config() -> tuple[CdcConfig, WriteConfig, LoadConfig]:
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="hard_delete",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])
        load_config = LoadConfig(
            mode="cdc",
            cdc=cdc_config,
            watermark_column="seq",
            watermark_type="int",
        )
        return cdc_config, write_config, load_config

    @pytest.mark.guarantee(
        "cdc.latest-change-per-key-wins",
        control="order each key's changes oldest first",
    )
    def test_reverse_order_updates_latest_watermark_wins(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """The row with the greater watermark wins regardless of DataFrame order."""
        tgt = tmp_delta_path("gen_mc_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Cara", "op": "U", "seq": 2},
                {"id": 1, "name": "Bea", "op": "U", "seq": 1},
            ]
        )
        cdc_config, write_config, load_config = self._config()

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert counts["updates"] == 1
        result = spark.read.format("delta").load(tgt)
        assert result.collect()[0]["name"] == "Cara"

    def test_delete_first_in_frame_still_terminal(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """update then delete (by watermark) removes the row even when the
        delete row appears first in the DataFrame."""
        tgt = tmp_delta_path("gen_ud_tgt")
        create_delta_table(
            spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}, {"id": 2, "name": "Bob", "seq": 0}]
        )

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Bea", "op": "D", "seq": 2},
                {"id": 1, "name": "Bea", "op": "U", "seq": 1},
            ]
        )
        cdc_config, write_config, load_config = self._config()

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        result = spark.read.format("delta").load(tgt)
        assert {r["id"] for r in result.collect()} == {2}

    @pytest.mark.guarantee(
        "cdc.latest-change-per-key-wins",
        control="reverse operation precedence at a tie",
    )
    def test_watermark_tie_delete_wins(self, spark: SparkSession, tmp_delta_path) -> None:
        """Equal watermark values resolve by op precedence: delete is terminal."""
        tgt = tmp_delta_path("gen_tie_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Bea", "op": "U", "seq": 5},
                {"id": 1, "name": "Bea", "op": "D", "seq": 5},
            ]
        )
        cdc_config, write_config, load_config = self._config()

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        result = spark.read.format("delta").load(tgt)
        assert result.count() == 0

    def test_first_write_reduces_to_one_row_per_key(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """First write of a multi-change window creates one row per key at final state."""
        tgt = tmp_delta_path("gen_fw_tgt")

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "A", "op": "I", "seq": 1},
                {"id": 1, "name": "B", "op": "U", "seq": 2},
            ]
        )
        cdc_config, write_config, load_config = self._config()

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["name"] for r in result.collect()}
        assert rows == {1: "B"}

    def test_null_watermark_row_raises(self, spark: SparkSession, tmp_delta_path) -> None:
        """A NULL ordering value in the window fails loudly instead of mis-ranking."""
        tgt = tmp_delta_path("gen_null_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])

        cdc_df = spark.createDataFrame(
            [(1, "Bea", "U", 1), (1, "Cara", "U", None)],
            "id INT, name STRING, op STRING, seq INT",
        )
        cdc_config, write_config, load_config = self._config()

        with pytest.raises(ExecutionError, match="seq"):
            execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

    def test_composite_match_keys_reduce_independently(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Reduction partitions by the full composite key, not a prefix of it."""
        tgt = tmp_delta_path("gen_comp_tgt")
        create_delta_table(
            spark,
            tgt,
            [
                {"id": 1, "region": "east", "name": "A", "seq": 0},
                {"id": 1, "region": "west", "name": "B", "seq": 0},
            ],
        )

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "region": "east", "name": "A2", "op": "U", "seq": 2},
                {"id": 1, "region": "east", "name": "A1", "op": "U", "seq": 1},
                {"id": 1, "region": "west", "name": "B1", "op": "U", "seq": 1},
            ]
        )
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="hard_delete",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id", "region"])
        load_config = LoadConfig(
            mode="cdc", cdc=cdc_config, watermark_column="seq", watermark_type="int"
        )

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert counts["updates"] == 2
        result = spark.read.format("delta").load(tgt)
        rows = {(r["id"], r["region"]): r["name"] for r in result.collect()}
        assert rows == {(1, "east"): "A2", (1, "west"): "B1"}

    @pytest.mark.guarantee(
        "cdc.latest-change-per-key-wins",
        control="order each key's changes oldest first",
    )
    def test_formatted_watermark_orders_multi_change_window(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A string watermark with watermark_format orders same-key changes correctly."""
        tgt = tmp_delta_path("gen_fmt_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "chg_dt": "20260101"}])

        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Cara", "op": "U", "chg_dt": "20260302"},
                {"id": 1, "name": "Bea", "op": "U", "chg_dt": "20260301"},
            ]
        )
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete="hard_delete",
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])
        load_config = LoadConfig(
            mode="cdc",
            cdc=cdc_config,
            watermark_column="chg_dt",
            watermark_type="date",
            watermark_format="yyyyMMdd",
        )

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        result = spark.read.format("delta").load(tgt)
        assert result.collect()[0]["name"] == "Cara"


class TestCdcDeltaCdf:
    """CDC with Delta Change Data Feed preset."""

    @staticmethod
    def _enable_cdf(spark: SparkSession, path: str) -> None:
        """Enable Change Data Feed on an existing Delta table."""
        spark.sql(
            f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )

    def test_cdf_reads_changes(self, spark: SparkSession, tmp_delta_path) -> None:
        """Delta CDF preset reads insert/update/delete changes from CDF."""
        from weevr.model.source import Source

        src = tmp_delta_path("cdf_src")

        # Create source table and enable CDF
        create_delta_table(spark, src, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
        self._enable_cdf(spark, src)

        # Record the version after enabling CDF
        initial_version = (
            DeltaTable.forPath(spark, src).history(1).select("version").collect()[0]["version"]
        )

        # Write changes — these will be captured in CDF
        dt = DeltaTable.forPath(spark, src)
        # Update id=2
        dt.update(condition="id = 2", set={"name": "'Bobby'"})
        # Delete id=1
        dt.delete(condition="id = 1")
        # Insert id=3
        spark.createDataFrame([{"id": 3, "name": "Charlie"}]).write.format("delta").mode(
            "append"
        ).save(src)

        # Read CDF changes starting after our initial version
        source = Source(type="delta", alias=src)
        cdc_config = CdcConfig(preset="delta_cdf")
        cdf_df, _ = read_cdc_source(spark, source, cdc_config, last_version=initial_version)

        # Verify CDF columns present
        assert "_change_type" in cdf_df.columns
        assert "_commit_version" in cdf_df.columns

        # Verify we got change rows
        change_types = {r["_change_type"] for r in cdf_df.collect()}
        assert "update_postimage" in change_types
        assert "delete" in change_types
        assert "insert" in change_types

    def test_cdf_merge_end_to_end(self, spark: SparkSession, tmp_delta_path) -> None:
        """Delta CDF preset end-to-end: read CDF changes and merge to target."""
        from weevr.model.source import Source

        src = tmp_delta_path("cdf_e2e_src")
        tgt = tmp_delta_path("cdf_e2e_tgt")

        # Create source and target
        create_delta_table(spark, src, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
        self._enable_cdf(spark, src)

        initial_version = (
            DeltaTable.forPath(spark, src).history(1).select("version").collect()[0]["version"]
        )

        # Make changes in source
        dt = DeltaTable.forPath(spark, src)
        dt.update(condition="id = 2", set={"name": "'Bobby'"})

        # Read CDF
        source = Source(type="delta", alias=src)
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        cdf_df, _ = read_cdc_source(spark, source, cdc_config, last_version=initial_version)

        # Merge CDF changes to target
        write_config = WriteConfig(mode="merge", match_keys=["id"])
        counts = execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        assert counts["updates"] == 1

        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["name"] for r in result.collect()}
        assert rows[2] == "Bobby"
        assert rows[1] == "Alice"  # unchanged


class TestCdcMultiChangeWindowCdf:
    """CDF windows with multiple changes per key reduce to final state."""

    @staticmethod
    def _enable_cdf(spark: SparkSession, path: str) -> None:
        spark.sql(
            f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )

    @pytest.mark.guarantee(
        "cdc.latest-change-per-key-wins",
        control="order each key's changes oldest first",
    )
    def test_two_updates_one_key_merge_to_final_state(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Two updates to one key between runs merge cleanly to the later state."""
        src = tmp_delta_path("cdf_mc_src")
        tgt = tmp_delta_path("cdf_mc_tgt")

        create_delta_table(spark, src, [{"id": 1, "name": "Alice"}])
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])
        self._enable_cdf(spark, src)

        initial_version = (
            DeltaTable.forPath(spark, src).history(1).select("version").collect()[0]["version"]
        )

        dt = DeltaTable.forPath(spark, src)
        dt.update(condition="id = 1", set={"name": "'Bea'"})
        dt.update(condition="id = 1", set={"name": "'Cara'"})

        source = Source(type="delta", alias=src)
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        cdf_df, _ = read_cdc_source(spark, source, cdc_config, last_version=initial_version)

        write_config = WriteConfig(mode="merge", match_keys=["id"])
        counts = execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        assert counts["updates"] == 1
        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["name"] for r in result.collect()}
        assert rows[1] == "Cara"

    def test_update_then_delete_removes_row(self, spark: SparkSession, tmp_delta_path) -> None:
        """An update followed by a delete in one window removes the row."""
        tgt = tmp_delta_path("cdf_ud_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])

        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Bea", "_change_type": "update_postimage", "_commit_version": 5},
                {"id": 1, "name": "Bea", "_change_type": "delete", "_commit_version": 6},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        ids = {r["id"] for r in result.collect()}
        assert ids == {2}

    def test_insert_update_delete_nets_absent(self, spark: SparkSession, tmp_delta_path) -> None:
        """insert + update + delete for one key in one window nets to no row."""
        tgt = tmp_delta_path("cdf_iud_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [
                {"id": 9, "name": "New", "_change_type": "insert", "_commit_version": 5},
                {
                    "id": 9,
                    "name": "Newer",
                    "_change_type": "update_postimage",
                    "_commit_version": 6,
                },
                {"id": 9, "name": "Newer", "_change_type": "delete", "_commit_version": 7},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        ids = {r["id"] for r in result.collect()}
        assert ids == {1}

    @pytest.mark.guarantee(
        "cdc.delete-then-insert-replaces",
        control="drop the insert's priority over a delete at the same position",
    )
    def test_same_commit_delete_and_insert_replace_the_row(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A delete and an insert of one key in one commit (an overwrite) replace the row."""
        tgt = tmp_delta_path("cdf_tie_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])

        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alice", "_change_type": "delete", "_commit_version": 5},
                {"id": 1, "name": "Alice", "_change_type": "insert", "_commit_version": 5},
                {"id": 2, "name": "Bob", "_change_type": "delete", "_commit_version": 5},
                {"id": 2, "name": "Bea", "_change_type": "insert", "_commit_version": 5},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        assert {r["id"]: r["name"] for r in result.collect()} == {1: "Alice", 2: "Bea"}
        assert result.columns == ["id", "name"]
        # The row that was replaced by its own values is left as it is.
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    def test_same_commit_delete_and_insert_of_unheld_key_inserts(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A same-commit delete and insert of a key the target lacks inserts the row."""
        tgt = tmp_delta_path("cdf_tie_unheld_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [
                {"id": 7, "name": "Old", "_change_type": "delete", "_commit_version": 5},
                {"id": 7, "name": "New", "_change_type": "insert", "_commit_version": 5},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        assert {r["id"]: r["name"] for r in result.collect()} == {1: "Alice", 7: "New"}

    @pytest.mark.guarantee(
        "cdc.delete-then-insert-replaces",
        control="drop the insert's priority over a delete at the same position",
    )
    def test_upstream_overwrite_keeps_every_row(self, spark: SparkSession, tmp_delta_path) -> None:
        """A CDC target fed by a CDF source that is overwritten ends with the source's rows."""
        src = tmp_delta_path("cdf_ow_src")
        tgt = tmp_delta_path("cdf_ow_tgt")
        spark.createDataFrame([(1, "A"), (2, "B")], "id int, name string").write.format(
            "delta"
        ).option("delta.enableChangeDataFeed", "true").save(src)
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        load_config = LoadConfig(mode="cdc", cdc=cdc_config)
        write_config = WriteConfig(mode="merge", match_keys=["id"])
        source = Source(type="delta", alias=src)

        window, _ = read_cdc_source(
            spark, source, cdc_config, None, load_config=load_config, compute_hwm=False
        )
        execute_cdc_merge(spark, window, tgt, write_config, cdc_config, load_config=load_config)

        spark.createDataFrame([(1, "A"), (2, "B2")], "id int, name string").write.format(
            "delta"
        ).mode("overwrite").save(src)
        window, _ = read_cdc_source(
            spark, source, cdc_config, 0, load_config=load_config, compute_hwm=False
        )
        counts = execute_cdc_merge(
            spark, window, tgt, write_config, cdc_config, load_config=load_config
        )

        result = spark.read.format("delta").load(tgt)
        assert {r["id"]: r["name"] for r in result.collect()} == {1: "A", 2: "B2"}
        # The row that was replaced by its own values is left as it is.
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    def test_same_commit_replacement_on_first_write(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A first write of a same-commit delete and insert writes one row, no extra columns."""
        tgt = tmp_delta_path("cdf_tie_fw_tgt")

        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Old", "_change_type": "delete", "_commit_version": 5},
                {"id": 1, "name": "New", "_change_type": "insert", "_commit_version": 5},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        assert [(r["id"], r["name"]) for r in result.collect()] == [(1, "New")]
        assert result.columns == ["id", "name"]

    def test_same_commit_replacement_with_schema_evolution(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """An evolving merge adds the source's new columns but never the internal marker."""
        tgt = tmp_delta_path("cdf_tie_evolve_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [
                {
                    "id": 1,
                    "name": "Alice",
                    "tier": None,
                    "_change_type": "delete",
                    "_commit_version": 5,
                },
                {
                    "id": 1,
                    "name": "Alice",
                    "tier": "gold",
                    "_change_type": "insert",
                    "_commit_version": 5,
                },
            ],
            "id long, name string, tier string, _change_type string, _commit_version long",
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config, evolve=True)

        result = spark.read.format("delta").load(tgt)
        assert sorted(result.columns) == ["id", "name", "tier"]
        assert [(r["id"], r["tier"]) for r in result.collect()] == [(1, "gold")]

    def test_first_write_reduces_to_one_row_per_key(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """First write of a multi-change window creates one row per key at final state."""
        tgt = tmp_delta_path("cdf_fw_tgt")

        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "A", "_change_type": "insert", "_commit_version": 1},
                {"id": 1, "name": "B", "_change_type": "update_postimage", "_commit_version": 2},
                {"id": 2, "name": "X", "_change_type": "insert", "_commit_version": 1},
                {"id": 2, "name": "X", "_change_type": "delete", "_commit_version": 2},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        result = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["name"] for r in result.collect()}
        assert rows == {1: "B"}

    def test_counts_reflect_reduced_window(self, spark: SparkSession, tmp_delta_path) -> None:
        """Counts report the applied (reduced) operations, not raw window rows."""
        tgt = tmp_delta_path("cdf_cnt_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Bea", "_change_type": "update_postimage", "_commit_version": 5},
                {"id": 1, "name": "Cara", "_change_type": "update_postimage", "_commit_version": 6},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        assert counts["updates"] == 1
        result = spark.read.format("delta").load(tgt)
        assert result.collect()[0]["name"] == "Cara"

    def test_null_commit_version_raises_clear_error(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A NULL _commit_version value fails loudly instead of mis-ranking."""
        tgt = tmp_delta_path("cdf_nullcv_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [(1, "Bea", "update_postimage", 5), (1, "Cara", "update_postimage", None)],
            "id INT, name STRING, _change_type STRING, _commit_version INT",
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        with pytest.raises(ExecutionError, match="_commit_version"):
            execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

    def test_missing_commit_version_raises_clear_error(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A CDF frame without _commit_version fails with a named error."""
        tgt = tmp_delta_path("cdf_nocv_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])

        cdf_df = spark.createDataFrame(
            [{"id": 1, "name": "Bea", "_change_type": "update_postimage"}]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        with pytest.raises(ExecutionError, match="_commit_version"):
            execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)


class TestCdcWatermarkComposition:
    """End-to-end tests for generic CDC composed with watermark filter.

    Exercises the executor wiring: read_cdc_source returns the new HWM,
    the executor routes it through the existing save_watermark plumbing,
    and the next run reads only rows past the persisted HWM. Mirrors the
    pattern in test_watermark_integration.py.
    """

    def _seed_cdc_source(
        self, spark: SparkSession, path: str, rows: list[tuple[int, str, str]]
    ) -> None:
        df = spark.createDataFrame(
            [(rid, op, datetime.fromisoformat(ts)) for rid, op, ts in rows],
            "id INT, OPFLAG STRING, AEDATTM TIMESTAMP",
        )
        df.write.format("delta").mode("overwrite").save(path)

    def _append_cdc_rows(
        self, spark: SparkSession, path: str, rows: list[tuple[int, str, str]]
    ) -> None:
        df = spark.createDataFrame(
            [(rid, op, datetime.fromisoformat(ts)) for rid, op, ts in rows],
            "id INT, OPFLAG STRING, AEDATTM TIMESTAMP",
        )
        df.write.format("delta").mode("append").save(path)

    def test_steady_state_two_iterations_metadata_table(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Two-iteration steady state: second run reads strictly fewer rows."""
        src = tmp_delta_path("cdc_wm_src")
        tgt = tmp_delta_path("cdc_wm_tgt")
        wm = tmp_delta_path("cdc_wm_store")

        self._seed_cdc_source(
            spark,
            src,
            [
                (1, "I", "2026-01-01T10:00:00"),
                (2, "I", "2026-01-02T10:00:00"),
                (3, "U", "2026-01-03T10:00:00"),
            ],
        )

        thread = _make_cdc_watermark_thread("cdc_wm_t1", src, tgt, wm_store_path=wm)

        # First run reads all 3 rows
        result1 = execute_thread(spark, thread)
        assert result1.status == "success"

        store = MetadataTableStore(wm)
        state1 = store.read(spark, "cdc_wm_t1")
        assert state1 is not None
        assert "2026-01-03" in state1.last_value

        # Append new rows past the HWM
        self._append_cdc_rows(
            spark,
            src,
            [
                (4, "I", "2026-01-05T10:00:00"),
                (3, "D", "2026-01-06T10:00:00"),  # delete row carries timestamp
            ],
        )

        # Second run should narrow to only the appended rows
        result2 = execute_thread(spark, thread)
        assert result2.status == "success"
        assert result2.telemetry is not None
        assert result2.telemetry.rows_read == 2

        # HWM advanced past the delete row's timestamp (DEC-003)
        state2 = store.read(spark, "cdc_wm_t1")
        assert state2 is not None
        assert "2026-01-06" in state2.last_value

        # Target reflects the cumulative state: id=4 inserted, id=3 deleted.
        # The CDC merge strips OPFLAG from the written rows, so we only read ids.
        target_ids = {r["id"] for r in spark.read.format("delta").load(tgt).collect()}
        assert 4 in target_ids
        assert 3 not in target_ids  # hard-deleted by the D row in iteration 2

    def test_table_properties_backend(self, spark: SparkSession, tmp_delta_path) -> None:
        """table_properties watermark store works for CDC + watermark threads."""
        src = tmp_delta_path("cdc_wm_tp_src")
        tgt = tmp_delta_path("cdc_wm_tp_tgt")

        self._seed_cdc_source(
            spark,
            src,
            [
                (1, "I", "2026-01-01T10:00:00"),
                (2, "I", "2026-01-02T10:00:00"),
            ],
        )

        thread = _make_cdc_watermark_thread("cdc_wm_tp_t1", src, tgt, store_type="table_properties")

        # First run: reads both rows, persists HWM in target table properties
        result1 = execute_thread(spark, thread)
        assert result1.status == "success"

        # Append rows past the HWM
        self._append_cdc_rows(spark, src, [(3, "I", "2026-01-05T10:00:00")])

        # Second run: HWM read from target table properties, only the new row
        result2 = execute_thread(spark, thread)
        assert result2.status == "success"
        assert result2.telemetry is not None
        assert result2.telemetry.rows_read == 1

        target_rows = {r["id"] for r in spark.read.format("delta").load(tgt).collect()}
        assert target_rows == {1, 2, 3}

    def test_inclusive_filter_rereads_boundary_row(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """watermark_inclusive=True re-reads the boundary row on the second run."""
        src = tmp_delta_path("cdc_wm_incl_src")
        tgt = tmp_delta_path("cdc_wm_incl_tgt")
        wm = tmp_delta_path("cdc_wm_incl_store")

        self._seed_cdc_source(
            spark,
            src,
            [
                (1, "I", "2026-01-01T10:00:00"),
                (2, "I", "2026-01-02T10:00:00"),
            ],
        )

        thread = _make_cdc_watermark_thread(
            "cdc_wm_incl_t1", src, tgt, wm_store_path=wm, watermark_inclusive=True
        )

        # First run consumes both rows; HWM = max(AEDATTM) = 2026-01-02
        execute_thread(spark, thread)

        # Re-run with no new rows: inclusive >= filter re-reads the boundary
        result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.rows_read == 1

    def test_empty_window_leaves_prior_hwm_untouched(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """DEC-001: empty subsequent window does not overwrite the persisted HWM."""
        src = tmp_delta_path("cdc_wm_empty_src")
        tgt = tmp_delta_path("cdc_wm_empty_tgt")
        wm = tmp_delta_path("cdc_wm_empty_store")

        self._seed_cdc_source(
            spark,
            src,
            [
                (1, "I", "2026-01-01T10:00:00"),
                (2, "I", "2026-01-02T10:00:00"),
            ],
        )

        thread = _make_cdc_watermark_thread("cdc_wm_empty_t1", src, tgt, wm_store_path=wm)

        # First run captures HWM = 2026-01-02
        execute_thread(spark, thread)
        store = MetadataTableStore(wm)
        state_before = store.read(spark, "cdc_wm_empty_t1")
        assert state_before is not None
        prior_hwm = state_before.last_value

        # Re-run with no new rows: filtered window is empty, save_watermark
        # is not called, prior HWM stays in place.
        result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.telemetry is not None
        assert result.telemetry.rows_read == 0

        state_after = store.read(spark, "cdc_wm_empty_t1")
        assert state_after is not None
        assert state_after.last_value == prior_hwm

    def test_state_write_failure_leaves_prior_hwm_untouched(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A watermark-store write failure does not advance the persisted HWM
        and the next run reprocesses the same window idempotently.

        Two phases:
        1. First run succeeds and persists HWM for row 1.
        2. Second run adds row 2 to the source but the state-store write
           is patched to raise StateError. The data-layer merge still
           runs (that's the failure mode being exercised), but the HWM
           is not advanced.
        3. Third run (no patch) re-reads the same window, remerges row 2
           idempotently via match keys, and advances the HWM.
        """
        src = tmp_delta_path("cdc_wm_fail_src")
        tgt = tmp_delta_path("cdc_wm_fail_tgt")
        wm = tmp_delta_path("cdc_wm_fail_store")

        self._seed_cdc_source(
            spark,
            src,
            [(1, "I", "2026-01-01T10:00:00")],
        )

        thread = _make_cdc_watermark_thread("cdc_wm_fail_t1", src, tgt, wm_store_path=wm)

        # Phase 1: successful first run establishes prior HWM.
        execute_thread(spark, thread)
        store = MetadataTableStore(wm)
        prior_state = store.read(spark, "cdc_wm_fail_t1")
        assert prior_state is not None
        prior_hwm = prior_state.last_value

        # Append a second row so the next run has new work to do.
        self._append_cdc_rows(spark, src, [(2, "I", "2026-01-02T10:00:00")])

        # Phase 2: patch the state store write to simulate a failure after
        # the data-write succeeds. Preserve the real read so prior_state is
        # still loaded.
        real_store = MetadataTableStore(wm)
        with patch("weevr.engine.executor.resolve_store") as mock_resolve:
            mock_store = MagicMock()
            mock_store.read.side_effect = lambda s, name: real_store.read(s, name)
            mock_store.write.side_effect = StateError(
                "Simulated state write failure", thread_name="cdc_wm_fail_t1"
            )
            mock_resolve.return_value = mock_store

            with pytest.raises(StateError, match="Simulated state write failure"):
                execute_thread(spark, thread)

        # Persisted HWM unchanged.
        state_after_failure = store.read(spark, "cdc_wm_fail_t1")
        assert state_after_failure is not None
        assert state_after_failure.last_value == prior_hwm

        # Phase 3: rerun without the patch. The same filtered window is
        # reprocessed; CDC merge is idempotent on match keys so row 2 ends
        # up present exactly once, and the HWM advances.
        result = execute_thread(spark, thread)
        assert result.status == "success"

        state_after_recovery = store.read(spark, "cdc_wm_fail_t1")
        assert state_after_recovery is not None
        assert state_after_recovery.last_value != prior_hwm

        target_df = spark.read.format("delta").load(tgt).orderBy("id")
        ids = [row["id"] for row in target_df.collect()]
        assert ids == [1, 2]

    def _seed_string_ts_cdc_source(
        self, spark: SparkSession, path: str, rows: list[tuple[int, str, str]]
    ) -> None:
        """Seed a Delta source with AEDATTM as a STRING column (SAP-style)."""
        df = spark.createDataFrame(rows, "id INT, OPFLAG STRING, AEDATTM STRING")
        df.write.format("delta").mode("overwrite").save(path)

    def _append_string_ts_cdc_rows(
        self, spark: SparkSession, path: str, rows: list[tuple[int, str, str]]
    ) -> None:
        df = spark.createDataFrame(rows, "id INT, OPFLAG STRING, AEDATTM STRING")
        df.write.format("delta").mode("append").save(path)

    def test_watermark_format_round_trip_table_properties(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """End-to-end: SAP-style string AEDATTM with watermark_format set;
        HWM round-trips through table_properties; second run narrows.
        """
        src = tmp_delta_path("cdc_wm_fmt_src")
        tgt = tmp_delta_path("cdc_wm_fmt_tgt")

        self._seed_string_ts_cdc_source(
            spark,
            src,
            [
                (1, "I", "2026-01-01 10:00:00.12345Z"),
                (2, "I", "2026-01-02 10:00:00.12345Z"),
            ],
        )

        thread = _make_cdc_watermark_thread(
            "cdc_wm_fmt_t1",
            src,
            tgt,
            store_type="table_properties",
            watermark_format="yyyy-MM-dd HH:mm:ss.SSSSSX",
        )

        # First run: reads both rows, persists canonical-ISO HWM in target
        # table properties via the existing save_watermark path.
        result1 = execute_thread(spark, thread)
        assert result1.status == "success"
        assert result1.telemetry is not None
        assert result1.telemetry.rows_read == 2

        # Direct round-trip assertion: the HWM was persisted in canonical
        # ISO form (Python str of Spark Timestamp) — not the raw source
        # format. This locks DEC-005 independent of the second-run
        # behavioral proof below.
        tp_store = TablePropertiesStore(tgt)
        state1 = tp_store.read(spark, "cdc_wm_fmt_t1")
        assert state1 is not None
        assert state1.last_value.startswith("2026-01-02T10:00:00")
        assert state1.last_value.endswith("Z")  # canonical UTC instant
        assert state1.watermark_column == "AEDATTM"
        assert state1.watermark_type == "timestamp"

        # Append a row past the HWM and a row at the boundary that must be
        # excluded by the strict greater-than filter.
        self._append_string_ts_cdc_rows(
            spark,
            src,
            [
                (3, "I", "2026-01-02 10:00:00.12345Z"),  # boundary, excluded
                (4, "I", "2026-01-05 10:00:00.12345Z"),  # past HWM, included
                (2, "D", "2026-01-07 10:00:00.12345Z"),  # delete advances HWM
            ],
        )

        # Second run: HWM read from target table properties, only the rows
        # past the HWM are processed.
        result2 = execute_thread(spark, thread)
        assert result2.status == "success"
        assert result2.telemetry is not None
        assert result2.telemetry.rows_read == 2  # rows 4 and the delete

        # Target reflects cumulative state: id=4 inserted, id=2 deleted.
        target_ids = {r["id"] for r in spark.read.format("delta").load(tgt).collect()}
        assert 4 in target_ids
        assert 2 not in target_ids


@pytest.mark.spark
class TestCdcWindowBoundedness:
    """The change window is bounded by the read, so data-derived values hold."""

    def test_persisted_window_ignores_mid_run_commits(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        # The watermark version must derive from rows actually read. The
        # CDF read is lazy; it is bounded at the version captured when it
        # was built, so a commit landing mid-run can't widen the window.
        from pyspark import StorageLevel
        from pyspark.sql import functions as F

        src = tmp_delta_path("cdcw_src")
        spark.sql("SET spark.databricks.delta.properties.defaults.enableChangeDataFeed=true")
        try:
            spark.createDataFrame([{"id": 1, "v": "a"}]).write.format("delta").save(src)
            spark.createDataFrame([{"id": 2, "v": "b"}]).write.format("delta").mode("append").save(
                src
            )  # v1

            source = Source(type="delta", alias=src)
            window_df, _ = read_cdc_source(
                spark, source, CdcConfig(preset="delta_cdf"), last_version=0
            )
            window_df = window_df.persist(StorageLevel.MEMORY_AND_DISK)
            window_df.count()  # materialize — the executor's eager count does this

            # Mid-run commit AFTER the window materialized
            spark.createDataFrame([{"id": 3, "v": "c"}]).write.format("delta").mode("append").save(
                src
            )  # v2

            window_max = window_df.agg(F.max("_commit_version")).collect()[0][0]
            assert int(window_max) == 1  # pinned window, not log-latest (2)
            window_df.unpersist()
        finally:
            spark.sql("RESET spark.databricks.delta.properties.defaults.enableChangeDataFeed")


@pytest.mark.spark
class TestGenericCdcWindowConsistency:
    """Generic-preset HWM derives from the same frame the merge processes.

    The window's read is pinned to one Delta version, so a commit after the
    read neither widens the frame nor moves the HWM.
    """

    def test_generic_hwm_consistent_with_processed_rows(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        from pyspark import StorageLevel

        from weevr.model.load import LoadConfig
        from weevr.operations.readers import compute_generic_cdc_hwm, read_cdc_source

        src = tmp_delta_path("gcdc_src")
        spark.createDataFrame(
            [
                {"id": 1, "op": "I", "seq": 10},
                {"id": 2, "op": "I", "seq": 20},
            ]
        ).write.format("delta").save(src)

        load = LoadConfig(
            mode="cdc",
            watermark_column="seq",
            watermark_type="long",
            cdc=CdcConfig(operation_column="op", insert_value="I"),
        )
        window_df, hwm_in_read = read_cdc_source(
            spark,
            Source(type="delta", alias=src),
            load.cdc,
            load_config=load,
            compute_hwm=False,
        )
        assert hwm_in_read is None  # deferred to the caller, post-persist

        window_df = window_df.persist(StorageLevel.MEMORY_AND_DISK)
        window_df.count()

        # Whatever the frame holds when processed, the HWM matches it,
        # including after a same-session commit to the source
        spark.createDataFrame([{"id": 3, "op": "I", "seq": 99}]).write.format("delta").mode(
            "append"
        ).save(src)

        processed_rows = window_df.collect()
        hwm = compute_generic_cdc_hwm(window_df, load)
        assert hwm == str(max(r["seq"] for r in processed_rows))
        window_df.unpersist()


@pytest.mark.spark
class TestCdcSeeds:
    """``target.seed`` runs on the CDC write path."""

    SEED = {"on": "first_write", "rows": [{"id": -1, "name": "unknown"}]}

    @staticmethod
    def _source(
        spark: SparkSession, path: str, rows: list[tuple[int, str, str]], seq: int = 1
    ) -> None:
        df = spark.createDataFrame(rows, ["id", "name", "OPFLAG"]).withColumn("seq", F.lit(seq))
        df.write.format("delta").mode("overwrite").save(path)

    @staticmethod
    def _thread(
        source: str,
        target: dict[str, Any],
        *,
        seed: dict[str, Any] | None = SEED,
        on_delete: Literal["hard_delete", "soft_delete"] = "hard_delete",
        write: dict[str, Any] | None = None,
    ) -> Thread:
        return Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": source}},
                "target": {**target, **({"seed": seed} if seed else {})},
                "write": {"mode": "merge", "match_keys": ["id"], **(write or {})},
                "load": {
                    "mode": "cdc",
                    "cdc": {
                        "operation_column": "OPFLAG",
                        "insert_value": "I",
                        "update_value": "U",
                        "delete_value": "D",
                        "on_delete": on_delete,
                    },
                    "watermark_column": "seq",
                    "watermark_type": "long",
                },
            }
        )

    def test_first_write_seeds_once(self, spark: SparkSession, tmp_delta_path) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        self._source(spark, src, [(1, "a", "I")])
        thread = self._thread(src, {"path": tgt})
        assert execute_thread(spark, thread).status == "success"
        self._source(spark, src, [(2, "b", "I")], seq=2)
        assert execute_thread(spark, thread).status == "success"
        written = spark.read.format("delta").load(tgt)
        assert sorted(r.id for r in written.collect()) == [-1, 1, 2]

    def test_target_has_no_cdc_columns(self, spark: SparkSession, tmp_delta_path) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        self._source(spark, src, [(1, "a", "I")])
        execute_thread(spark, self._thread(src, {"path": tgt}))
        assert spark.read.format("delta").load(tgt).columns == ["id", "name", "seq"]

    def test_cdf_preset_seeds_without_metadata_columns(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("seed_cdf_src"), tmp_delta_path("seed_cdf_tgt")
        spark.sql(
            f"CREATE TABLE delta.`{src}` (id BIGINT, name STRING) USING delta "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql(f"INSERT INTO delta.`{src}` VALUES (1, 'a')")
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt, "seed": self.SEED},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {"mode": "cdc", "cdc": {"preset": "delta_cdf"}},
            }
        )
        assert execute_thread(spark, thread).status == "success"
        written = spark.read.format("delta").load(tgt)
        assert written.columns == ["id", "name"]
        assert sorted(r.id for r in written.collect()) == [-1, 1]

    def test_empty_trigger_seeds_an_existing_empty_target(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        spark.sql(f"CREATE TABLE delta.`{tgt}` (id BIGINT, name STRING, seq INT) USING delta")
        self._source(spark, src, [(1, "a", "I")])
        seed = {"on": "empty", "rows": [{"id": -1, "name": "unknown"}]}
        execute_thread(spark, self._thread(src, {"path": tgt}, seed=seed))
        written = spark.read.format("delta").load(tgt)
        assert sorted(r.id for r in written.collect()) == [-1, 1]

    def test_seeds_do_not_change_which_data_rows_land(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src = tmp_delta_path("seed_src")
        rows = [(1, "a", "I"), (2, "b", "U"), (3, "c", "D")]
        self._source(spark, src, rows)
        ids: list[list[int]] = []
        for name, seed in (("plain", None), ("seeded", self.SEED)):
            tgt = tmp_delta_path(f"seed_tgt_{name}")
            execute_thread(spark, self._thread(src, {"path": tgt}, seed=seed))
            written = spark.read.format("delta").load(tgt).filter("id > 0")
            ids.append(sorted(r.id for r in written.collect()))
        assert ids[0] == ids[1] == [1, 2]

    def test_change_can_merge_onto_a_seed_key(self, spark: SparkSession, tmp_delta_path) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        self._source(spark, src, [(-1, "renamed", "U")])
        execute_thread(spark, self._thread(src, {"path": tgt}))
        written = spark.read.format("delta").load(tgt).collect()
        assert [(r.id, r.name) for r in written] == [(-1, "renamed")]

    def test_soft_delete_column_matches_an_unseeded_first_write(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        self._source(spark, src, [(1, "a", "I")])
        write = {"soft_delete_column": "is_deleted", "soft_delete_active_value": False}
        thread = self._thread(src, {"path": tgt}, on_delete="soft_delete", write=write)
        assert execute_thread(spark, thread).status == "success"
        self._source(spark, src, [(-1, "unknown", "D")], seq=2)
        assert execute_thread(spark, thread).status == "success"
        written = {r.id: r.is_deleted for r in spark.read.format("delta").load(tgt).collect()}
        assert written == {-1: True, 1: False}

    def test_seed_row_can_set_the_soft_delete_value(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt = tmp_delta_path("seed_src"), tmp_delta_path("seed_tgt")
        self._source(spark, src, [(1, "a", "I")])
        write = {"soft_delete_column": "is_deleted", "soft_delete_active_value": False}
        seed = {"on": "first_write", "rows": [{"id": -1, "name": "x", "is_deleted": True}]}
        thread = self._thread(src, {"path": tgt}, seed=seed, on_delete="soft_delete", write=write)
        execute_thread(spark, thread)
        written = {r.id: r.is_deleted for r in spark.read.format("delta").load(tgt).collect()}
        assert written == {-1: True, 1: False}

    def test_alias_target(self, spark: SparkSession, tmp_delta_path, tmp_path, request) -> None:
        spark.sql(f"CREATE DATABASE seed_cdc LOCATION '{tmp_path / 'seed_cdc.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS seed_cdc CASCADE"))
        src = tmp_delta_path("seed_src")
        self._source(spark, src, [(1, "a", "I")])
        execute_thread(spark, self._thread(src, {"alias": "seed_cdc.t"}))
        assert sorted(r.id for r in spark.table("seed_cdc.t").collect()) == [-1, 1]


@pytest.mark.spark
class TestSeedsOnAliasTargetsPerWritePath:
    """Seeds reach an alias target on the plain and dimension paths."""

    def test_plain_append(self, spark: SparkSession, tmp_delta_path, tmp_path, request) -> None:
        spark.sql(f"CREATE DATABASE seed_plain LOCATION '{tmp_path / 'seed_plain.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS seed_plain CASCADE"))
        src = tmp_delta_path("seed_src")
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {
                    "alias": "seed_plain.t",
                    "seed": {"rows": [{"id": -1, "name": "unknown"}]},
                },
                "write": {"mode": "append"},
            }
        )
        assert execute_thread(spark, thread).status == "success"
        assert sorted(r.id for r in spark.table("seed_plain.t").collect()) == [-1, 1]

    def test_dimension(self, spark: SparkSession, tmp_delta_path, tmp_path, request) -> None:
        spark.sql(f"CREATE DATABASE seed_dim LOCATION '{tmp_path / 'seed_dim.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS seed_dim CASCADE"))
        src = tmp_delta_path("seed_src")
        spark.createDataFrame([(1, "a")], ["id", "name"]).write.format("delta").save(src)
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {
                    "alias": "seed_dim.t",
                    "seed": {"rows": [{"id": -1, "name": "unknown"}]},
                    "dimension": {
                        "business_key": ["id"],
                        "surrogate_key": {"name": "sk", "columns": ["id"]},
                        "change_detection": {
                            "attrs": {"columns": ["name"], "on_change": "overwrite"}
                        },
                    },
                },
            }
        )
        assert execute_thread(spark, thread).status == "success"
        assert sorted(r.id for r in spark.table("seed_dim.t").collect()) == [-1, 1]


@pytest.mark.spark
class TestCdfFirstRun:
    """A ``delta_cdf`` thread runs from an empty state through ``execute_thread``."""

    @staticmethod
    def _thread(source: str, target: str, store: str) -> Thread:
        return Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": source}},
                "target": {"path": target},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {
                    "mode": "cdc",
                    "cdc": {"preset": "delta_cdf", "on_delete": "hard_delete"},
                    "watermark_store": {"type": "metadata_table", "table_path": store},
                },
            }
        )

    @staticmethod
    def _source(spark: SparkSession, path: str) -> None:
        spark.sql(
            f"CREATE TABLE delta.`{path}` (id BIGINT, name STRING) USING delta "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql(f"INSERT INTO delta.`{path}` VALUES (1, 'a'), (2, 'b'), (3, 'c')")

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> dict[int, str]:
        return {r.id: r.name for r in spark.read.format("delta").load(path).collect()}

    def test_first_run_loads_the_current_state(self, spark: SparkSession, tmp_delta_path) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf1_src", "cdf1_tgt", "cdf1_wm"))
        self._source(spark, src)
        spark.sql(f"UPDATE delta.`{src}` SET name = 'B' WHERE id = 2")
        spark.sql(f"DELETE FROM delta.`{src}` WHERE id = 3")
        assert execute_thread(spark, self._thread(src, tgt, store)).status == "success"
        assert self._rows(spark, tgt) == {1: "a", 2: "B"}
        assert spark.read.format("delta").load(tgt).columns == ["id", "name"]

    def test_later_run_applies_only_newer_changes(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf2_src", "cdf2_tgt", "cdf2_wm"))
        self._source(spark, src)
        thread = self._thread(src, tgt, store)
        execute_thread(spark, thread)
        spark.sql(f"UPDATE delta.`{src}` SET name = 'B' WHERE id = 2")
        spark.sql(f"DELETE FROM delta.`{src}` WHERE id = 3")
        spark.sql(f"INSERT INTO delta.`{src}` VALUES (4, 'd')")
        result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.rows_written == 3
        assert self._rows(spark, tgt) == {1: "a", 2: "B", 4: "d"}

    def test_later_run_with_no_new_commits(self, spark: SparkSession, tmp_delta_path) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf6_src", "cdf6_tgt", "cdf6_wm"))
        self._source(spark, src)
        thread = self._thread(src, tgt, store)
        execute_thread(spark, thread)
        result = execute_thread(spark, thread)
        assert result.status == "success"
        assert result.rows_written == 0
        assert self._rows(spark, tgt) == {1: "a", 2: "b", 3: "c"}

    def test_source_that_enabled_cdf_after_creation(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf3_src", "cdf3_tgt", "cdf3_wm"))
        create_delta_table(spark, src, [{"id": 1, "name": "a"}])
        spark.sql(
            f"ALTER TABLE delta.`{src}` SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        thread = self._thread(src, tgt, store)
        assert execute_thread(spark, thread).status == "success"
        spark.sql(f"INSERT INTO delta.`{src}` VALUES (2, 'b')")
        assert execute_thread(spark, thread).status == "success"
        assert self._rows(spark, tgt) == {1: "a", 2: "b"}

    def test_alias_source(self, spark: SparkSession, tmp_delta_path, tmp_path, request) -> None:
        spark.sql(f"CREATE DATABASE cdf_first LOCATION '{tmp_path / 'cdf_first.db'}'")
        request.addfinalizer(lambda: spark.sql("DROP DATABASE IF EXISTS cdf_first CASCADE"))
        spark.sql(
            "CREATE TABLE cdf_first.s (id BIGINT, name STRING) USING delta "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql("INSERT INTO cdf_first.s VALUES (1, 'a')")
        tgt, store = tmp_delta_path("cdf4_tgt"), tmp_delta_path("cdf4_wm")
        assert execute_thread(spark, self._thread("cdf_first.s", tgt, store)).status == "success"
        assert self._rows(spark, tgt) == {1: "a"}

    def test_corrupt_stored_version_fails_with_state_error(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf5_src", "cdf5_tgt", "cdf5_wm"))
        self._source(spark, src)
        MetadataTableStore(store).write(
            spark,
            WatermarkState(
                thread_name="t",
                watermark_column="_commit_version",
                watermark_type="long",
                last_value="not-a-version",
                last_updated=datetime.now(UTC),
            ),
        )
        with pytest.raises(StateError, match="not-a-version"):
            execute_thread(spark, self._thread(src, tgt, store))

    @pytest.mark.guarantee(
        "cdc.stored-version-ahead-fails",
        control="skip the stored-version-ahead check",
    )
    def test_stored_version_ahead_of_the_source_fails(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(n) for n in ("cdf7_src", "cdf7_tgt", "cdf7_wm"))
        self._source(spark, src)
        MetadataTableStore(store).write(
            spark,
            WatermarkState(
                thread_name="t",
                watermark_column="_commit_version",
                watermark_type="long",
                last_value="500",
                last_updated=datetime.now(UTC),
            ),
        )
        with pytest.raises(ExecutionError, match=r"500.*ahead.*latest version 1"):
            execute_thread(spark, self._thread(src, tgt, store))


class TestCdcAbsentKey:
    """Changes for keys the target doesn't hold yet merge to their final state."""

    @staticmethod
    def _generic(
        *,
        insert_value: str | None = "I",
        on_delete: Literal["hard_delete", "soft_delete"] = "hard_delete",
    ) -> tuple[CdcConfig, LoadConfig]:
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value=insert_value,
            update_value="U",
            delete_value="D",
            on_delete=on_delete,
        )
        load_config = LoadConfig(
            mode="cdc",
            cdc=cdc_config,
            watermark_column="seq",
            watermark_type="int",
        )
        return cdc_config, load_config

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> dict[int, str]:
        return {r["id"]: r["name"] for r in spark.read.format("delta").load(path).collect()}

    def test_insert_then_update_of_new_key_lands(self, spark: SparkSession, tmp_delta_path) -> None:
        """An insert then an update of a new key in one window lands the updated row."""
        tgt = tmp_delta_path("absent_iu_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 2, "name": "Bob", "op": "I", "seq": 1},
                {"id": 2, "name": "Bobby", "op": "U", "seq": 2},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == {1: "Alice", 2: "Bobby"}

    def test_cdf_insert_then_update_of_new_key_lands(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A CDF insert then update of a new key lands the post-image."""
        tgt = tmp_delta_path("absent_cdf_iu_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice"}])
        cdf_df = spark.createDataFrame(
            [
                {"id": 2, "name": "Bob", "_change_type": "insert", "_commit_version": 5},
                {"id": 2, "name": "Bob", "_change_type": "update_preimage", "_commit_version": 6},
                {
                    "id": 2,
                    "name": "Bobby",
                    "_change_type": "update_postimage",
                    "_commit_version": 6,
                },
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        assert self._rows(spark, tgt) == {1: "Alice", 2: "Bobby"}

    def test_bare_update_of_absent_key_inserts(self, spark: SparkSession, tmp_delta_path) -> None:
        """An update for a key the target never received inserts it."""
        tgt = tmp_delta_path("absent_u_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame([{"id": 3, "name": "Cara", "op": "U", "seq": 1}])
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == {1: "Alice", 3: "Cara"}

    def test_update_only_mapping_inserts_absent_key(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A mapping with no insert value still inserts an update for an absent key."""
        tgt = tmp_delta_path("absent_uonly_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alicia", "op": "U", "seq": 1},
                {"id": 3, "name": "Cara", "op": "U", "seq": 1},
            ]
        )
        cdc_config, load_config = self._generic(insert_value=None)
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == {1: "Alicia", 3: "Cara"}

    @pytest.mark.parametrize("on_delete", ["hard_delete", "soft_delete"])
    def test_delete_of_absent_key_is_a_no_op(
        self,
        spark: SparkSession,
        tmp_delta_path,
        on_delete: Literal["hard_delete", "soft_delete"],
    ) -> None:
        """A delete for a key the target lacks inserts nothing."""
        tgt = tmp_delta_path(f"absent_d_{on_delete}_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0, "is_deleted": False}])
        cdc_df = spark.createDataFrame(
            [{"id": 4, "name": "Dave", "op": "D", "seq": 1, "is_deleted": False}]
        )
        cdc_config, load_config = self._generic(on_delete=on_delete)
        write_config = WriteConfig(mode="merge", match_keys=["id"], soft_delete_column="is_deleted")

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == {1: "Alice"}

    def test_upserted_row_carries_soft_delete_active_value(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """An upserted update is seeded with soft_delete_active_value, like an insert."""
        tgt = tmp_delta_path("absent_active_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0, "is_deleted": False}])
        cdc_df = spark.createDataFrame([{"id": 5, "name": "Eve", "op": "U", "seq": 1}])
        cdc_config, load_config = self._generic(on_delete="soft_delete")
        write_config = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
            soft_delete_value=True,
            soft_delete_active_value=False,
        )

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        rows = {r["id"]: r["is_deleted"] for r in spark.read.format("delta").load(tgt).collect()}
        assert rows == {1: False, 5: False}

    def test_insert_for_existing_key_changes_nothing(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """An insert whose key is already in the target leaves the row as it was."""
        tgt = tmp_delta_path("absent_matched_i_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame([{"id": 1, "name": "Imposter", "op": "I", "seq": 1}])
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == {1: "Alice"}


class TestCdcDeleteThenInsert:
    """A delete followed by an insert for one key in a window replaces the row."""

    @staticmethod
    def _generic(*, update_value: str | None = "U") -> tuple[CdcConfig, LoadConfig]:
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value=update_value,
            delete_value="D",
            on_delete="hard_delete",
        )
        load_config = LoadConfig(
            mode="cdc", cdc=cdc_config, watermark_column="ts", watermark_type="int"
        )
        return cdc_config, load_config

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> dict[int, str]:
        return {r["id"]: r["name"] for r in spark.read.format("delta").load(path).collect()}

    def test_cdf_reinsert_after_delete_lands(self, spark: SparkSession, tmp_delta_path) -> None:
        """A CDF delete then a later re-insert of a held key lands the re-inserted values."""
        tgt = tmp_delta_path("dti_cdf_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x"}])
        cdf_df = spark.createDataFrame(
            [
                {"id": 1, "name": "x", "_change_type": "delete", "_commit_version": 3},
                {"id": 1, "name": "z", "_change_type": "insert", "_commit_version": 4},
            ]
        )
        cdc_config = CdcConfig(preset="delta_cdf", on_delete="hard_delete")
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(spark, cdf_df, tgt, write_config, cdc_config)

        assert self._rows(spark, tgt) == {1: "z"}
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    @pytest.mark.parametrize(
        ("window", "update_value"),
        [
            pytest.param([("D", "x", 2), ("I", "z", 3)], "U", id="later-insert"),
            pytest.param([("D", "x", 2), ("I", "z", 2)], "U", id="tie"),
            pytest.param([("D", "x", 2), ("I", "z", 2), ("U", "y", 2)], "U", id="three-way-tie"),
            pytest.param([("D", "x", 2), ("I", "z", 3)], None, id="no-update-value"),
            pytest.param([("U", "y", 1), ("D", "y", 2), ("I", "z", 3)], "U", id="update-first"),
        ],
    )
    def test_generic_reinsert_after_delete_lands(
        self,
        spark: SparkSession,
        tmp_delta_path,
        window: list[tuple[str, str, int]],
        update_value: str | None,
    ) -> None:
        """Generic CDC: a delete then an insert (later or tied) replaces the held row."""
        tgt = tmp_delta_path("dti_gen_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x", "ts": 1}])
        cdc_df = spark.createDataFrame(
            [{"id": 1, "name": name, "op": op, "ts": ts} for op, name, ts in window]
        )
        cdc_config, load_config = self._generic(update_value=update_value)
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert self._rows(spark, tgt) == {1: "z"}
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    def test_reinsert_of_unheld_key_inserts(self, spark: SparkSession, tmp_delta_path) -> None:
        """A delete then an insert of a key the target lacks inserts the row."""
        tgt = tmp_delta_path("dti_unheld_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x", "ts": 1}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 2, "name": "old", "op": "D", "ts": 2},
                {"id": 2, "name": "new", "op": "I", "ts": 3},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert self._rows(spark, tgt) == {1: "x", 2: "new"}
        assert counts == {"inserts": 1, "updates": 0, "deletes": 0}

    def test_first_write_lands_the_reinsert(self, spark: SparkSession, tmp_delta_path) -> None:
        """A first write of a delete then an insert writes one row with the insert's values."""
        tgt = tmp_delta_path("dti_fw_tgt")
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "x", "op": "I", "ts": 1},
                {"id": 1, "name": "x", "op": "D", "ts": 2},
                {"id": 1, "name": "z", "op": "I", "ts": 3},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        result = spark.read.format("delta").load(tgt)
        assert self._rows(spark, tgt) == {1: "z"}
        assert sorted(result.columns) == ["id", "name", "ts"]

    @pytest.mark.parametrize(
        ("window", "expected"),
        [
            pytest.param([("I", "z", 2)], {1: "x"}, id="standalone-insert-no-op"),
            pytest.param([("I", "z", 2), ("D", "z", 3)], {}, id="insert-then-delete"),
            pytest.param([("I", "y", 2), ("U", "z", 3)], {1: "z"}, id="insert-then-update"),
            pytest.param([("I", "y", 2), ("U", "z", 2)], {1: "z"}, id="insert-update-tie"),
        ],
    )
    def test_windows_without_replacement_keep_their_rules(
        self,
        spark: SparkSession,
        tmp_delta_path,
        window: list[tuple[str, str, int]],
        expected: dict[int, str],
    ) -> None:
        """Windows with no delete before the kept insert resolve as before."""
        tgt = tmp_delta_path("dti_pin_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x", "ts": 1}])
        cdc_df = spark.createDataFrame(
            [{"id": 1, "name": name, "op": op, "ts": ts} for op, name, ts in window]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        execute_cdc_merge(spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config)

        assert self._rows(spark, tgt) == expected

    def test_mapping_without_delete_value_reduces_as_before(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A mapping with no delete value reduces by watermark and never replaces."""
        tgt = tmp_delta_path("dti_nodel_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x", "ts": 1}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "z", "op": "I", "ts": 3},
                {"id": 1, "name": "y", "op": "U", "ts": 2},
                {"id": 2, "name": "b", "op": "I", "ts": 2},
            ]
        )
        cdc_config = CdcConfig(operation_column="op", insert_value="I", update_value="U")
        load_config = LoadConfig(
            mode="cdc", cdc=cdc_config, watermark_column="ts", watermark_type="int"
        )
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        # The later insert for held key 1 is kept and, with no delete before it, changes nothing.
        assert self._rows(spark, tgt) == {1: "x", 2: "b"}
        assert counts == {"inserts": 1, "updates": 0, "deletes": 0}

    def test_fold_compares_multi_column_ordering_in_order(self, spark: SparkSession) -> None:
        """With two ordering columns, a delete and an insert tie only when both columns tie."""
        rows = spark.createDataFrame(
            [
                (1, "x", "D", 5, 1),
                (1, "z", "I", 5, 1),
                (2, "x", "D", 5, 2),
                (2, "z", "I", 5, 1),
                (3, "x", "I", 5, 1),
                (3, "z", "D", 5, 2),
            ],
            "id int, name string, op string, a int, b int",
        )

        reduced = _reduce_to_latest_per_key(
            rows,
            ["id"],
            "op",
            ["I", "U", "D"],
            [F.col("a"), F.col("b")],
            insert_value="I",
            delete_value="D",
        )

        got = {r["id"]: (r["op"], r["name"], r[CDC_REPLACE_COL]) for r in reduced.collect()}
        assert got == {
            1: ("I", "z", True),  # tie on (a, b): replacement
            2: ("D", "x", False),  # delete later on b
            3: ("D", "z", False),  # insert then a later delete
        }
        assert CDC_REPLACE_COL in reduced.columns
        assert not [c for c in reduced.columns if c.startswith("__cdc_") and c not in CDC_MARKS]

    def test_fallback_counts_replacements_as_updates(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Without commit metrics, a replacement counts as an update, not an insert."""
        tgt = tmp_delta_path("dti_fallback_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "x", "ts": 1}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "x", "op": "D", "ts": 2},
                {"id": 1, "name": "z", "op": "I", "ts": 3},
                {"id": 2, "name": "b", "op": "I", "ts": 2},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        with patch.object(TargetHandle, "commit_metrics_after", return_value=None):
            counts = execute_cdc_merge(
                spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
            )

        assert counts == {"inserts": 1, "updates": 1, "deletes": 0}
        assert self._rows(spark, tgt) == {1: "z", 2: "b"}


class TestCdcMergeCounts:
    """CDC counts report the target rows the merge inserted, updated, and deleted."""

    @staticmethod
    def _generic(
        on_delete: Literal["hard_delete", "soft_delete"] = "hard_delete",
    ) -> tuple[CdcConfig, LoadConfig]:
        cdc_config = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete=on_delete,
        )
        load_config = LoadConfig(
            mode="cdc",
            cdc=cdc_config,
            watermark_column="seq",
            watermark_type="int",
        )
        return cdc_config, load_config

    def test_counts_rows_changed_not_change_rows(self, spark: SparkSession, tmp_delta_path) -> None:
        """Upserted updates count as inserts; matched inserts and absent deletes count nothing."""
        tgt = tmp_delta_path("cnt_mixed_tgt")
        create_delta_table(
            spark,
            tgt,
            [
                {"id": 1, "name": "Alice", "seq": 0},
                {"id": 2, "name": "Bob", "seq": 0},
                {"id": 3, "name": "Cara", "seq": 0},
            ],
        )
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alicia", "op": "U", "seq": 1},  # matched update
                {"id": 2, "name": "Bob", "op": "D", "seq": 1},  # matched delete
                {"id": 3, "name": "Imposter", "op": "I", "seq": 1},  # matched insert: no-op
                {"id": 4, "name": "Dave", "op": "I", "seq": 1},  # insert
                {"id": 5, "name": "Eve", "op": "U", "seq": 1},  # upserted update
                {"id": 6, "name": "Finn", "op": "D", "seq": 1},  # absent delete: no-op
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert counts == {"inserts": 2, "updates": 1, "deletes": 1}

    def test_soft_deletes_count_as_deletes(self, spark: SparkSession, tmp_delta_path) -> None:
        """Soft-deleted rows count as deletes, not as the updates Delta reports them as."""
        tgt = tmp_delta_path("cnt_soft_tgt")
        create_delta_table(
            spark,
            tgt,
            [
                {"id": 1, "name": "Alice", "seq": 0, "is_deleted": False},
                {"id": 2, "name": "Bob", "seq": 0, "is_deleted": False},
            ],
        )
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alicia", "op": "U", "seq": 1, "is_deleted": False},
                {"id": 2, "name": "Bob", "op": "D", "seq": 1, "is_deleted": False},
                {"id": 9, "name": "Gone", "op": "D", "seq": 1, "is_deleted": False},
            ]
        )
        cdc_config, load_config = self._generic(on_delete="soft_delete")
        write_config = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
            soft_delete_value=True,
        )

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert counts == {"inserts": 0, "updates": 1, "deletes": 1}

    def test_first_write_counts_rows_written(self, spark: SparkSession, tmp_delta_path) -> None:
        """A first write counts every row it writes as an insert."""
        tgt = tmp_delta_path("cnt_first_tgt")
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alice", "op": "I", "seq": 1},
                {"id": 2, "name": "Bob", "op": "U", "seq": 1},
                {"id": 3, "name": "Cara", "op": "D", "seq": 1},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        counts = execute_cdc_merge(
            spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
        )

        assert counts == {"inserts": 2, "updates": 0, "deletes": 0}
        assert spark.read.format("delta").load(tgt).count() == 2

    def test_empty_window_counts_zero_without_metrics_read(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """An empty window leaves the target as it was and counts zero.

        Delta writes no commit for a merge with an empty source on some
        versions, so the counts must not depend on reading one.
        """
        tgt = tmp_delta_path("cnt_empty_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame([], "id BIGINT, name STRING, op STRING, seq BIGINT")
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        with patch.object(TargetHandle, "commit_metrics_after") as metrics:
            counts = execute_cdc_merge(
                spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
            )

        metrics.assert_not_called()
        assert counts == {"inserts": 0, "updates": 0, "deletes": 0}
        assert spark.read.format("delta").load(tgt).count() == 1

    def test_unavailable_metrics_fall_back_to_change_rows(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Without attributable commit metrics, counts fall back to the window's operations."""
        tgt = tmp_delta_path("cnt_fallback_tgt")
        create_delta_table(spark, tgt, [{"id": 1, "name": "Alice", "seq": 0}])
        cdc_df = spark.createDataFrame(
            [
                {"id": 1, "name": "Alicia", "op": "U", "seq": 1},
                {"id": 5, "name": "Eve", "op": "U", "seq": 1},
            ]
        )
        cdc_config, load_config = self._generic()
        write_config = WriteConfig(mode="merge", match_keys=["id"])

        with patch.object(TargetHandle, "commit_metrics_after", return_value=None):
            counts = execute_cdc_merge(
                spark, cdc_df, tgt, write_config, cdc_config, load_config=load_config
            )

        assert counts == {"inserts": 0, "updates": 2, "deletes": 0}
        rows = {r["id"]: r["name"] for r in spark.read.format("delta").load(tgt).collect()}
        assert rows == {1: "Alicia", 5: "Eve"}


@pytest.mark.spark
class TestCdcWindowPinnedToSnapshot:
    """A source commit during a CDC run is left for the next run.

    The stored high-water mark (generic) or commit version (``delta_cdf``)
    matches exactly the changes the run applied.
    """

    @staticmethod
    def _ids(spark: SparkSession, path: str) -> list[int]:
        return sorted(r["id"] for r in spark.read.format("delta").load(path).collect())

    @staticmethod
    def _stored(spark: SparkSession, store: str) -> str | None:
        state = MetadataTableStore(store).read(spark, "t")
        return None if state is None else state.last_value

    @pytest.mark.guarantee("cdc.window-read-at-one-version", control="read the CDC source unpinned")
    @pytest.mark.parametrize("metadata_query", ["true", "false"])
    @pytest.mark.parametrize("first_run", [True, False])
    def test_generic_cdc_hwm_pinned_to_applied_rows(
        self,
        spark: SparkSession,
        tmp_delta_path,
        request,
        first_run: bool,
        metadata_query: str,
    ) -> None:
        from weevr.engine import executor as ex
        from weevr.operations.readers import compute_generic_cdc_hwm as real_hwm

        conf = "spark.databricks.delta.optimizeMetadataQuery.enabled"
        prior = spark.conf.get(conf, None)
        spark.conf.set(conf, metadata_query)
        request.addfinalizer(
            lambda: spark.conf.unset(conf) if prior is None else spark.conf.set(conf, prior)
        )
        tag = f"{int(first_run)}_{metadata_query}"
        src, tgt, store = (tmp_delta_path(f"gcdc_pin_{n}_{tag}") for n in ("src", "tgt", "wm"))

        def add(row_id: int, seq: int) -> None:
            spark.createDataFrame([(row_id, seq, "I")], "id int, seq long, op string").write.format(
                "delta"
            ).mode("append").save(src)

        add(1, 10)
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {
                    "mode": "cdc",
                    "cdc": {
                        "operation_column": "op",
                        "insert_value": "I",
                        "update_value": "U",
                        "delete_value": "D",
                    },
                    "watermark_column": "seq",
                    "watermark_type": "long",
                    "watermark_store": {"type": "metadata_table", "table_path": store},
                },
            }
        )
        expected = [1]
        if not first_run:
            assert execute_thread(spark, thread).status == "success"
            add(2, 20)
            expected = [1, 2]

        def commit_after_hwm(df: Any, load: Any) -> Any:
            hwm = real_hwm(df, load)
            add(9, 90)
            return hwm

        with patch.object(ex, "compute_generic_cdc_hwm", commit_after_hwm):
            assert execute_thread(spark, thread).status == "success"
        assert self._ids(spark, tgt) == expected
        assert self._stored(spark, store) == str(10 * expected[-1])

        assert execute_thread(spark, thread).status == "success"
        assert self._ids(spark, tgt) == [*expected, 9]
        assert self._stored(spark, store) == "90"

    @pytest.mark.guarantee(
        "cdc.window-read-at-one-version",
        control="drop the change feed's ending version",
    )
    def test_delta_cdf_window_pinned_to_stored_version(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        from weevr.engine import executor as ex

        src, tgt, store = (tmp_delta_path(f"cdf_pin_{n}") for n in ("src", "tgt", "wm"))
        spark.sql(
            f"CREATE TABLE delta.`{src}` (id BIGINT, name STRING) USING delta "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )  # v0
        spark.sql(f"INSERT INTO delta.`{src}` VALUES (1, 'a')")  # v1
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt},
                "write": {"mode": "merge", "match_keys": ["id"]},
                "load": {
                    "mode": "cdc",
                    "cdc": {"preset": "delta_cdf"},
                    "watermark_store": {"type": "metadata_table", "table_path": store},
                },
            }
        )
        assert execute_thread(spark, thread).status == "success"
        spark.sql(f"INSERT INTO delta.`{src}` VALUES (2, 'b')")  # v2
        real = read_cdc_source

        def commit_after_read(*args: Any, **kwargs: Any) -> Any:
            result = real(*args, **kwargs)
            spark.sql(f"INSERT INTO delta.`{src}` VALUES (3, 'c')")  # v3
            return result

        with patch.object(ex, "read_cdc_source", commit_after_read):
            assert execute_thread(spark, thread).status == "success"
        assert self._ids(spark, tgt) == [1, 2]
        assert self._stored(spark, store) == "2"

        assert execute_thread(spark, thread).status == "success"
        assert self._ids(spark, tgt) == [1, 2, 3]
        assert self._stored(spark, store) == "3"


@pytest.mark.spark
class TestCdcMatchKeyChecks:
    """A CDC batch with a null match key, or an insert-only one repeating a key, fails."""

    @staticmethod
    def _generic(ordered: bool) -> tuple[CdcConfig, LoadConfig]:
        if ordered:
            cdc = CdcConfig(
                operation_column="op", insert_value="I", update_value="U", delete_value="D"
            )
            return cdc, LoadConfig(
                mode="cdc", cdc=cdc, watermark_column="seq", watermark_type="long"
            )
        cdc = CdcConfig(operation_column="op", insert_value="I")
        return cdc, LoadConfig(mode="cdc", cdc=cdc)

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> list[tuple]:
        return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())

    @pytest.mark.guarantee("cdc.null-match-keys-fail", control="skip the non-null match key check")
    @pytest.mark.parametrize("op", ["I", "U", "D"])
    def test_null_match_key_fails_on_merge(
        self, spark: SparkSession, tmp_delta_path, op: str
    ) -> None:
        tgt = tmp_delta_path(f"cdc_null_mk_{op}")
        create_delta_table(spark, tgt, [{"id": 1, "name": "a", "seq": 0}])
        cdc, load = self._generic(ordered=True)
        window = spark.createDataFrame(
            [(None, "n", op, 1), (2, "b", "I", 1)], "id long, name string, op string, seq long"
        )
        with pytest.raises(ExecutionError) as exc_info:
            execute_cdc_merge(
                spark,
                window,
                tgt,
                WriteConfig(mode="merge", match_keys=["id"]),
                cdc,
                load_config=load,
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert self._rows(spark, tgt) == [(1, "a", 0)]

    @pytest.mark.guarantee("cdc.null-match-keys-fail", control="skip the non-null match key check")
    def test_null_match_key_fails_on_first_write(self, spark: SparkSession, tmp_delta_path) -> None:
        tgt = tmp_delta_path("cdc_null_mk_first")
        cdc, load = self._generic(ordered=False)
        window = spark.createDataFrame([(None, "n", "I")], "id long, name string, op string")
        with pytest.raises(ExecutionError) as exc_info:
            execute_cdc_merge(
                spark,
                window,
                tgt,
                WriteConfig(mode="merge", match_keys=["id"]),
                cdc,
                load_config=load,
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert not DeltaTable.isDeltaTable(spark, tgt)

    @pytest.mark.guarantee("cdc.null-match-keys-fail", control="skip the non-null match key check")
    def test_null_match_key_fails_for_delta_cdf(self, spark: SparkSession, tmp_delta_path) -> None:
        tgt = tmp_delta_path("cdc_null_mk_cdf")
        create_delta_table(spark, tgt, [{"id": 1, "name": "a"}])
        window = spark.createDataFrame(
            [(None, "n", "update_postimage", 3)],
            "id long, name string, _change_type string, _commit_version long",
        )
        with pytest.raises(ExecutionError) as exc_info:
            execute_cdc_merge(
                spark,
                window,
                tgt,
                WriteConfig(mode="merge", match_keys=["id"]),
                CdcConfig(preset="delta_cdf"),
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert self._rows(spark, tgt) == [(1, "a")]

    def test_null_match_key_on_unrecognised_op_is_ignored(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("cdc_null_mk_unrecognised")
        create_delta_table(spark, tgt, [{"id": 1, "name": "a", "seq": 0}])
        cdc, load = self._generic(ordered=True)
        window = spark.createDataFrame(
            [(None, "n", "X", 1), (2, "b", "I", 1)], "id long, name string, op string, seq long"
        )
        execute_cdc_merge(
            spark,
            window,
            tgt,
            WriteConfig(mode="merge", match_keys=["id"]),
            cdc,
            load_config=load,
        )
        assert self._rows(spark, tgt) == [(1, "a", 0), (2, "b", 1)]

    @pytest.mark.parametrize("first_write", [True, False])
    def test_duplicate_match_key_fails_insert_only(
        self, spark: SparkSession, tmp_delta_path, first_write: bool
    ) -> None:
        tgt = tmp_delta_path(f"cdc_dup_mk_{int(first_write)}")
        if not first_write:
            create_delta_table(spark, tgt, [{"id": 1, "name": "a"}])
        cdc, load = self._generic(ordered=False)
        window = spark.createDataFrame(
            [(5, "x", "I"), (5, "y", "I")], "id long, name string, op string"
        )
        with pytest.raises(ExecutionError) as exc_info:
            execute_cdc_merge(
                spark,
                window,
                tgt,
                WriteConfig(mode="merge", match_keys=["id"]),
                cdc,
                load_config=load,
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        if first_write:
            assert not DeltaTable.isDeltaTable(spark, tgt)
        else:
            assert self._rows(spark, tgt) == [(1, "a")]

    def test_ordered_window_with_repeated_key_still_merges(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("cdc_ordered_repeat")
        create_delta_table(spark, tgt, [{"id": 1, "name": "a", "seq": 0}])
        cdc, load = self._generic(ordered=True)
        window = spark.createDataFrame(
            [(1, "b", "U", 1), (1, "c", "U", 2)], "id long, name string, op string, seq long"
        )
        execute_cdc_merge(
            spark,
            window,
            tgt,
            WriteConfig(mode="merge", match_keys=["id"]),
            cdc,
            load_config=load,
        )
        assert self._rows(spark, tgt) == [(1, "c", 2)]


@pytest.mark.spark
class TestCdcInsertOnlyContract:
    """Insert-only CDC: not reduced; each window holds each match key once; replays are no-ops."""

    _CDC = CdcConfig(operation_column="op", insert_value="I")
    _WRITE = WriteConfig(mode="merge", match_keys=["id"])

    def _merge(self, spark: SparkSession, tgt: str, rows: list[tuple]) -> dict[str, int]:
        window = spark.createDataFrame(rows, "id long, val string, op string")
        return execute_cdc_merge(
            spark,
            window,
            tgt,
            self._WRITE,
            self._CDC,
            load_config=LoadConfig(mode="cdc", cdc=self._CDC),
        )

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> list[tuple]:
        return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())

    def test_unique_keys_insert_then_new_keys_insert(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("io_unique")
        assert self._merge(spark, tgt, [(1, "a", "I"), (2, "b", "I")])["inserts"] == 2
        assert self._merge(spark, tgt, [(3, "c", "I")])["inserts"] == 1
        assert self._rows(spark, tgt) == [(1, "a"), (2, "b"), (3, "c")]

    @pytest.mark.guarantee(
        "cdc.replayed-window-is-a-no-op",
        control="make the CDC merge condition never match",
    )
    def test_replayed_window_is_a_no_op(self, spark: SparkSession, tmp_delta_path) -> None:
        """A retry after a committed run presents the same window again."""
        tgt = tmp_delta_path("io_replay")
        window = [(1, "a", "I"), (2, "b", "I")]
        self._merge(spark, tgt, window)
        assert self._merge(spark, tgt, window)["inserts"] == 0
        assert self._rows(spark, tgt) == [(1, "a"), (2, "b")]

    def test_duplicate_match_key_on_held_key_fails(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("io_dup_held")
        self._merge(spark, tgt, [(1, "a", "I")])
        with pytest.raises(ExecutionError) as exc_info:
            self._merge(spark, tgt, [(1, "a2", "I"), (1, "a3", "I")])
        assert [d.code for d in exc_info.value.diagnostics] == ["E101"]
        assert self._rows(spark, tgt) == [(1, "a")]

    def test_null_match_key_on_later_run_fails(self, spark: SparkSession, tmp_delta_path) -> None:
        tgt = tmp_delta_path("io_null_later")
        self._merge(spark, tgt, [(1, "a", "I")])
        with pytest.raises(ExecutionError) as exc_info:
            self._merge(spark, tgt, [(None, "n", "I"), (2, "b", "I")])
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert self._rows(spark, tgt) == [(1, "a")]

    def test_partly_null_composite_match_key_fails(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("io_null_composite")
        window = spark.createDataFrame(
            [(1, None, "x", "I")], "a long, b long, val string, op string"
        )
        with pytest.raises(ExecutionError) as exc_info:
            execute_cdc_merge(
                spark,
                window,
                tgt,
                WriteConfig(mode="merge", match_keys=["a", "b"]),
                self._CDC,
                load_config=LoadConfig(mode="cdc", cdc=self._CDC),
            )
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert not DeltaTable.isDeltaTable(spark, tgt)


@pytest.mark.spark
class TestCdcSoftDeletedKeyComesBack:
    """On a soft-delete CDC target, an insert or update for a deleted key restores the row."""

    _SCHEMA = "id long, name string, op string, ts long"

    @staticmethod
    def _cdc(**overrides: Any) -> CdcConfig:
        fields: dict[str, Any] = {
            "operation_column": "op",
            "insert_value": "I",
            "update_value": "U",
            "delete_value": "D",
            "on_delete": "soft_delete",
        }
        fields.update(overrides)
        return CdcConfig(**fields)

    def _merge(
        self,
        spark: SparkSession,
        tgt: str,
        rows: list[tuple],
        *,
        active: bool | None,
        cdc: CdcConfig | None = None,
    ) -> dict[str, int]:
        cdc = cdc or self._cdc()
        write = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted",
            soft_delete_value=True,
            soft_delete_active_value=active,
        )
        load = LoadConfig(mode="cdc", cdc=cdc, watermark_column="ts", watermark_type="long")
        window = spark.createDataFrame(rows, self._SCHEMA)
        return execute_cdc_merge(spark, window, tgt, write, cdc, load_config=load)

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> list[tuple]:
        return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())

    @pytest.mark.guarantee(
        "cdc.soft-deleted-key-comes-back",
        control="drop the clause that revives a soft-deleted key on insert",
    )
    @pytest.mark.parametrize("active", [False, None])
    def test_insert_revives_soft_deleted_key(
        self, spark: SparkSession, tmp_delta_path, active: bool | None
    ) -> None:
        tgt = tmp_delta_path(f"revive_insert_{active}")
        self._merge(spark, tgt, [(1, "A", "I", 1)], active=active)
        self._merge(spark, tgt, [(1, "A", "D", 2)], active=active)
        counts = self._merge(spark, tgt, [(1, "A2", "I", 3)], active=active)
        assert self._rows(spark, tgt) == [(1, "A2", 3, active)]
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    @pytest.mark.guarantee("cdc.soft-deleted-key-comes-back")
    @pytest.mark.parametrize("active", [False, None])
    def test_update_revives_soft_deleted_key(
        self, spark: SparkSession, tmp_delta_path, active: bool | None
    ) -> None:
        tgt = tmp_delta_path(f"revive_update_{active}")
        self._merge(spark, tgt, [(1, "A", "I", 1)], active=active)
        self._merge(spark, tgt, [(1, "A", "D", 2)], active=active)
        counts = self._merge(spark, tgt, [(1, "A3", "U", 3)], active=active)
        assert self._rows(spark, tgt) == [(1, "A3", 3, active)]
        assert counts == {"inserts": 0, "updates": 1, "deletes": 0}

    @pytest.mark.guarantee(
        "cdc.soft-deleted-key-comes-back",
        control="drop the clause that revives a soft-deleted key on insert",
    )
    def test_replayed_revive_window_is_a_no_op(self, spark: SparkSession, tmp_delta_path) -> None:
        tgt = tmp_delta_path("revive_replay")
        self._merge(spark, tgt, [(1, "A", "I", 1)], active=False)
        self._merge(spark, tgt, [(1, "A", "D", 2)], active=False)
        self._merge(spark, tgt, [(1, "A2", "I", 3)], active=False)
        counts = self._merge(spark, tgt, [(1, "A2", "I", 3)], active=False)
        assert self._rows(spark, tgt) == [(1, "A2", 3, False)]
        assert counts == {"inserts": 0, "updates": 0, "deletes": 0}

    def test_insert_for_live_key_is_still_a_no_op(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("revive_live_noop")
        self._merge(spark, tgt, [(1, "A", "I", 1)], active=False)
        counts = self._merge(spark, tgt, [(1, "B", "I", 2)], active=False)
        assert self._rows(spark, tgt) == [(1, "A", 1, False)]
        assert counts == {"inserts": 0, "updates": 0, "deletes": 0}

    def test_delete_then_insert_in_one_window_revives_soft_deleted_key(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("revive_replace")
        self._merge(spark, tgt, [(1, "A", "I", 1)], active=None)
        self._merge(spark, tgt, [(1, "A", "D", 2)], active=None)
        self._merge(spark, tgt, [(1, "A", "D", 3), (1, "A4", "I", 4)], active=None)
        assert self._rows(spark, tgt) == [(1, "A4", 4, None)]

    def test_insert_only_soft_delete_mapping_builds_no_revive_clause(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A mapping without insert_value has nothing to revive with."""
        tgt = tmp_delta_path("revive_no_insert_value")
        cdc = self._cdc(insert_value=None)
        self._merge(spark, tgt, [(1, "A", "U", 1)], active=False, cdc=cdc)
        self._merge(spark, tgt, [(1, "A", "D", 2)], active=False, cdc=cdc)
        assert self._rows(spark, tgt) == [(1, "A", 1, True)]

    def test_hard_delete_reinsert_still_inserts(self, spark: SparkSession, tmp_delta_path) -> None:
        tgt = tmp_delta_path("revive_hard")
        cdc = self._cdc(on_delete="hard_delete")
        write = WriteConfig(mode="merge", match_keys=["id"])
        load = LoadConfig(mode="cdc", cdc=cdc, watermark_column="ts", watermark_type="long")
        for rows in ([(1, "A", "I", 1)], [(1, "A", "D", 2)], [(1, "A2", "I", 3)]):
            execute_cdc_merge(
                spark,
                spark.createDataFrame(rows, self._SCHEMA),
                tgt,
                write,
                cdc,
                load_config=load,
            )
        assert self._rows(spark, tgt) == [(1, "A2", 3)]

    @pytest.mark.guarantee(
        "cdc.soft-deleted-key-comes-back",
        control="drop the clause that revives a soft-deleted key on insert",
    )
    def test_soft_deleted_key_comes_back_through_a_thread(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        src, tgt, store = (tmp_delta_path(f"revive_e2e_{n}") for n in ("src", "tgt", "wm"))
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": src}},
                "target": {"path": tgt},
                "write": {
                    "mode": "merge",
                    "match_keys": ["id"],
                    "soft_delete_column": "is_deleted",
                    "soft_delete_value": True,
                    "soft_delete_active_value": False,
                },
                "load": {
                    "mode": "cdc",
                    "cdc": {
                        "operation_column": "op",
                        "insert_value": "I",
                        "update_value": "U",
                        "delete_value": "D",
                        "on_delete": "soft_delete",
                    },
                    "watermark_column": "ts",
                    "watermark_type": "long",
                    "watermark_store": {"type": "metadata_table", "table_path": store},
                },
            }
        )
        for row in ((1, "A", "I", 1), (1, "A", "D", 2), (1, "A2", "I", 3)):
            spark.createDataFrame([row], self._SCHEMA).write.format("delta").mode("append").save(
                src
            )
            assert execute_thread(spark, thread).status == "success"
        assert self._rows(spark, tgt) == [(1, "A2", 3, False)]


@pytest.mark.spark
class TestCdcCountsOnlyChangedRows:
    """A CDC run counts only target rows the merge changed."""

    _SCHEMA = "id long, name string, op string, ts long"

    def _merge(
        self, spark: SparkSession, tgt: str, rows: list[tuple], *, on_delete: str
    ) -> dict[str, int]:
        cdc = CdcConfig(
            operation_column="op",
            insert_value="I",
            update_value="U",
            delete_value="D",
            on_delete=on_delete,  # type: ignore[arg-type]
        )
        write = WriteConfig(
            mode="merge",
            match_keys=["id"],
            soft_delete_column="is_deleted" if on_delete == "soft_delete" else None,
            soft_delete_value=True,
            soft_delete_active_value=False if on_delete == "soft_delete" else None,
        )
        load = LoadConfig(mode="cdc", cdc=cdc, watermark_column="ts", watermark_type="long")
        window = spark.createDataFrame(rows, self._SCHEMA)
        return execute_cdc_merge(spark, window, tgt, write, cdc, load_config=load)

    @staticmethod
    def _rows(spark: SparkSession, path: str) -> list[tuple]:
        return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())

    @pytest.mark.parametrize("on_delete", ["soft_delete", "hard_delete"])
    def test_phantom_delete_for_absent_key_counts_nothing(
        self, spark: SparkSession, tmp_delta_path, on_delete: str
    ) -> None:
        tgt = tmp_delta_path(f"count_absent_{on_delete}")
        self._merge(spark, tgt, [(1, "A", "I", 1)], on_delete=on_delete)
        before = TargetHandle(spark, tgt).current_version()
        counts = self._merge(spark, tgt, [(9, "X", "D", 2)], on_delete=on_delete)
        assert counts == {"inserts": 0, "updates": 0, "deletes": 0}
        assert TargetHandle(spark, tgt).current_version() == before

    def test_phantom_redelete_of_soft_deleted_row_counts_nothing(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("count_redelete")
        self._merge(spark, tgt, [(1, "A", "I", 1)], on_delete="soft_delete")
        assert self._merge(spark, tgt, [(1, "A", "D", 2)], on_delete="soft_delete") == {
            "inserts": 0,
            "updates": 0,
            "deletes": 1,
        }
        counts = self._merge(spark, tgt, [(1, "A", "D", 3)], on_delete="soft_delete")
        assert counts == {"inserts": 0, "updates": 0, "deletes": 0}
        assert self._rows(spark, tgt) == [(1, "A", 1, True)]

    def test_count_falls_back_when_versions_are_unreadable(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """A failed version read is never taken as 'nothing changed'."""
        tgt = tmp_delta_path("count_unreadable")
        self._merge(spark, tgt, [(1, "A", "I", 1)], on_delete="hard_delete")
        with patch.object(TargetHandle, "current_version", return_value=None):
            counts = self._merge(spark, tgt, [(9, "X", "D", 2)], on_delete="hard_delete")
        assert counts == {"inserts": 0, "updates": 0, "deletes": 1}

    def test_count_falls_back_when_the_post_merge_version_is_unreadable(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        tgt = tmp_delta_path("count_post_unreadable")
        self._merge(spark, tgt, [(1, "A", "I", 1)], on_delete="hard_delete")
        real = TargetHandle.current_version
        calls: list[int] = []

        def first_read_only(self: TargetHandle) -> int | None:
            calls.append(1)
            return real(self) if len(calls) == 1 else None

        with patch.object(TargetHandle, "current_version", first_read_only):
            counts = self._merge(spark, tgt, [(9, "X", "D", 2)], on_delete="hard_delete")
        assert counts == {"inserts": 0, "updates": 0, "deletes": 1}
