"""End-to-end integration tests for the load_config → execute_thread pipeline."""

import csv
import json
import logging
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_helpers import create_delta_table
from weevr.config import load_config
from weevr.engine import execute_thread
from weevr.engine.result import ThreadResult
from weevr.errors.exceptions import ExecutionError
from weevr.model.fact import FactConfig
from weevr.model.keys import KeyConfig
from weevr.model.pipeline import (
    DedupParams,
    DedupStep,
    JoinKeyPair,
    JoinParams,
    JoinStep,
    SortParams,
    SortStep,
    UnionParams,
    UnionStep,
)
from weevr.model.source import DedupConfig, Source
from weevr.model.target import ColumnMapping, Target
from weevr.model.thread import Thread
from weevr.model.types import SparkExpr
from weevr.model.write import WriteConfig

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def one_row_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only one-row Delta source shared across the module."""
    path = module_delta_path("one_row_src")
    create_delta_table(spark, path, [{"id": 1}])
    return path


@pytest.fixture(scope="module")
def fact_src(spark: SparkSession, module_delta_path) -> str:
    """Read-only fact source with a valid foreign key, shared across the module."""
    path = module_delta_path("fact_src")
    create_delta_table(spark, path, [{"sk_customer": 1, "amount": 100}])
    return path


_FIXTURE_DIR = Path(__file__).parent / "fixtures" / "threads"


def _thread(
    name: str,
    src: str,
    tgt: str,
    *,
    steps: list | None = None,
    write: WriteConfig | None = None,
    keys: KeyConfig | None = None,
    sources: dict[str, Source] | None = None,
    target: Target | None = None,
) -> Thread:
    """Construct a minimal Thread for integration testing."""
    return Thread(
        name=name,
        config_version="2.0",
        sources=sources or {"main": Source(type="delta", alias=src)},
        steps=steps or [],
        target=target or Target(path=tgt),
        write=write,
        keys=keys,
    )


class TestYamlLoadToExecute:
    """YAML config loaded via load_config() — overwrite, transforms, name, result fields, merge."""

    def test_simple_thread_content_correct(self, spark: SparkSession, tmp_delta_path) -> None:
        """Delta source — overwrite — verify target content."""
        src = tmp_delta_path("ec001_src")
        tgt = tmp_delta_path("ec001_tgt")
        create_delta_table(spark, src, [{"id": 1, "val": "a"}, {"id": 2, "val": "b"}])

        thread = load_config(
            _FIXTURE_DIR / "thread_simple.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt)
        assert written.count() == 2

    def test_transforms_thread_applies_all_steps(self, spark: SparkSession, tmp_delta_path) -> None:
        """All declared transform steps execute in sequence (filter, derive,
        select, drop, rename, cast)."""
        src = tmp_delta_path("ec004_src")
        tgt = tmp_delta_path("ec004_tgt")
        create_delta_table(
            spark,
            src,
            [{"id": 1, "amount": 100}, {"id": 2, "amount": -5}],
        )

        thread = load_config(
            _FIXTURE_DIR / "thread_transforms.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt)
        # filter(amount > 0) removes id=2; derive(doubled=amount*2); select/drop/rename/cast
        assert written.count() == 1
        row = written.collect()[0]
        assert row["id"] == 1
        assert row["total"] == "200"  # doubled=200 renamed to total, cast to string
        assert "amount" not in written.columns
        assert "doubled" not in written.columns

    def test_name_derived_from_file_path(self, tmp_delta_path, one_row_src) -> None:
        """Thread.name is derived from the YAML file path."""
        tgt = tmp_delta_path("ec014_tgt")

        thread = load_config(
            _FIXTURE_DIR / "thread_simple.thread",
            runtime_params={"src_path": one_row_src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        # Fixture lives under threads/ → name = stem of file
        assert thread.name == "thread_simple"

    def test_result_fields_populated_from_yaml_execution(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """ThreadResult carries correct status, name, rows, mode, and path."""
        src = tmp_delta_path("ec013_src")
        tgt = tmp_delta_path("ec013_tgt")
        create_delta_table(spark, src, [{"id": i} for i in range(3)])

        thread = load_config(
            _FIXTURE_DIR / "thread_simple.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        result = execute_thread(spark, thread)

        assert isinstance(result, ThreadResult)
        assert result.status == "success"
        assert result.thread_name == "thread_simple"
        assert result.rows_written == 3
        assert result.write_mode == "overwrite"
        assert result.target_path == tgt

    def test_merge_thread_via_yaml(self, spark: SparkSession, tmp_delta_path) -> None:
        """Merge write mode — update matched, insert new, ignore unmatched source."""
        src = tmp_delta_path("ec010_src")
        tgt = tmp_delta_path("ec010_tgt")
        # Pre-populate target
        create_delta_table(spark, tgt, [{"id": 1, "val": "old"}, {"id": 2, "val": "keep"}])
        # Source: updated id=1, new id=3
        create_delta_table(spark, src, [{"id": 1, "val": "new"}, {"id": 3, "val": "insert"}])

        thread = load_config(
            _FIXTURE_DIR / "thread_merge.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        result = execute_thread(spark, thread)

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt)
        rows = {r["id"]: r["val"] for r in written.collect()}
        assert rows[1] == "new"  # updated on match
        assert rows[2] == "keep"  # unchanged — not in source (on_no_match_source=ignore)
        assert rows[3] == "insert"  # inserted on no match in target


class TestFileSourceReaders:
    """File-format sources (CSV, JSON, Parquet) are read correctly."""

    def test_csv_source_read(self, spark: SparkSession, tmp_path) -> None:
        csv_path = str(tmp_path / "data.csv")
        tgt = str(tmp_path / "tgt_csv")
        with open(csv_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["id", "name"])
            writer.writeheader()
            writer.writerows([{"id": "1", "name": "alice"}, {"id": "2", "name": "bob"}])

        thread = Thread(
            name="csv_thread",
            config_version="2.0",
            sources={"main": Source(type="csv", path=csv_path, options={"header": "true"})},
            steps=[],
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 2

    def test_json_source_read(self, spark: SparkSession, tmp_path) -> None:
        json_path = str(tmp_path / "data.json")
        tgt = str(tmp_path / "tgt_json")
        rows = [{"id": 10, "val": "x"}, {"id": 20, "val": "y"}]
        with open(json_path, "w") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")

        thread = Thread(
            name="json_thread",
            config_version="2.0",
            sources={"main": Source(type="json", path=json_path)},
            steps=[],
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 2

    def test_parquet_source_read(self, spark: SparkSession, tmp_path) -> None:
        parquet_path = str(tmp_path / "data.parquet")
        tgt = str(tmp_path / "tgt_parquet")
        spark.createDataFrame([{"id": 5}, {"id": 6}]).write.parquet(parquet_path)

        thread = Thread(
            name="parquet_thread",
            config_version="2.0",
            sources={"main": Source(type="parquet", path=parquet_path)},
            steps=[],
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        assert result.status == "success"
        assert result.rows_written == 2


class TestSourceDedup:
    """Source-level deduplication removes duplicates before pipeline steps."""

    def test_source_dedup_removes_duplicates(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("ec003_src")
        tgt = tmp_delta_path("ec003_tgt")
        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField("ts", IntegerType()),
                StructField("val", StringType()),
            ]
        )
        create_delta_table(
            spark,
            src,
            [
                {"id": 1, "ts": 1, "val": "old"},
                {"id": 1, "ts": 2, "val": "new"},  # duplicate id, keep latest ts
                {"id": 2, "ts": 1, "val": "only"},
            ],
            schema=schema,
        )

        thread = Thread(
            name="dedup_thread",
            config_version="2.0",
            sources={
                "main": Source(
                    type="delta",
                    alias=src,
                    dedup=DedupConfig(keys=["id"], order_by="ts DESC"),
                )
            },
            steps=[],
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        assert result.rows_written == 2
        written = spark.read.format("delta").load(tgt)
        id1_row = [r for r in written.collect() if r["id"] == 1][0]
        assert id1_row["val"] == "new"  # latest ts survives


class TestPipelineStepTypes:
    """Dedup, sort, join, union pipeline steps via execute_thread."""

    def test_pipeline_dedup_step(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("dedup_src")
        tgt = tmp_delta_path("dedup_tgt")
        create_delta_table(spark, src, [{"id": 1, "v": 10}, {"id": 1, "v": 20}, {"id": 2, "v": 5}])

        # keep="last" sorts v descending; row_number=1 → highest v wins
        steps: list = [DedupStep(dedup=DedupParams(keys=["id"], order_by="v", keep="last"))]
        thread = _thread("dedup_pipe", src, tgt, steps=steps)
        result = execute_thread(spark, thread)

        assert result.rows_written == 2
        written = spark.read.format("delta").load(tgt)
        id1_vals = [r["v"] for r in written.collect() if r["id"] == 1]
        assert id1_vals == [20]

    def test_pipeline_sort_step(self, spark: SparkSession, tmp_delta_path) -> None:
        src = tmp_delta_path("sort_src")
        tgt = tmp_delta_path("sort_tgt")
        create_delta_table(spark, src, [{"id": 3}, {"id": 1}, {"id": 2}])

        steps: list = [SortStep(sort=SortParams(columns=["id"], ascending=True))]
        thread = _thread("sort_pipe", src, tgt, steps=steps)
        result = execute_thread(spark, thread)

        assert result.rows_written == 3
        written = spark.read.format("delta").load(tgt)
        ids = [r["id"] for r in written.collect()]
        assert ids == sorted(ids)

    def test_pipeline_union_step(self, spark: SparkSession, tmp_delta_path, one_row_src) -> None:
        src_b = tmp_delta_path("union_b")
        tgt = tmp_delta_path("union_tgt")
        create_delta_table(spark, src_b, [{"id": 2}])

        steps: list = [UnionStep(union=UnionParams(sources=["right"], mode="by_name"))]
        thread = Thread(
            name="union_pipe",
            config_version="2.0",
            sources={
                "main": Source(type="delta", alias=one_row_src),
                "right": Source(type="delta", alias=src_b),
            },
            steps=steps,
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        assert result.rows_written == 2


class TestJoins:
    """Join steps with null-safe and standard join modes.

    Uses semi joins so that only left-side columns appear in the result,
    avoiding the duplicate-column issue that arises from inner joins when
    both sides share a key column name.
    """

    def test_null_safe_semi_join_matches_null_keys(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """null_safe=True: NULL on left matches NULL on right (semi returns left cols only)."""
        src_left = tmp_delta_path("ns_left")
        src_right = tmp_delta_path("ns_right")
        tgt = tmp_delta_path("ns_tgt")

        schema = StructType(
            [
                StructField("k", StringType(), nullable=True),
                StructField("v", StringType()),
            ]
        )
        create_delta_table(
            spark,
            src_left,
            [{"k": None, "v": "left_null"}, {"k": "a", "v": "left_a"}],
            schema=schema,
        )
        create_delta_table(
            spark,
            src_right,
            [{"k": None, "v": "right_null"}, {"k": "b", "v": "right_b"}],
            schema=schema,
        )

        steps: list = [
            JoinStep(
                join=JoinParams(
                    source="right",
                    type="semi",
                    on=[JoinKeyPair(left="k", right="k")],
                    null_safe=True,
                )
            )
        ]
        thread = Thread(
            name="ns_join",
            config_version="2.0",
            sources={
                "main": Source(type="delta", alias=src_left),
                "right": Source(type="delta", alias=src_right),
            },
            steps=steps,
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        # null_safe=True: left.k=NULL matches right.k=NULL → 1 row returned
        assert result.rows_written == 1

    def test_standard_semi_join_does_not_match_null_keys(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """null_safe=False: NULL on left does not match NULL on right."""
        src_left = tmp_delta_path("std_left")
        src_right = tmp_delta_path("std_right")
        tgt = tmp_delta_path("std_tgt")

        schema = StructType(
            [
                StructField("k", StringType(), nullable=True),
                StructField("v", StringType()),
            ]
        )
        create_delta_table(
            spark,
            src_left,
            [{"k": None, "v": "left_null"}, {"k": "a", "v": "left_a"}],
            schema=schema,
        )
        create_delta_table(
            spark,
            src_right,
            [{"k": None, "v": "right_null"}, {"k": "a", "v": "right_a"}],
            schema=schema,
        )

        steps: list = [
            JoinStep(
                join=JoinParams(
                    source="right",
                    type="semi",
                    on=[JoinKeyPair(left="k", right="k")],
                    null_safe=False,
                )
            )
        ]
        thread = Thread(
            name="std_join",
            config_version="2.0",
            sources={
                "main": Source(type="delta", alias=src_left),
                "right": Source(type="delta", alias=src_right),
            },
            steps=steps,
            target=Target(path=tgt),
        )
        result = execute_thread(spark, thread)

        # null_safe=False: NULL != NULL → only k="a" matches → 1 row
        assert result.rows_written == 1


class TestKeyGeneration:
    """Surrogate key and change detection hash via YAML config."""

    def test_surrogate_key_generated_via_yaml(self, spark: SparkSession, tmp_delta_path) -> None:
        """Surrogate key column present with null-safe business key hashing."""
        src = tmp_delta_path("ec006_src")
        tgt = tmp_delta_path("ec006_tgt")
        create_delta_table(spark, src, [{"id": 1, "name": "alice"}, {"id": 2, "name": None}])

        thread = load_config(
            _FIXTURE_DIR / "thread_keys.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "sk" in written.columns
        # Both rows get a surrogate key (null is handled via sentinel)
        assert written.filter("sk IS NOT NULL").count() == 2

    def test_change_detection_hash_generated_via_yaml(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Change detection hash column is present and differs when data differs."""
        src = tmp_delta_path("ec007_src")
        tgt = tmp_delta_path("ec007_tgt")
        create_delta_table(spark, src, [{"id": 1, "name": "alice"}, {"id": 2, "name": "bob"}])

        thread = load_config(
            _FIXTURE_DIR / "thread_keys.thread",
            runtime_params={"src_path": src, "tgt_path": tgt},
        )
        assert isinstance(thread, Thread)
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "row_hash" in written.columns
        hashes = [r["row_hash"] for r in written.collect()]
        # Distinct data → distinct hashes
        assert len(set(hashes)) == 2


class TestTargetMapping:
    """Auto and explicit target mapping modes."""

    def test_auto_mapping_new_target_passes_all_columns(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Auto mapping with no existing target — all columns pass through."""
        src = tmp_delta_path("auto_new_src")
        tgt = tmp_delta_path("auto_new_tgt")
        create_delta_table(spark, src, [{"id": 1, "extra": "keep"}])

        thread = _thread("auto_new", src, tgt, target=Target(path=tgt, mapping_mode="auto"))
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "id" in written.columns
        assert "extra" in written.columns

    def test_auto_mapping_existing_target_narrows_columns(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Auto mapping with existing target — selects only matching columns."""
        src = tmp_delta_path("auto_exist_src")
        tgt = tmp_delta_path("auto_exist_tgt")
        # Existing target only has 'id'
        create_delta_table(spark, tgt, [{"id": 0}])
        # Source has 'id' + extra 'new_col'
        create_delta_table(spark, src, [{"id": 1, "new_col": "extra"}])

        thread = _thread("auto_exist", src, tgt, target=Target(path=tgt, mapping_mode="auto"))
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "id" in written.columns
        assert "new_col" not in written.columns

    def test_explicit_mapping_keeps_only_declared_columns(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Explicit mapping — only declared columns written."""
        src = tmp_delta_path("explicit_src")
        tgt = tmp_delta_path("explicit_tgt")
        create_delta_table(spark, src, [{"id": 1, "keep": "yes", "discard": "no"}])

        thread = _thread(
            "explicit_map",
            src,
            tgt,
            target=Target(
                path=tgt,
                mapping_mode="explicit",
                columns={"id": ColumnMapping(), "keep": ColumnMapping()},
            ),
        )
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert "id" in written.columns
        assert "keep" in written.columns
        assert "discard" not in written.columns


class TestWriteModes:
    """Write mode integration (merge covered in YAML tests, append here)."""

    def test_append_accumulates_rows(self, spark: SparkSession, tmp_delta_path) -> None:
        """Append mode adds rows to existing table."""
        src = tmp_delta_path("append_src")
        tgt = tmp_delta_path("append_tgt")
        create_delta_table(spark, tgt, [{"id": 0}])
        create_delta_table(spark, src, [{"id": 1}, {"id": 2}])

        thread = _thread("append_wrt", src, tgt, write=WriteConfig(mode="append"))
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert written.count() == 3  # 1 existing + 2 appended

    def test_overwrite_replaces_existing_rows(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Overwrite mode replaces all existing content."""
        tgt = tmp_delta_path("ow_tgt")
        create_delta_table(spark, tgt, [{"id": 99}, {"id": 100}])

        thread = _thread("ow_wrt", one_row_src, tgt, write=WriteConfig(mode="overwrite"))
        execute_thread(spark, thread)

        written = spark.read.format("delta").load(tgt)
        assert written.count() == 1
        assert written.collect()[0]["id"] == 1


class TestFactValidation:
    """Fact validation: blocking existence pre-write, sentinel advisory post-write."""

    def _fact_thread(
        self,
        name: str,
        src: str,
        tgt: str,
        foreign_keys: list[str],
        *,
        write: WriteConfig | None = None,
        target: Target | None = None,
    ) -> Thread:
        return _thread(
            name,
            src,
            tgt,
            target=target or Target(path=tgt, fact=FactConfig(foreign_keys=foreign_keys)),
            write=write,
        )

    def test_missing_fk_column_aborts_before_write(
        self, spark: SparkSession, tmp_delta_path, fact_src
    ) -> None:
        """A missing FK column raises ExecutionError and nothing is written."""
        tgt = tmp_delta_path("fact_err_tgt")

        thread = self._fact_thread("fact_err", fact_src, tgt, ["sk_customer", "sk_product"])
        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)

        assert [(d.code, d.expected) for d in exc_info.value.diagnostics] == [
            ("E104", ("sk_product",))
        ]
        assert not (Path(tgt) / "_delta_log").exists()

    def test_sentinel_advisory_warns_after_successful_write(
        self, spark: SparkSession, tmp_delta_path, fact_src, caplog
    ) -> None:
        """A sentinel-free fact still writes; the advisory WARN fires post-write."""
        tgt = tmp_delta_path("fact_warn_tgt")

        thread = self._fact_thread("fact_warn", fact_src, tgt, ["sk_customer"])
        with caplog.at_level(logging.WARNING, logger="weevr.operations.fact"):
            result = execute_thread(spark, thread)

        assert result.status == "success"
        assert spark.read.format("delta").load(tgt).count() == 1
        assert any(r.name == "weevr.operations.fact" for r in caplog.records)
        assert result.telemetry is not None
        assert [(d.code, d.node) for d in result.telemetry.diagnostics] == [("E114", "fact_warn")]

    def test_advisory_evaluates_written_table_not_pipeline_frame(
        self, spark: SparkSession, tmp_delta_path, fact_src, caplog
    ) -> None:
        """Appending sentinel-free rows onto history that has sentinels → no WARN.

        The advisory reads the written table; the in-flight DataFrame alone
        (no sentinels) would have WARNed under pre-write checking.
        """
        tgt = tmp_delta_path("fact_hist_tgt")
        create_delta_table(spark, tgt, [{"sk_customer": -1, "amount": 0}])

        thread = self._fact_thread(
            "fact_hist", fact_src, tgt, ["sk_customer"], write=WriteConfig(mode="append")
        )
        with caplog.at_level(logging.WARNING, logger="weevr.operations.fact"):
            result = execute_thread(spark, thread)

        assert result.status == "success"
        assert not any(
            r.name == "weevr.operations.fact" and r.levelno == logging.WARNING
            for r in caplog.records
        )

    def test_sentinel_advisory_fires_for_alias_target(
        self, spark: SparkSession, fact_src, caplog
    ) -> None:
        """The post-write advisory reads table-alias targets via the
        metastore, not just filesystem paths."""
        alias = "fact_alias_advisory_tgt"

        try:
            target = Target(alias=alias, fact=FactConfig(foreign_keys=["sk_customer"]))
            thread = self._fact_thread(
                "fact_alias",
                fact_src,
                alias,
                ["sk_customer"],
                write=WriteConfig(mode="append"),
                target=target,
            )
            with caplog.at_level(logging.WARNING, logger="weevr.operations.fact"):
                result = execute_thread(spark, thread)

            assert result.status == "success"
            assert spark.read.format("delta").table(alias).count() == 1
            assert any(r.name == "weevr.operations.fact" for r in caplog.records)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {alias}")

    def test_advisory_read_failure_never_fails_run(
        self, spark: SparkSession, tmp_delta_path, fact_src, caplog, monkeypatch
    ) -> None:
        """A failing post-write table read never fails the run; it is
        recorded as an E124 warning on the thread's node."""
        import weevr.engine.executor as executor_mod

        tgt = tmp_delta_path("fact_boom_tgt")

        def _unreadable(*args, **kwargs):
            raise RuntimeError("table unreadable")

        monkeypatch.setattr(executor_mod, "read_delta", _unreadable)

        thread = self._fact_thread("fact_boom", fact_src, tgt, ["sk_customer"])
        with caplog.at_level(logging.WARNING, logger="weevr.engine.executor"):
            result = execute_thread(spark, thread)

        assert result.status == "success"
        assert spark.read.format("delta").load(tgt).count() == 1
        assert result.telemetry is not None
        assert [(d.code, d.node, d.expected) for d in result.telemetry.diagnostics] == [
            ("E124", "fact_boom", ("RuntimeError",))
        ]
        assert any(
            r.name == "weevr.engine.executor" and r.levelno == logging.WARNING and r.exc_info
            for r in caplog.records
        )

    def test_advisory_skips_fk_dropped_by_mapping(
        self, spark: SparkSession, tmp_delta_path, fact_src, caplog
    ) -> None:
        """An FK dropped by explicit mapping is absent post-write — the run
        still succeeds and no advisory fires for it."""
        tgt = tmp_delta_path("fact_map_tgt")

        target = Target(
            path=tgt,
            mapping_mode="explicit",
            columns={"amount": ColumnMapping()},
            fact=FactConfig(foreign_keys=["sk_customer"]),
        )
        thread = self._fact_thread("fact_map", fact_src, tgt, ["sk_customer"], target=target)
        with caplog.at_level(logging.WARNING, logger="weevr.operations.fact"):
            result = execute_thread(spark, thread)

        assert result.status == "success"
        written = spark.read.format("delta").load(tgt)
        assert "sk_customer" not in written.columns
        assert not any(
            r.name == "weevr.operations.fact" and r.levelno == logging.WARNING
            for r in caplog.records
        )


class TestErrorWrapping:
    """Errors are wrapped as ExecutionError with thread context."""

    def test_invalid_filter_expression_raises_execution_error(
        self, spark: SparkSession, tmp_delta_path, one_row_src
    ) -> None:
        """Invalid Spark expression in a filter step → ExecutionError with thread_name."""
        from weevr.model.pipeline import FilterParams, FilterStep

        tgt = tmp_delta_path("err_tgt")

        steps: list = [
            FilterStep(filter=FilterParams(expr=SparkExpr("NOT_A_VALID_COLUMN_XYZ > 0")))
        ]
        thread = _thread("err_filter", one_row_src, tgt, steps=steps)

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)

        assert exc_info.value.thread_name == "err_filter"

    def test_missing_source_raises_execution_error_with_thread_name(
        self, spark: SparkSession, tmp_delta_path
    ) -> None:
        """Non-existent source path → ExecutionError carries thread_name."""
        tgt = tmp_delta_path("err_tgt2")
        thread = _thread("missing_src_thread", "/nonexistent/path/abc", tgt)

        with pytest.raises(ExecutionError) as exc_info:
            execute_thread(spark, thread)

        assert exc_info.value.thread_name == "missing_src_thread"
