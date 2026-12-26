"""``drift.data_type: widen``: a column grows to hold the output, in every write path."""

from __future__ import annotations

import re
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

from documents import thread_body, write_named, write_project
from resolving import load_failure
from weevr.engine.executor import execute_thread
from weevr.errors import ExecutionError, SchemaDriftError
from weevr.operations.table_storage import widen_column
from weevr.operations.type_fit import can_widen, widenings
from weevr.operations.warp import _column_of
from weevr.telemetry.collector import SpanCollector

from .test_drift_integration import ROUTES, Route, codes

WIDEN = {"data_type": "widen"}
ON = {"properties": {"delta.enableTypeWidening": "true"}}
INT, LONG = "id long, name string, v int", "id long, name string, v long"
BIG = 2**40

TYPES: list[DataType] = [
    ByteType(),
    ShortType(),
    IntegerType(),
    LongType(),
    FloatType(),
    DoubleType(),
    DecimalType(3, 0),
    DecimalType(5, 0),
    DecimalType(10, 0),
    DecimalType(12, 2),
    DecimalType(13, 4),
    DecimalType(19, 0),
    DecimalType(20, 0),
    DecimalType(22, 2),
    DateType(),
    TimestampType(),
    TimestampNTZType(),
    StringType(),
]


@pytest.fixture(params=list(ROUTES))
def route(request: pytest.FixtureRequest, spark: SparkSession, tmp_path: Path) -> Route:
    return Route(spark, tmp_path, request.param)


def _types(route: Route) -> dict[str, str]:
    return dict(route.spark.read.format("delta").load(route.path).dtypes)


def _values(route: Route) -> dict[str, Any]:
    return {row["name"]: row["v"] for row in route.rows()}


def _storage_codes(result: Any) -> list[str]:
    return [d.code for d in result.telemetry.diagnostics if d.code.startswith("S2")]


@pytest.mark.spark
@pytest.mark.parametrize("stored", TYPES, ids=lambda kind: kind.simpleString())
def test_the_supported_pairs_are_what_delta_accepts(
    spark: SparkSession, tmp_path: Path, stored: DataType
) -> None:
    accepted, expected = set(), set()
    for at, wider in enumerate(TYPES):
        if wider == stored:
            continue
        table = f"delta.`{tmp_path / str(at)}`"
        spark.sql(
            f"CREATE TABLE {table} (v {stored.simpleString()}) USING delta "
            "TBLPROPERTIES ('delta.enableTypeWidening'='true', "
            "'delta.feature.timestampNtz'='supported')"
        )
        if can_widen(stored, wider):
            expected.add(wider.simpleString())
        try:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN v TYPE {wider.simpleString()}")
        except Exception:  # noqa: S112
            continue
        accepted.add(wider.simpleString())
    assert accepted == expected


@pytest.mark.spark
def test_a_date_widens_only_with_the_tables_feature(spark: SparkSession, tmp_path: Path) -> None:
    assert can_widen(DateType(), TimestampNTZType())
    change = "ALTER COLUMN v TYPE timestamp_ntz"
    on = "'delta.enableTypeWidening'='true'"
    plain, ntz = f"delta.`{tmp_path / 'a'}`", f"delta.`{tmp_path / 'b'}`"
    spark.sql(f"CREATE TABLE {plain} (v date) USING delta TBLPROPERTIES ({on})")
    with pytest.raises(Exception, match="(?i)ntz|not supported|feature"):
        spark.sql(f"ALTER TABLE {plain} {change}")
    feature = "'delta.feature.timestampNtz'='supported'"
    spark.sql(f"CREATE TABLE {ntz} (v date) USING delta TBLPROPERTIES ({on}, {feature})")
    spark.sql(f"ALTER TABLE {ntz} {change}")


@pytest.mark.parametrize(
    ("stored", "incoming", "wider"),
    [
        (IntegerType(), LongType(), "bigint"),
        (ShortType(), FloatType(), "double"),
        (FloatType(), IntegerType(), "double"),
        (ByteType(), DecimalType(3, 1), "decimal(11,1)"),
        (IntegerType(), DecimalType(5, 2), "decimal(12,2)"),
        (LongType(), DecimalType(10, 2), "decimal(22,2)"),
        (DecimalType(10, 2), DecimalType(8, 4), "decimal(12,4)"),
        (DecimalType(10, 2), LongType(), "decimal(21,2)"),
        (DateType(), TimestampNTZType(), "timestamp_ntz"),
        (DecimalType(38, 0), DecimalType(10, 2), None),
        (LongType(), DoubleType(), None),
        (DecimalType(10, 2), DoubleType(), None),
        (DateType(), TimestampType(), None),
        (IntegerType(), StringType(), None),
        (StringType(), IntegerType(), None),
    ],
)
def test_the_new_type_holds_both(stored: DataType, incoming: DataType, wider: str | None) -> None:
    plan = widenings(incoming, stored, ("v",))
    assert (None if plan is None else plan[0][1].simpleString()) == wider
    if plan is not None:
        assert can_widen(stored, plan[0][1])
        assert widenings(incoming, plan[0][1], ("v",)) == []


@pytest.mark.spark
class TestEveryRoute:
    def test_a_new_table_widens_when_the_type_grows(self, route: Route) -> None:
        assert codes(route.run(INT, (1, "a", 1), (3, "c", 3), drift=WIDEN)) == []
        result = route.run(LONG, (1, "a2", BIG), (2, "b", BIG + 1), drift=WIDEN)
        assert codes(result) == ["E133"] and _storage_codes(result) == []
        assert _types(route)["v"] == "bigint"
        found = _values(route)
        assert (found["a2"], found["b"]) == (BIG, BIG + 1)
        assert found.get("c", 3) == 3
        assert result.telemetry is not None
        [drift] = result.telemetry.drift
        assert (drift.kind, drift.action, drift.columns) == ("data_type", "widen", ["v"])
        # Once widened it fits, and so does the old type.
        assert codes(route.run(INT, (4, "d", 4), drift=WIDEN)) == []
        assert _values(route)["d"] == 4

    def test_without_the_option_nothing_widens(self, route: Route) -> None:
        route.target = {"storage": ON}
        route.run(INT, (1, "a", 1))
        for drift in (None, {"columns": "add"}):
            with pytest.raises(SchemaDriftError):
                route.run(LONG, (1, "a2", 1), drift=drift)
        assert _types(route)["v"] == "int"

    def test_a_type_delta_can_not_reach_stops_the_thread(self, route: Route) -> None:
        route.run(LONG, (1, "a", 1), drift=WIDEN)
        version = route.version()
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run("id long, name string, v double", (1, "a2", 1.5), drift=WIDEN)
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]
        assert "can't widen" in str(exc_info.value)
        assert route.version() == version

    def test_an_existing_table_with_widening_off_says_so(self, route: Route) -> None:
        route.run(INT, (1, "a", 1))
        result = route.run(INT, (1, "a2", 2), drift=WIDEN)
        assert _storage_codes(result) == ["S205"]
        with pytest.raises(SchemaDriftError, match="type widening is off"):
            route.run(LONG, (1, "a3", BIG), drift=WIDEN)
        assert _types(route)["v"] == "int"

    def test_reconcile_turns_it_on_and_widens(self, route: Route) -> None:
        route.run(INT, (1, "a", 1))
        route.target = {"storage": {"reconcile": True}}
        result = route.run(LONG, (1, "a2", BIG), drift=WIDEN)
        assert _storage_codes(result) == ["S203"] and codes(result) == ["E133"]
        assert _values(route)["a2"] == BIG
        assert _storage_codes(route.run(LONG, (1, "a3", 1), drift=WIDEN)) == []

    def test_nested_parts_widen_by_name(self, route: Route) -> None:
        old = "id long, name string, v struct<`a-b`: int, l: array<struct<n: int>>, k: string>"
        new = "id long, name string, v struct<l: array<struct<n: long>>, k: string, `a-b`: long>"
        route.run(old, (1, "a", (1, [(1,)], "x")), drift=WIDEN)
        route.run(new, (1, "b", ([(BIG,)], "y", BIG)), drift=WIDEN)
        value = _values(route)["b"]
        assert (value["a-b"], value["l"][0]["n"], value["k"]) == (BIG, BIG, "y")

    def test_it_works_beside_a_new_and_a_missing_column(self, route: Route) -> None:
        route.run("id long, name string, v int, w int", (1, "a", 1, 1), drift=WIDEN)
        both = {**WIDEN, "columns": "add"}
        result = route.run(f"{LONG}, x int", (1, "a2", BIG, 7), drift=both)
        assert sorted(codes(result)) == ["E129", "E133", "E133"]
        [row] = [row for row in route.rows() if row["name"] == "a2"]
        assert (row["v"], row["w"], row["x"]) == (BIG, None, 7)


@pytest.mark.spark
class TestWidening:
    def test_an_overwrite_keeps_clustering(self, spark: SparkSession, tmp_path: Path) -> None:
        route = Route(spark, tmp_path, "overwrite")
        route.target = {"storage": {"cluster_by": ["id"]}}
        route.run(INT, (1, "a", 1), drift=WIDEN)
        route.run(LONG, (2, "b", BIG), drift=WIDEN)
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{route.path}`").collect()[0]
        assert detail["clusteringColumns"] == ["id"]
        assert (_types(route)["v"], _values(route)) == ("bigint", {"b": BIG})

    def test_restoring_brings_back_the_old_type_and_rows(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "merge")
        route.run(INT, (1, "a", 1), drift=WIDEN)
        before = route.version()
        route.run(LONG, (1, "b", BIG), drift=WIDEN)
        spark.sql(f"RESTORE TABLE delta.`{route.path}` TO VERSION AS OF {before}")
        assert (_types(route)["v"], _values(route)) == ("int", {"a": 1})
        route.run(LONG, (1, "b", BIG), drift=WIDEN)
        assert _values(route) == {"b": BIG}

    def test_history_and_previous_values_widen_too(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "type-1")
        block = ROUTES["type-1"]["target"]["dimension"]
        route.target = {"dimension": {**block, "previous_columns": {"old_v": "v"}}}
        route.run(INT, (1, "a", 1), drift=WIDEN)
        route.run(LONG, (1, "b", BIG), drift=WIDEN)
        route.run(LONG, (1, "c", 5), drift=WIDEN)
        [row] = route.rows()
        assert (row["v"], row["old_v"]) == (5, BIG)

    @pytest.mark.parametrize("grows", [False, True], ids=["other-grows", "tracked-grows"])
    def test_a_previous_value_of_another_type_stops_only_its_own_column(
        self, spark: SparkSession, tmp_path: Path, grows: bool
    ) -> None:
        route = Route(spark, tmp_path, "type-1")
        block = ROUTES["type-1"]["target"]["dimension"]
        route.run(
            "id long, name string, v int, w int, old_v string", (1, "a", 1, 1, "0"), drift=WIDEN
        )
        route.target = {"dimension": {**block, "previous_columns": {"old_v": "v"}}}
        columns = "id long, name string, v {}, w {}".format(
            *(("long", "int") if grows else ("int", "long"))
        )
        if grows:
            with pytest.raises(SchemaDriftError, match="old_v from string to bigint"):
                route.run(columns, (1, "b", BIG, 1), drift=WIDEN)
            assert _types(route)["v"] == "int"
        else:
            route.run(columns, (1, "b", 2, BIG), drift=WIDEN)
            [row] = route.rows()
            assert (row["v"], row["old_v"], row["w"]) == (2, "1", BIG)

    def test_an_integer_grows_to_a_decimal_that_holds_both(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(INT, (1, "a", 2_000_000_000), drift=WIDEN)
        route.run("id long, name string, v decimal(5,2)", (2, "b", Decimal("1.25")), drift=WIDEN)
        assert _types(route)["v"] == "decimal(12,2)"
        assert _values(route) == {"a": Decimal("2000000000.00"), "b": Decimal("1.25")}

    def test_a_warp_that_must_hold_stops_it_before_the_change(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(INT, (1, "a", 1), drift=WIDEN)
        route.warp = [
            {"name": "id", "type": "bigint"},
            {"name": "name", "type": "string"},
            {"name": "v", "type": "int"},
        ]
        route.target = {"on_warp_violation": "abort"}
        with pytest.raises(Exception, match="[Ww]arp"):
            route.run(LONG, (2, "b", BIG), drift=WIDEN)
        assert _types(route)["v"] == "int"

    def test_a_date_without_the_feature_changes_nothing(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        route = Route(spark, tmp_path, "append")
        # The source can hold the type; the target can't.
        spark.sql(f"CREATE TABLE delta.`{tmp_path / 'source'}` (x timestamp_ntz) USING delta")
        route.run(f"{INT}, d date", (1, "a", 1, None), drift=WIDEN)
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(f"{LONG}, d timestamp_ntz", (2, "b", BIG, None), drift=WIDEN)
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]
        assert "d from date to timestamp_ntz" in str(exc_info.value)
        assert _types(route)["v"] == "int"

    def test_a_refused_change_reports_each_problem_once(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from weevr.engine.runner import failed_thread_node

        route = Route(spark, tmp_path, "append")
        route.run(f"{INT}, w int", (1, "a", 1, 1), drift=WIDEN)
        frame = spark.createDataFrame([(2, "b", BIG, BIG, "x")], f"{LONG}, w long, extra string")
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            str(tmp_path / "source")
        )

        def second_fails(session: SparkSession, target: str, path: tuple[str, ...], kind: str):
            if path == ("w",):
                raise RuntimeError("no more changes")
            widen_column(session, target, path, kind)

        monkeypatch.setattr("weevr.engine.executor.widen_column", second_fails)
        collector = SpanCollector("0" * 32)
        with pytest.raises(SchemaDriftError, match="no more changes") as exc_info:
            execute_thread(spark, route.thread(WIDEN), collector=collector)
        node = failed_thread_node(collector, None, list(exc_info.value.diagnostics))
        assert node is not None
        assert sorted(d.code for d in node.diagnostics) == ["E127", "E128", "E133"]
        assert (_types(route)["v"], _types(route)["w"]) == ("bigint", "int")

    def test_a_new_struct_field_is_named_as_such(self, spark: SparkSession, tmp_path: Path) -> None:
        route = Route(spark, tmp_path, "append")
        route.run("id long, name string, v struct<a: int>", (1, "a", (1,)), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="drift.columns: add adds it") as exc_info:
            route.run(
                "id long, name string, v struct<a: int, b: int>", (1, "a", (1, 2)), drift=WIDEN
            )
        assert "can't widen" not in str(exc_info.value)

    @pytest.mark.parametrize("name", ["merge", "cdc", "type-1", "scd2"])
    def test_a_batch_with_bad_keys_leaves_the_table_as_it_is(
        self, spark: SparkSession, tmp_path: Path, name: str
    ) -> None:
        route = Route(spark, tmp_path, name)
        route.run(INT, (1, "a", 1), drift=WIDEN)
        with pytest.raises(ExecutionError) as exc_info:
            route.run(LONG, (None, "b", BIG), drift=WIDEN)
        assert "E102" in [d.code for d in exc_info.value.diagnostics]
        assert _types(route)["v"] == "int"

    @pytest.mark.parametrize(
        ("option", "code"), [(None, "E127"), ("widen", None)], ids=["abort", "widen"]
    )
    def test_a_generated_column_does_not_widen_on_its_own(
        self, spark: SparkSession, tmp_path: Path, option: str | None, code: str | None
    ) -> None:
        route = Route(spark, tmp_path, "append")
        route.target = {"storage": ON, "audit_columns": {"_batch": "cast(1 as int)"}}
        route.run(INT, (1, "a", 1))
        route.target = {"storage": ON, "audit_columns": {"_batch": "cast(1 as bigint)"}}
        drift = {"columns": "add", **({"data_type": option} if option else {})}
        if code is None:
            route.run(INT, (2, "b", 2), drift=drift)
            return
        with pytest.raises(SchemaDriftError, match="_batch from int to bigint") as exc_info:
            route.run(INT, (2, "b", 2), drift=drift)
        report = exc_info.value.drift_report
        assert report is not None
        assert [d.code for d in report.diagnostics] == ["E127"]
        assert [(o.kind, o.action) for o in report.outcomes] == [("data_type", "abort")]
        assert _types(route)["_batch"] == "int"

    def test_a_write_that_fails_later_still_reports_it(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from weevr.engine.runner import failed_thread_node

        route = Route(spark, tmp_path, "append")
        route.run(INT, (1, "a", 1), drift=WIDEN)
        frame = spark.createDataFrame([(2, "b", BIG)], LONG)
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            str(tmp_path / "source")
        )

        def fail(*args: Any, **kwargs: Any) -> int:
            raise RuntimeError("disk full")

        monkeypatch.setattr("weevr.engine.executor.write_target", fail)
        collector = SpanCollector("0" * 32)
        with pytest.raises(Exception, match="disk full"):
            execute_thread(spark, route.thread(WIDEN), collector=collector)
        node = failed_thread_node(collector, None, [])
        assert node is not None and [d.code for d in node.diagnostics] == ["E133"]


@pytest.mark.spark
class TestGeneratedKeys:
    """A key hashed from a widened column has to find the rows it made before."""

    @pytest.fixture()
    def keyed(
        self, spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> Callable[..., Route]:
        def make(**keys: Any) -> Route:
            sk = {"name": "sk", "columns": ["id"], **keys.pop("surrogate_key", {})}
            write = {"mode": "merge", "match_keys": ["sk"]}
            blocks = {"write": write, "keys": {"surrogate_key": sk, **keys}}
            monkeypatch.setitem(ROUTES, "keyed", blocks)
            return Route(spark, tmp_path, "keyed")

        return make

    KEYS: dict[str, dict[str, Any]] = {
        "sha256": {},
        "legacy": {"hash_encoding": "legacy"},
        "xxhash64": {"surrogate_key": {"algorithm": "xxhash64"}},
        "concat": {
            "surrogate_key": {"algorithm": "concat", "columns": ["id", "part"], "separator": "|"}
        },
        "copy": {"surrogate_key": {"algorithm": "copy"}},
        "copy-text": {"surrogate_key": {"algorithm": "copy", "output": "string"}},
    }
    CHANGES: list[tuple[str, str, Any, Any]] = [
        ("tinyint", "int", 1, 1),
        ("int", "long", 1, 1),
        ("int", "double", 1, 1.0),
        ("float", "double", 0.1, 0.1),
        ("int", "decimal(5,2)", 1, Decimal("1.00")),
        ("long", "decimal(22,0)", 1, Decimal("1")),
        ("decimal(5,1)", "decimal(5,2)", Decimal("1.5"), Decimal("1.50")),
        ("decimal(5,1)", "decimal(7,1)", Decimal("1.5"), Decimal("1.5")),
    ]

    @pytest.mark.parametrize("change", CHANGES, ids=lambda c: f"{c[0]}-{c[1]}")
    @pytest.mark.parametrize("key", list(KEYS))
    def test_one_row_per_key_whatever_makes_it(
        self, keyed: Any, key: str, change: tuple[str, str, Any, Any]
    ) -> None:
        old, new, first, second = change
        route = keyed(**self.KEYS[key])
        route.run(f"id {old}, part string, name string", (first, "p", "a"), drift=WIDEN)
        before, [stored] = _types(route), route.rows()
        columns, batch = f"id {new}, part string, name string", (second, "p", "b")
        # A float's value isn't the double's: 0.1 and 0.1 don't match.
        if new in ("int", "long") or (key == "copy" and old != "float"):
            route.run(columns, batch, drift=WIDEN)
            [row] = route.rows()
            assert row["name"] == "b"
            if key == "copy":
                assert row["sk"] == row["id"] and _types(route)["sk"] == _types(route)["id"]
            else:
                assert row["sk"] == stored["sk"]
        else:
            with pytest.raises(SchemaDriftError, match="generated key|matched on it"):
                route.run(columns, batch, drift=WIDEN)
            assert (_types(route), route.rows()) == (before, [stored])

    def test_a_copied_key_keeps_each_value(self, keyed: Any) -> None:
        route = keyed(surrogate_key={"algorithm": "copy"})
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        route.run("id double, name string", (1.0, "a2"), (1.5, "b"), drift=WIDEN)
        assert sorted((row["sk"], row["name"]) for row in route.rows()) == [(1.0, "a2"), (1.5, "b")]

    def test_a_copied_key_too_narrow_for_its_column_stops_first(self, keyed: Any) -> None:
        # The key column was made as a string, which nothing widens to or from.
        route = keyed(surrogate_key={"algorithm": "copy", "output": "string"})
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        route = keyed(surrogate_key={"algorithm": "copy"})
        with pytest.raises(SchemaDriftError, match="sk from string to bigint"):
            route.run("id long, name string", (BIG, "b"), drift=WIDEN)
        assert _types(route)["id"] == "int"

    def test_a_key_over_a_copied_key_is_protected(self, keyed: Any) -> None:
        extra = {"hashed": {"name": "hk", "columns": ["sk"]}}
        route = keyed(surrogate_key={"algorithm": "copy"}, additional_keys=extra)
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="generated key"):
            route.run("id double, name string", (1.0, "b"), drift=WIDEN)
        assert (_types(route)["id"], _types(route)["sk"]) == ("int", "int")

    @pytest.mark.parametrize("name", ["merge", "cdc", "type-1", "scd2"])
    def test_a_float_rows_are_matched_on_is_not_widened(
        self, spark: SparkSession, tmp_path: Path, name: str
    ) -> None:
        if name in ("type-1", "scd2"):
            # Without a key made from ``id``, only the matching is at stake.
            block = ROUTES[name]["target"]["dimension"]
            surrogate = {"name": "sk", "columns": ["name"]}
            target = {"dimension": {**block, "surrogate_key": surrogate}}
        else:
            target = {}
        route = Route(spark, tmp_path, name)
        route.target = target
        route.run("id float, name string", (0.1, "a"), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="matched on it"):
            route.run("id double, name string", (0.1, "a"), drift=WIDEN)
        assert _types(route)["id"] == "float"

    def test_a_column_no_key_uses_still_widens(self, keyed: Any) -> None:
        route = keyed()
        route.run(INT, (1, "a", 1), drift=WIDEN)
        route.run("id long, name string, v double", (1, "b", 1.5), drift=WIDEN)
        assert _values(route) == {"b": 1.5}

    @pytest.mark.parametrize("name", ["type-1", "scd2"])
    def test_a_dimensions_key_is_protected_too(
        self, spark: SparkSession, tmp_path: Path, name: str
    ) -> None:
        route = Route(spark, tmp_path, name)
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="generated key"):
            route.run("id double, name string", (1.0, "b"), drift=WIDEN)

    def test_a_mapped_column_counts_by_its_expression(self, keyed: Any) -> None:
        route = keyed(surrogate_key={"columns": ["code"]})
        route.target = {"columns": {"id": {"expr": "code"}}}
        route.run("code int, id int, name string", (1, 1, "a"), drift=WIDEN)
        # The table keeps ``code`` too under auto mapping, and it is what changed.
        with pytest.raises(SchemaDriftError, match="generated key"):
            route.run("code double, id int, name string", (1.0, 1, "b"), drift=WIDEN)

    @pytest.mark.parametrize("grows", [True, False], ids=["input-grows", "other-column-grows"])
    def test_a_mapped_column_counts_only_when_the_table_lacks_the_input(
        self, keyed: Any, grows: bool
    ) -> None:
        route = keyed(surrogate_key={"columns": ["code"]})
        columns = {"id": {}, "name": {}, "v": {"expr": "code * rate"}, "code": {}, "sk": {}}
        if grows:
            columns = {"id": {"expr": "code"}, "name": {}, "sk": {}}
        route.target = {"mapping_mode": "explicit", "columns": columns}
        route.run("id int, name string, code int, rate int", (1, "a", 1, 2), drift=WIDEN)
        if grows:
            with pytest.raises(SchemaDriftError, match="id from int to double"):
                route.run(
                    "id int, name string, code double, rate int", (1, "b", 1.0, 2), drift=WIDEN
                )
        else:
            route.run("id int, name string, code int, rate double", (1, "b", 1, 2.5), drift=WIDEN)
            assert _values(route) == {"b": 2.5}

    HIDDEN: dict[str, tuple[dict[str, Any], dict[str, Any], str]] = {
        # The hash is over a copied key whose own column isn't kept.
        "copied": (
            {
                "surrogate_key": {"algorithm": "copy"},
                "additional_keys": {"hk": {"name": "hk", "columns": ["sk"]}},
            },
            {"columns": {"id": {"discard": True}}},
            "sk",
        ),
        # The hash is over a column a step derives and the target doesn't keep.
        "derived": (
            {"surrogate_key": {"columns": ["nk"]}},
            {"columns": {"nk": {"discard": True}}},
            "id",
        ),
        # An expression that uses the column says nothing about its type.
        "mentioned": (
            {"surrogate_key": {"columns": ["nk"]}},
            {"columns": {"nk": {"discard": True}, "flag": {"expr": "nk is not null"}}},
            "id",
        ),
        # Neither does a cast to another type under another name.
        "retyped": (
            {"surrogate_key": {"columns": ["nk"]}},
            {
                "columns": {
                    "nk": {"discard": True},
                    "nks": {"expr": "nk", "type": "string"},
                }
            },
            "id",
        ),
        # A bare name, in backticks, does: the column holds the value itself.
        "renamed": (
            {"surrogate_key": {"columns": ["nk"]}},
            {"columns": {"nk": {"discard": True}, "id": {"expr": "`NK`"}}},
            "id",
        ),
    }

    @pytest.mark.parametrize("new", ["long", "double"])
    @pytest.mark.parametrize("case", list(HIDDEN))
    def test_an_input_the_table_does_not_hold(
        self, keyed: Any, monkeypatch: pytest.MonkeyPatch, case: str, new: str
    ) -> None:
        keys, target, kept = self.HIDDEN[case]
        route = keyed(**keys)
        hashed = "hk" if case == "copied" else "sk"
        steps = [{"derive": {"columns": {"nk": "id"}}}]
        blocks = {**ROUTES["keyed"], "write": {"mode": "merge", "match_keys": [hashed]}}
        monkeypatch.setitem(
            ROUTES, "keyed", blocks if case == "copied" else {**blocks, "steps": steps}
        )
        route.target = target
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        before, [stored] = _types(route), route.rows()
        batch = (1 if new == "long" else 1.0, "b")
        if new == "long":
            route.run(f"id {new}, name string", batch, drift=WIDEN)
            [row] = route.rows()
            assert (row["name"], row[hashed], row[kept]) == ("b", stored[hashed], 1)
            assert _types(route)[kept] == "bigint"
        else:
            with pytest.raises(SchemaDriftError, match="generated key"):
                route.run(f"id {new}, name string", batch, drift=WIDEN)
            assert (_types(route), route.rows()) == (before, [stored])

    def test_an_input_the_output_stopped_sending_counts_as_not_held(
        self, keyed: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        route = keyed(surrogate_key={"columns": ["nk"]})
        monkeypatch.setitem(
            ROUTES, "keyed", {**ROUTES["keyed"], "steps": [{"derive": {"columns": {"nk": "id"}}}]}
        )
        route.run("id int, name string", (1, "a"), drift=WIDEN)
        route.target = {"columns": {"nk": {"discard": True}}}
        with pytest.raises(SchemaDriftError, match="generated key"):
            route.run("id double, name string", (1.0, "b"), drift=WIDEN)
        assert _types(route)["id"] == "int"

    def test_a_warp_default_does_not_show_an_inputs_type(self, keyed: Any) -> None:
        route = keyed()
        route.target = {"columns": {"id": {"discard": True}}}
        types = {"id": "int", "name": "string", "v": "int", "sk": "string"}
        route.warp = [{"name": name, "type": kind} for name, kind in types.items()]
        route.run(INT.replace("long", "int"), (1, "a", 1), drift=WIDEN)
        with pytest.raises(
            SchemaDriftError, match="made from id, which no column of the target holds"
        ):
            route.run("id double, name string, v double", (1.0, "b", 1.5), drift=WIDEN)
        assert _types(route)["v"] == "int"

    def test_an_input_this_run_adds_is_kept(self, keyed: Any) -> None:
        keyed().run("id int, name string, v int", (1, "a", 1), drift=WIDEN)
        extra = {"hk": {"name": "hk", "columns": ["code"]}, "h2": {"name": "h2", "columns": ["hk"]}}
        route = keyed(additional_keys=extra)
        drift = {**WIDEN, "columns": "add"}
        route.run("id int, name string, v double, code string", (1, "b", 1.5, "c"), drift=drift)
        assert _values(route) == {"b": 1.5} and "code" in _types(route)

    def test_a_copy_of_an_input_shows_its_type(self, keyed: Any) -> None:
        extra = {"hk": {"name": "hk", "columns": ["id"]}}
        route = keyed(surrogate_key={"algorithm": "copy"}, additional_keys=extra)
        route.target = {"columns": {"id": {"discard": True}}}
        route.run("id int, name string, v int", (1, "a", 1), drift=WIDEN)
        route.run("id int, name string, v double", (1, "b", 1.5), drift=WIDEN)
        assert _values(route) == {"b": 1.5}
        with pytest.raises(SchemaDriftError, match="sk from int to double"):
            route.run("id double, name string, v double", (1.0, "c", 1.5), drift=WIDEN)

    def test_an_input_the_mapping_changes_stops_any_column(self, keyed: Any) -> None:
        route = keyed(surrogate_key={"columns": ["name"]})
        route.target = {"columns": {"name": {"expr": "trim(name)"}}}
        route.run("id int, name string, v int", (1, "a", 1), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="name, which no column of the target holds"):
            route.run("id int, name string, v double", (1, "a", 1.5), drift=WIDEN)

    @pytest.mark.parametrize(
        "extra", [{}, {"ids": {"expr": "id", "type": "string"}}], ids=["alone", "retyped"]
    )
    def test_a_copied_key_that_alone_holds_the_value_must_fit(
        self, keyed: Any, extra: dict[str, Any]
    ) -> None:
        route = keyed(surrogate_key={"algorithm": "copy"})
        route.target = {"columns": {"id": {"discard": True}, **extra}}
        route.run("id long, name string", (1, "a"), drift=WIDEN)
        with pytest.raises(SchemaDriftError, match="sk from bigint to double"):
            route.run("id double, name string", (1.5, "b"), drift=WIDEN)
        assert [(row["sk"], row["name"]) for row in route.rows()] == [(1, "a")]

    def test_a_copied_key_already_of_another_type_stops_only_its_own_column(
        self, keyed: Any
    ) -> None:
        text = {"algorithm": "copy", "output": "string"}
        keyed(surrogate_key=text).run("id int, name string, v int", (1, "a", 1), drift=WIDEN)
        route = keyed(surrogate_key={"algorithm": "copy"})
        route.run("id int, name string, v long", (1, "b", BIG), drift=WIDEN)
        [row] = route.rows()
        assert (row["sk"], row["name"], row["v"]) == ("1", "b", BIG)


@pytest.mark.spark
class TestExistingKey:
    """A surrogate key with ``algorithm: none`` is the data's own column."""

    @pytest.fixture(params=["type-1", "scd2"])
    def existing(self, request: Any, spark: SparkSession, tmp_path: Path) -> Route:
        route = Route(spark, tmp_path, request.param)
        block = ROUTES[request.param]["target"]["dimension"]
        surrogate = {"name": "sk", "algorithm": "none"}
        route.target = {"dimension": {**block, "surrogate_key": surrogate}}
        route.run("id int, name string, sk int", (1, "a", 1), drift=WIDEN)
        return route

    def test_it_widens(self, existing: Route) -> None:
        existing.run("id int, name string, sk double", (2, "b", 1.5), drift=WIDEN)
        assert sorted((row["id"], row["sk"]) for row in existing.rows()) == [(1, 1.0), (2, 1.5)]

    def test_a_value_that_does_not_fit_stops_the_thread(self, existing: Route) -> None:
        with pytest.raises(SchemaDriftError, match="sk is double, the target has int"):
            existing.run("id int, name string, sk double", (2, "b", 1.5))
        assert [row["sk"] for row in existing.rows()] == [1]

    def test_a_narrower_type_still_loads(self, existing: Route) -> None:
        existing.run("id int, name string, sk smallint", (2, "b", 2))
        assert sorted(row["sk"] for row in existing.rows()) == [1, 2]

    def test_a_key_hashed_from_it_is_protected(self, existing: Route) -> None:
        block = existing.target["dimension"]
        extra = {"hk": {"name": "hk", "columns": ["sk"]}}
        existing.target = {"dimension": {**block, "additional_keys": extra}}
        with pytest.raises(SchemaDriftError, match="generated key"):
            existing.run("id int, name string, sk double", (2, "b", 1.5), drift=WIDEN)
        assert _types(existing)["sk"] == "int"


@pytest.mark.spark
class TestGeneratedWarp:
    def _warp(self, root: Path) -> dict[str, dict[str, Any]]:
        [path] = root.glob("*.warp")
        return {col["name"]: col for col in yaml.safe_load(path.read_text())["columns"]}

    def _route(self, spark: SparkSession, root: Path, name: str, **target: Any) -> Route:
        route = Route(spark, root, name)
        route.target = target
        route.run("id long, name string, v int, w string", (1, "a", 1, "w"), drift=WIDEN)
        route.warp = [
            {"name": "id", "type": "bigint", "description": "The key"},
            {"name": "name", "type": "string", "discovered": True},
            {"name": "v", "type": "int", "default": 0},
            {"name": "w", "type": "string", "widened": True},
        ]
        return route

    @pytest.mark.parametrize("name", ["append", "merge", "cdc", "scd2"])
    def test_the_widened_column_is_marked_and_the_rest_kept(
        self, spark: SparkSession, tmp_path: Path, name: str
    ) -> None:
        route = self._route(spark, tmp_path, name, warp_mode="auto")
        for stale in tmp_path.glob("*.warp"):
            stale.unlink()
        drift = {**WIDEN, "columns": "add"}
        route.run(
            "id long, name string, v long, w string, x int", (1, "b", BIG, "w", 1), drift=drift
        )
        found = self._warp(tmp_path)
        assert (found["v"]["type"], found["v"]["widened"], found["v"]["default"]) == (
            "bigint",
            True,
            0,
        )
        assert "discovered" not in found["v"]
        assert found["x"]["discovered"] is True and "widened" not in found["x"]
        assert found["id"]["description"] == "The key" and "widened" not in found["id"]
        assert found["name"]["discovered"] is True and found["w"]["widened"] is True

    def test_a_first_warp_marks_the_column_too(self, spark: SparkSession, tmp_path: Path) -> None:
        route = Route(spark, tmp_path, "append")
        route.run(INT, (1, "a", 1), drift=WIDEN)
        route.target = {"warp_mode": "auto"}
        route.run(LONG, (2, "b", BIG), drift=WIDEN)
        found = self._warp(tmp_path)
        assert [name for name, col in found.items() if col.get("widened")] == ["v"]

    def test_only_the_column_that_grew_is_marked(self) -> None:
        columns = [{"name": "a"}, {"name": "a.b"}, {"name": "c"}]
        assert _column_of("a.b", columns) == {"name": "a.b"}
        assert _column_of("a.x", columns) == {"name": "a"}
        assert _column_of("z", columns) is None

    def test_no_warp_is_written_unless_asked(self, spark: SparkSession, tmp_path: Path) -> None:
        route = self._route(spark, tmp_path, "append")
        result = route.run(
            "id long, name string, v long, w string", (2, "b", BIG, "w"), drift=WIDEN
        )
        assert not list(tmp_path.glob("*.warp"))
        # The warp now disagrees with the output, which is on_warp_violation's concern.
        assert result.warp_findings is not None
        assert re.search("v", str(result.warp_findings))


def test_turning_widening_off_beside_it_fails_the_load(tmp_path: Path) -> None:
    write_project(tmp_path, defaults={"target": {"drift": WIDEN}})
    body = thread_body("out.a")
    body["target"]["storage"] = {"properties": {"delta.enableTypeWidening": False}}
    path = write_named(tmp_path, "t.thread", body)
    [found] = load_failure(path).diagnostics
    assert (found.code, found.file) == ("C402", str(path))
    assert "(project, weevr.yaml)" in found.message and "(thread, t.thread)" in found.message
