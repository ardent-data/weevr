"""``write.scope`` as a condition: it names the batch's rows, and no others."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any, cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from weevr.errors.exceptions import ExecutionError
from weevr.model.write import WriteScope
from weevr.operations import write_scope
from weevr.operations.write_scope import owned_rows, require_rows_inside

pytestmark = pytest.mark.spark


@pytest.fixture()
def conf(spark: SparkSession) -> Generator[Any, None, None]:
    """Set Spark settings, and put their earlier values back."""
    before: dict[str, str | None] = {}

    def set_(name: str, value: str) -> None:
        before.setdefault(name, spark.conf.get(name, None))
        spark.conf.set(name, value)

    yield set_
    for name, value in before.items():
        if value is None:
            spark.conf.unset(name)
        else:
            spark.conf.set(name, value)


def _columns(*names: str) -> WriteScope:
    return WriteScope(columns=list(names))


def _schema(ddl: str) -> StructType:
    schema = StructType.fromDDL(ddl)
    assert isinstance(schema, StructType)
    return schema


def _code(caught: pytest.ExceptionInfo[ExecutionError]) -> str:
    [found] = caught.value.diagnostics
    return found.code


VALUES = {
    "string": ["a", "it's", "back\\slash", "\\'both", "line\nbreak", "ünï", "${x}", "", "A", "a "],
    "int": ["-5", "0", "7"],
    "bigint": ["-9223372036854775808", "9223372036854775807"],
    "decimal(20,8)": ["0.00000010", "-1.5", "123456789012.5"],
    "boolean": ["true", "false"],
    "date": ["0001-01-01", "2027-01-31", "9999-12-31"],
    "timestamp_ntz": ["2027-03-28 02:30:00", "2027-10-31 02:30:00.123456", "1900-01-01 00:00:00"],
}


@pytest.mark.parametrize("escaped", ["false", "true"])
@pytest.mark.parametrize("kind", list(VALUES))
def test_each_value_names_its_own_rows(
    spark: SparkSession, conf: Any, kind: str, escaped: str
) -> None:
    conf("spark.sql.session.timeZone", "Europe/Amsterdam")
    conf("spark.sql.parser.escapedStringLiterals", escaped)
    rows = [(index, text) for index, text in enumerate(VALUES[kind])]
    table = spark.createDataFrame([*rows, (-1, None)], "id int, text string").select(
        "id", F.col("text").cast(kind).alias("v")
    )
    wanted: dict[int, list[int]] = {}
    for index in [*range(len(rows)), -1]:
        owned = owned_rows(spark, table.filter(F.col("id") == index), _columns("v"), table.schema)
        wanted[index] = [row["id"] for row in table.filter(owned.condition).collect()]
    assert wanted == {index: [index] for index in wanted}


def test_both_instants_of_a_repeated_hour_are_told_apart(spark: SparkSession, conf: Any) -> None:
    conf("spark.sql.session.timeZone", "Europe/Amsterdam")
    # 02:30 local time happens twice that night
    table = spark.sql(
        "SELECT id, timestamp_micros(1000000 * v) AS v FROM VALUES "
        "(1, 1824942600), (2, 1824946200), (3, -5000000000) AS t(id, v)"
    )
    for index in (1, 2, 3):
        owned = owned_rows(spark, table.filter(f"id = {index}"), _columns("v"), table.schema)
        assert [row["id"] for row in table.filter(owned.condition).collect()] == [index]


def test_combinations_are_matched_as_a_whole(spark: SparkSession) -> None:
    table = spark.createDataFrame(
        [("x", 1), ("x", 2), ("y", 1), ("y", 2), (None, 1), ("x", None), (None, None)],
        "a string, b int",
    )
    batch = spark.createDataFrame([("x", 1), ("y", 2), (None, 1), (None, None)], "a string, b int")
    owned = owned_rows(spark, batch, _columns("A", "b"), table.schema)
    got = {tuple(row) for row in table.filter(owned.condition).collect()}
    assert got == {("x", 1), ("y", 2), (None, 1), (None, None)}
    assert owned.values == 4


def test_an_empty_batch_owns_no_rows(spark: SparkSession) -> None:
    table = spark.createDataFrame([("x",), (None,)], "a string")
    owned = owned_rows(spark, table.limit(0), _columns("a"), table.schema)
    assert owned.none
    assert owned.condition
    assert table.filter(owned.condition).count() == 0


def test_a_value_is_compared_as_the_table_stores_it(spark: SparkSession) -> None:
    table = spark.sql("SELECT CAST(1.24 AS DECIMAL(5,1)) AS v")
    batch = spark.sql("SELECT CAST(1.24 AS DECIMAL(5,2)) AS v")
    owned = owned_rows(spark, batch, _columns("v"), table.schema)
    assert table.filter(owned.condition).count() == 1


def test_many_combinations_stay_shallow(spark: SparkSession) -> None:
    batch = spark.range(1000).selectExpr("id AS a", "id * 7 % 1000 AS b")
    owned = owned_rows(spark, batch, _columns("a", "b"), batch.schema)
    assert owned.values == 1000
    filtered = batch.filter(owned.condition)
    assert filtered.count() == 1000
    condition = cast(Any, filtered)._jdf.queryExecution().analyzed().expressions().head()
    lines = condition.treeString().splitlines()
    assert len(lines) > 1000
    # Each level of the tree is indented by three characters
    assert max(len(line) - len(line.lstrip(" :+-")) for line in lines) / 3 < 50


def test_too_many_combinations_stop(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(write_scope, "MAX_VALUES", 3)
    batch = spark.range(4).selectExpr("id AS a")
    assert owned_rows(spark, batch.limit(3), _columns("a"), None).values == 3
    with pytest.raises(ExecutionError) as caught:
        owned_rows(spark, batch, _columns("a"), None)
    assert _code(caught) == "E151"


@pytest.mark.parametrize("kind", ["double", "float", "binary", "array<int>", "struct<x: int>"])
def test_other_types_stop(spark: SparkSession, kind: str) -> None:
    batch = spark.createDataFrame([], _schema(f"a {kind}"))
    with pytest.raises(ExecutionError) as caught:
        owned_rows(spark, batch, _columns("a"), None)
    assert _code(caught) == "E150"


def test_a_value_that_does_not_fit_the_table_stops(spark: SparkSession) -> None:
    batch = spark.createDataFrame([("1",), ("x",), (None,)], "a string")
    table = _schema("a int")
    with pytest.raises(ExecutionError) as caught:
        owned_rows(spark, batch, _columns("a"), table)
    assert _code(caught) == "E150"
    assert owned_rows(spark, batch.filter("a = '1'"), _columns("a"), table).values == 1


@pytest.mark.parametrize(
    "scope",
    [
        _columns("gone"),
        _columns("added"),
        _columns("filled"),
        WriteScope.model_validate({"where": "gone = 1"}),
        WriteScope.model_validate({"where": "added = 1"}),
        WriteScope.model_validate({"where": "filled IS NULL"}),
        WriteScope.model_validate({"where": "target.a = 1"}),
        WriteScope.model_validate({"where": "a IN (SELECT 1)"}),
        WriteScope.model_validate({"where": "a"}),
        WriteScope.model_validate({"where": "max(a) = 1"}),
        WriteScope.model_validate({"where": "a = "}),
        WriteScope.model_validate({"where": "a = 1) OR (a = 2"}),
    ],
    ids=lambda scope: scope.where or scope.columns[0],
)
def test_a_scope_the_table_can_not_apply_stops(spark: SparkSession, scope: WriteScope) -> None:
    batch = spark.createDataFrame([], "a int, added int, filled int")
    table = _schema("a int, filled int")
    with pytest.raises(ExecutionError) as caught:
        owned_rows(spark, batch, scope, table, unsent=["Filled"])
    assert _code(caught) == "E149"


def test_a_word_in_quotes_is_no_subquery(spark: SparkSession) -> None:
    batch = spark.createDataFrame([("(select",)], "a string")
    scope = WriteScope.model_validate({"where": "a = '(select' -- a comment"})
    owned = owned_rows(spark, batch, scope, batch.schema)
    assert require_rows_inside(batch, owned).checked


def test_a_condition_is_judged_on_the_stored_value(spark: SparkSession) -> None:
    batch = spark.createDataFrame([(10,)], "a int")
    table = _schema("a string")
    # 10 is more than 9, but the text '10' that is stored is not more than '9'
    for where, inside in (("a > '9'", False), ("a < '9'", True)):
        owned = owned_rows(spark, batch, WriteScope.model_validate({"where": where}), table)
        if inside:
            assert require_rows_inside(batch, owned).checked
        else:
            with pytest.raises(ExecutionError) as caught:
                require_rows_inside(batch, owned)
            assert _code(caught) == "E148"


def test_a_null_condition_is_outside(spark: SparkSession) -> None:
    batch = spark.createDataFrame([(1,), (None,), (2,)], "a int")
    owned = owned_rows(spark, batch, WriteScope.model_validate({"where": "a = 1"}), None)
    with pytest.raises(ExecutionError, match="2 rows") as caught:
        require_rows_inside(batch, owned)
    assert _code(caught) == "E148"
