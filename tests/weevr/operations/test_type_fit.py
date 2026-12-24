"""Which incoming types fit a stored one, and that casting a fitting one loses nothing."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StructType

from weevr.operations.type_fit import TypeMismatch, conformed, type_mismatches

FITS = [
    ("tinyint", "smallint"),
    ("smallint", "int"),
    ("int", "bigint"),
    ("tinyint", "bigint"),
    ("smallint", "float"),
    ("int", "double"),
    ("float", "double"),
    ("int", "decimal(10,0)"),
    ("int", "decimal(12,2)"),
    ("bigint", "decimal(19,0)"),
    ("decimal(10,2)", "decimal(12,2)"),
    ("decimal(10,2)", "decimal(12,4)"),
    ("date", "timestamp"),
    ("date", "timestamp_ntz"),
    ("void", "string"),
]
DOES_NOT_FIT = [
    ("bigint", "int"),
    ("int", "float"),
    ("bigint", "double"),
    ("double", "float"),
    ("double", "decimal(38,10)"),
    ("int", "decimal(10,2)"),
    ("bigint", "decimal(18,0)"),
    ("decimal(10,2)", "decimal(10,4)"),
    ("decimal(10,2)", "decimal(12,1)"),
    ("decimal(5,0)", "bigint"),
    ("timestamp", "date"),
    ("timestamp", "timestamp_ntz"),
    ("int", "string"),
    ("string", "int"),
    ("boolean", "int"),
    ("string", "date"),
]


def _type(ddl: str) -> DataType:
    schema = StructType.fromDDL(f"c {ddl}")
    assert isinstance(schema, StructType)
    return schema["c"].dataType


@pytest.mark.spark
class TestTypeFit:
    @pytest.mark.parametrize(("incoming", "stored"), FITS)
    def test_a_type_that_loses_nothing_fits(self, spark: SparkSession, incoming, stored) -> None:
        assert type_mismatches(_type(incoming), _type(stored), "c") == []

    @pytest.mark.parametrize(("incoming", "stored"), DOES_NOT_FIT)
    def test_a_type_that_could_lose_something_does_not(
        self, spark: SparkSession, incoming, stored
    ) -> None:
        expected = TypeMismatch("c", _type(incoming).simpleString(), _type(stored).simpleString())
        assert type_mismatches(_type(incoming), _type(stored), "c") == [expected]

    def test_nested_mismatches_are_named_by_path(self, spark: SparkSession) -> None:
        incoming = _type("struct<zip:string,items:array<struct<price:double>>,tags:map<int,date>>")
        stored = _type("struct<zip:int,items:array<struct<price:float>>,tags:map<int,string>>")
        found = type_mismatches(incoming, stored, "c")
        assert [m.path for m in found] == ["c.zip", "c.items[].price", "c.tags{value}"]

    def test_a_nested_field_the_table_lacks_fits_only_when_it_may_be_added(
        self, spark: SparkSession
    ) -> None:
        incoming, stored = _type("struct<a:int,b:int>"), _type("struct<a:int>")
        assert type_mismatches(incoming, stored, "c") == [TypeMismatch("c.b", "int", None)]
        assert type_mismatches(incoming, stored, "c", new_fields=True) == []


@pytest.mark.spark
class TestConformed:
    def _cast(self, spark: SparkSession, value: str, stored: str):  # type: ignore[no-untyped-def]
        frame = spark.sql(f"SELECT {value} AS c")
        incoming = frame.schema["c"].dataType
        result = frame.select(conformed(F.col("c"), incoming, _type(stored)).alias("c"))
        assert result.schema["c"].dataType.simpleString() == _type(stored).simpleString()
        return result.collect()[0]["c"]

    @pytest.mark.parametrize(
        ("value", "stored", "expected"),
        [
            ("2147483647", "bigint", 2147483647),
            ("2147483647", "double", 2147483647.0),
            ("CAST(1.25 AS DECIMAL(10,2))", "decimal(12,4)", Decimal("1.2500")),
            ("DATE'2026-01-02'", "timestamp_ntz", dt.datetime(2026, 1, 2)),
        ],
    )
    def test_the_value_is_kept(self, spark: SparkSession, value, stored, expected) -> None:
        assert self._cast(spark, value, stored) == expected

    def test_struct_fields_are_matched_by_name(self, spark: SparkSession) -> None:
        found = self._cast(
            spark, "named_struct('b', 2, 'a', 1)", "struct<a:bigint,b:bigint,z:string>"
        )
        assert found.asDict() == {"a": 1, "b": 2, "z": None}

    def test_a_null_struct_stays_null(self, spark: SparkSession) -> None:
        value = "CAST(NULL AS STRUCT<b:INT,a:INT>)"
        assert self._cast(spark, value, "struct<a:bigint,b:bigint>") is None

    def test_arrays_and_maps_are_cast_inside(self, spark: SparkSession) -> None:
        value = "array(named_struct('b', 2, 'a', 1), NULL)"
        found = self._cast(spark, value, "array<struct<a:bigint,b:bigint>>")
        assert [item and item.asDict() for item in found] == [{"a": 1, "b": 2}, None]
        assert self._cast(spark, "map(1, 2)", "map<bigint,double>") == {1: 2.0}
