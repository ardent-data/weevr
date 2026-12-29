"""Tests for null-handling pipeline step handlers — fill_null, coalesce."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from weevr.model.pipeline import CoalesceParams, FillNullParams
from weevr.operations.pipeline.null_handling import (
    _fill_literal,
    apply_coalesce,
    apply_fill_null,
)

pytestmark = pytest.mark.spark


class TestApplyFillNull:
    """Test fill_null step handler."""

    def test_numeric_defaults(self, spark: SparkSession):
        """Null numeric column filled with default."""
        df = spark.createDataFrame([(1, None), (2, 10)], ["id", "amount"])
        params = FillNullParams(columns={"amount": 0})
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["amount"] for r in result.df.collect()}
        assert rows[1] == 0
        assert rows[2] == 10

    def test_string_defaults(self, spark: SparkSession):
        """Null string column filled with default."""
        df = spark.createDataFrame([(1, None), (2, "alice")], ["id", "name"])
        params = FillNullParams(columns={"name": "unknown"})
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["name"] for r in result.df.collect()}
        assert rows[1] == "unknown"
        assert rows[2] == "alice"

    def test_no_nulls_unchanged(self, spark: SparkSession):
        """No nulls present → data unchanged."""
        df = spark.createDataFrame([(1, 10), (2, 20)], ["id", "amount"])
        params = FillNullParams(columns={"amount": 0})
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["amount"] for r in result.df.collect()}
        assert rows[1] == 10
        assert rows[2] == 20


class TestApplyCoalesce:
    """Test coalesce step handler."""

    def test_first_non_null(self, spark: SparkSession):
        """First non-null value selected from source columns."""
        df = spark.createDataFrame(
            [(None, "work@x.com"), ("p@x.com", "w@x.com")],
            ["personal", "work"],
        )
        params = CoalesceParams(columns={"email": ["personal", "work"]})
        result = apply_coalesce(df, params)
        rows = result.df.collect()
        assert rows[0]["email"] == "work@x.com"
        assert rows[1]["email"] == "p@x.com"

    def test_all_null(self, spark: SparkSession):
        """All sources null → output is null."""
        schema = StructType([StructField("a", StringType()), StructField("b", StringType())])
        df = spark.createDataFrame([(None, None)], schema=schema)
        params = CoalesceParams(columns={"out": ["a", "b"]})
        result = apply_coalesce(df, params)
        assert result.df.collect()[0]["out"] is None

    def test_new_column(self, spark: SparkSession):
        """Output column name doesn't exist yet → created."""
        df = spark.createDataFrame([(1, 2)], ["a", "b"])
        params = CoalesceParams(columns={"merged": ["a", "b"]})
        result = apply_coalesce(df, params)
        assert "merged" in result.df.columns
        assert result.df.collect()[0]["merged"] == 1


class TestFillNullTypeDefaults:
    """Tests for fill_null type-aware mode."""

    def test_type_defaults_unknown_code(self, spark: SparkSession):
        """Type defaults with unknown code fills by DataType."""
        df = spark.createDataFrame(
            [(None, None, None)],
            schema=StructType(
                [
                    StructField("name", StringType()),
                    StructField("age", IntegerType()),
                    StructField("active", BooleanType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown")
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.name == "Unknown"
        assert row.age == 0
        assert row.active is False

    def test_type_defaults_not_applicable_code(self, spark: SparkSession):
        """Type defaults with not_applicable code fills strings accordingly."""
        df = spark.createDataFrame(
            [(None,)],
            schema=StructType([StructField("name", StringType())]),
        )
        params = FillNullParams(mode="type_defaults", code="not_applicable")
        result = apply_fill_null(df, params)
        assert result.df.collect()[0].name == "Not Applicable"

    def test_type_defaults_invalid_code(self, spark: SparkSession):
        """Type defaults with invalid code fills strings accordingly."""
        df = spark.createDataFrame(
            [(None,)],
            schema=StructType([StructField("name", StringType())]),
        )
        params = FillNullParams(mode="type_defaults", code="invalid")
        result = apply_fill_null(df, params)
        assert result.df.collect()[0].name == "Invalid"

    def test_type_defaults_include_glob(self, spark: SparkSession):
        """Include glob restricts which columns receive type defaults."""
        df = spark.createDataFrame(
            [(None, None, None)],
            schema=StructType(
                [
                    StructField("addr_line1", StringType()),
                    StructField("addr_line2", StringType()),
                    StructField("city", StringType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown", include=["addr_*"])
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.addr_line1 == "Unknown"
        assert row.addr_line2 == "Unknown"
        assert row.city is None  # Not included

    def test_type_defaults_exclude_glob(self, spark: SparkSession):
        """Exclude glob prevents specific columns from receiving type defaults."""
        df = spark.createDataFrame(
            [(None, None)],
            schema=StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("amount", IntegerType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown", exclude=["id"])
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.id is None  # Excluded
        assert row.amount == 0

    def test_type_defaults_overrides(self, spark: SparkSession):
        """Per-column overrides replace type-based defaults for named columns."""
        df = spark.createDataFrame(
            [(None, None)],
            schema=StructType(
                [
                    StructField("region", StringType()),
                    StructField("city", StringType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            overrides={"region": "Unspecified"},
        )
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.region == "Unspecified"
        assert row.city == "Unknown"

    def test_type_defaults_where_predicate(self, spark: SparkSession):
        """Where predicate applies fills only to rows matching the condition."""
        df = spark.createDataFrame(
            [("UNKNOWN", None), ("VALID", None)],
            schema=StructType(
                [
                    StructField("status", StringType()),
                    StructField("name", StringType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            where="status = 'UNKNOWN'",
        )
        result = apply_fill_null(df, params)
        rows = sorted(result.df.collect(), key=lambda r: r.status)
        # UNKNOWN status row gets fill
        assert rows[0].name == "Unknown"
        # VALID status row stays NULL
        assert rows[1].name is None

    def test_composable_mode(self, spark: SparkSession):
        """type_defaults and explicit columns apply in a single step."""
        df = spark.createDataFrame(
            [(None, None)],
            schema=StructType(
                [
                    StructField("name", StringType()),
                    StructField("special", IntegerType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            columns={"special": -1},
        )
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.name == "Unknown"  # From type_defaults
        assert row.special == -1  # From explicit columns override

    def test_backward_compat_columns_only(self, spark: SparkSession):
        """Existing columns-only fill behavior is unchanged."""
        df = spark.createDataFrame(
            [(None, None)],
            schema=StructType(
                [
                    StructField("discount", IntegerType()),
                    StructField("region", StringType()),
                ]
            ),
        )
        params = FillNullParams(columns={"discount": 0, "region": "Unknown"})
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.discount == 0
        assert row.region == "Unknown"

    def test_type_defaults_date_no_where(self, spark: SparkSession):
        """Null DateType column filled with epoch date (no where predicate)."""
        df = spark.createDataFrame(
            [(1, None), (2, date(2024, 6, 1))],
            schema=StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("event_date", DateType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown")
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["event_date"] for r in result.df.collect()}
        assert rows[1] == date(1970, 1, 1)
        assert rows[2] == date(2024, 6, 1)

    def test_type_defaults_timestamp_no_where(self, spark: SparkSession):
        """Null TimestampType column filled with epoch timestamp (no where)."""
        df = spark.createDataFrame(
            [(1, None), (2, datetime(2024, 6, 1, 12, 30))],
            schema=StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("event_ts", TimestampType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown")
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["event_ts"] for r in result.df.collect()}
        assert rows[1] == datetime(1970, 1, 1)
        assert rows[2] == datetime(2024, 6, 1, 12, 30)

    def test_type_defaults_decimal_no_where(self, spark: SparkSession):
        """Null DecimalType column filled with zero at the column's scale."""
        df = spark.createDataFrame(
            [(1, None), (2, Decimal("19.99"))],
            schema=StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("amount", DecimalType(10, 2)),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown")
        result = apply_fill_null(df, params)
        rows = {r["id"]: r["amount"] for r in result.df.collect()}
        assert rows[1] == Decimal("0.00")
        assert rows[2] == Decimal("19.99")

    def test_type_defaults_date_with_where(self, spark: SparkSession):
        """Where predicate applies DateType fill only to matching rows."""
        df = spark.createDataFrame(
            [("UNKNOWN", None), ("VALID", None)],
            schema=StructType(
                [
                    StructField("status", StringType()),
                    StructField("event_date", DateType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            where="status = 'UNKNOWN'",
        )
        result = apply_fill_null(df, params)
        rows = sorted(result.df.collect(), key=lambda r: r.status)
        assert rows[0].status == "UNKNOWN"
        assert rows[0].event_date == date(1970, 1, 1)
        assert rows[1].status == "VALID"
        assert rows[1].event_date is None

    def test_type_defaults_timestamp_with_where(self, spark: SparkSession):
        """Where predicate applies TimestampType fill only to matching rows."""
        df = spark.createDataFrame(
            [("UNKNOWN", None), ("VALID", None)],
            schema=StructType(
                [
                    StructField("status", StringType()),
                    StructField("event_ts", TimestampType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            where="status = 'UNKNOWN'",
        )
        result = apply_fill_null(df, params)
        rows = sorted(result.df.collect(), key=lambda r: r.status)
        assert rows[0].event_ts == datetime(1970, 1, 1)
        assert rows[1].event_ts is None

    def test_type_defaults_decimal_with_where(self, spark: SparkSession):
        """Where predicate applies DecimalType fill only to matching rows."""
        df = spark.createDataFrame(
            [("UNKNOWN", None), ("VALID", None)],
            schema=StructType(
                [
                    StructField("status", StringType()),
                    StructField("amount", DecimalType(10, 2)),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            where="status = 'UNKNOWN'",
        )
        result = apply_fill_null(df, params)
        rows = sorted(result.df.collect(), key=lambda r: r.status)
        assert rows[0].amount == Decimal("0.00")
        assert rows[1].amount is None

    def test_type_defaults_datetime_override_for_date_column_raises(self, spark: SparkSession):
        """A datetime override against a DateType column raises TypeError.

        Without the explicit check, isinstance(value, date) admits the
        datetime subclass and would silently truncate the time portion
        via F.to_date. The helper now rejects the mismatch.
        """
        df = spark.createDataFrame(
            [(1, None)],
            schema=StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("birth_date", DateType()),
                ]
            ),
        )
        params = FillNullParams(
            mode="type_defaults",
            code="unknown",
            overrides={"birth_date": datetime(2024, 6, 1, 12, 30)},
        )
        with pytest.raises(TypeError, match="datetime fill value.*DateType"):
            apply_fill_null(df, params)

    def test_type_defaults_mixed_simple_and_column_wise_no_where(self, spark: SparkSession):
        """Mixed simple + column-wise types all get filled and reported in metadata."""
        df = spark.createDataFrame(
            [(None, None, None)],
            schema=StructType(
                [
                    StructField("name", StringType()),
                    StructField("amount", IntegerType()),
                    StructField("event_date", DateType()),
                ]
            ),
        )
        params = FillNullParams(mode="type_defaults", code="unknown")
        result = apply_fill_null(df, params)
        row = result.df.collect()[0]
        assert row.name == "Unknown"
        assert row.amount == 0
        assert row.event_date == date(1970, 1, 1)
        # Every filled column must land in metadata, regardless of which
        # internal branch (fillna vs withColumn) handled it.
        assert set(result.metadata["columns_filled"]) == {"name", "amount", "event_date"}


class TestFillLiteral:
    """Branch-level coverage for the `_fill_literal` helper.

    Complements the end-to-end tests above by exercising each helper
    branch directly without routing through `apply_fill_null`. Each
    test requires the spark fixture only because `F.lit(...)` needs
    a live JVM; no DataFrame operations are executed.
    """

    def test_date_branch_returns_column(self, spark: SparkSession):
        """Date value on DateType field produces a Column expression."""
        from pyspark.sql import Column

        field = StructField("event_date", DateType())
        result = _fill_literal(field, date(1970, 1, 1))
        assert isinstance(result, Column)

    def test_timestamp_branch_returns_column(self, spark: SparkSession):
        """Datetime value on TimestampType field produces a Column expression."""
        from pyspark.sql import Column

        field = StructField("event_ts", TimestampType())
        result = _fill_literal(field, datetime(1970, 1, 1))
        assert isinstance(result, Column)

    def test_decimal_branch_casts_to_field_type(self, spark: SparkSession):
        """Decimal value on DecimalType field casts to the field's scale."""
        from pyspark.sql import Column

        field = StructField("amount", DecimalType(10, 2))
        result = _fill_literal(field, Decimal("19.99"))
        assert isinstance(result, Column)

    def test_fallback_branch_returns_f_lit(self, spark: SparkSession):
        """Non-temporal, non-Decimal values go through plain F.lit."""
        from pyspark.sql import Column

        field = StructField("name", StringType())
        result = _fill_literal(field, "Unknown")
        assert isinstance(result, Column)

    def test_datetime_for_date_field_raises(self, spark: SparkSession):
        """A datetime value for a DateType field raises TypeError."""
        field = StructField("birth_date", DateType())
        with pytest.raises(TypeError, match="datetime fill value.*DateType"):
            _fill_literal(field, datetime(2024, 6, 1, 12, 30))

    def test_date_for_timestamp_field_raises(self, spark: SparkSession):
        """A pure date value for a TimestampType field raises TypeError."""
        field = StructField("event_ts", TimestampType())
        with pytest.raises(TypeError, match="date fill value.*TimestampType"):
            _fill_literal(field, date(2024, 6, 1))

    def test_decimal_for_non_decimal_field_raises(self, spark: SparkSession):
        """A Decimal value for a non-DecimalType field raises TypeError."""
        field = StructField("amount", IntegerType())
        with pytest.raises(TypeError, match="Decimal fill value.*IntegerType"):
            _fill_literal(field, Decimal("1"))


@pytest.mark.spark
class TestFillNullBatching:
    """Conditional type-default fills batch when the where is clean."""

    @staticmethod
    def _df(spark: SparkSession, rows):  # type: ignore[no-untyped-def]
        return spark.createDataFrame(
            rows,
            schema=StructType(
                [
                    StructField("a", StringType()),
                    StructField("b", StringType()),
                    StructField("flag", IntegerType()),
                ]
            ),
        )

    def test_plain_where_batches_with_identical_results(self, spark: SparkSession) -> None:
        df = self._df(spark, [(None, None, 1), ("x", "y", 0)])
        params = FillNullParams(mode="type_defaults", code="unknown", where="flag = 1")
        rows = {r["flag"]: r for r in apply_fill_null(df, params).df.collect()}
        assert rows[1]["a"] == "Unknown" and rows[1]["b"] == "Unknown"
        assert rows[0]["a"] == "x" and rows[0]["b"] == "y"

    def test_where_naming_filled_column_falls_back_byte_identical(
        self, spark: SparkSession
    ) -> None:
        # `where` references 'a', itself a filled column: sequentially,
        # filling 'a' first makes the condition false for 'b''s pass — the
        # observable chaining the scan must preserve
        df = self._df(spark, [(None, None, 1)])
        params = FillNullParams(mode="type_defaults", code="unknown", where="a IS NULL")
        row = apply_fill_null(df, params).df.collect()[0]
        assert row["a"] == "Unknown"
        assert row["b"] is None  # b's pass saw the FILLED a → condition false

    def test_case_variant_where_reference_falls_back(self, spark: SparkSession) -> None:
        df = self._df(spark, [(None, None, 1)])
        params = FillNullParams(mode="type_defaults", code="unknown", where="A IS NULL")
        row = apply_fill_null(df, params).df.collect()[0]
        assert row["a"] == "Unknown"
        assert row["b"] is None  # same sequential outcome — case is no escape


class TestFillNullWherePreservesTypes:
    """A where predicate only restricts rows; types and values match the no-where form."""

    _SCHEMA = "d date, ts timestamp, amt decimal(10,2), f float, n int, s string, flag boolean"

    def _df(self, spark: SparkSession):
        return spark.createDataFrame(
            [
                (None, None, None, None, None, None, True),
                (None, None, None, None, None, None, False),
            ],
            self._SCHEMA,
        )

    @staticmethod
    def _fill(df, overrides=None, where=None):
        params = FillNullParams(
            mode="type_defaults", code="unknown", overrides=overrides, where=where
        )
        return apply_fill_null(df, params).df

    def test_defaults_keep_every_column_type(self, spark: SparkSession):
        df = self._df(spark)
        assert self._fill(df, where="flag").schema == df.schema

    @pytest.mark.parametrize(
        ("column", "value"),
        [
            ("d", date(2024, 1, 1)),
            ("ts", datetime(2024, 1, 1, 12, 30)),
            ("amt", Decimal("1.2345")),
            ("amt", 7),
            ("amt", 1.5),
            ("f", 2),
            ("n", 2.7),
            pytest.param(
                "n",
                "x",
                marks=pytest.mark.ansi_dependent("a fill the column can't hold is cast"),
                id="n-x",
            ),
            ("s", 5),
        ],
    )
    def test_override_matches_no_where_result(self, spark: SparkSession, column, value):
        df = self._df(spark)
        expected = self._fill(df.filter("flag"), overrides={column: value})
        actual = self._fill(df, overrides={column: value}, where="flag")
        assert actual.schema == df.schema
        assert actual.filter("flag").select(column).collect() == expected.select(column).collect()

    def test_non_matching_rows_keep_original_values(self, spark: SparkSession):
        df = self._df(spark)
        row = self._fill(df, overrides={"amt": 7}, where="flag").filter("not flag").first()
        assert row is not None
        assert (row.amt, row.f, row.n, row.s) == (None, None, None, None)

    @pytest.mark.parametrize(
        ("column", "value"),
        [
            ("d", datetime(2024, 1, 1, 12, 30)),
            ("ts", date(2024, 1, 1)),
            ("n", Decimal("1.5")),
        ],
    )
    def test_mismatched_override_raises_like_no_where(self, spark: SparkSession, column, value):
        df = self._df(spark)
        with pytest.raises(TypeError):
            self._fill(df, overrides={column: value})
        with pytest.raises(TypeError):
            self._fill(df, overrides={column: value}, where="flag")

    def test_sequential_fallback_keeps_types(self, spark: SparkSession):
        # The predicate names a filled column, so fills apply one column at a time
        df = spark.createDataFrame([(None, None)], "amt decimal(10,2), f float")
        out = apply_fill_null(
            df, FillNullParams(mode="type_defaults", code="unknown", where="amt IS NULL")
        ).df
        assert out.schema == df.schema
