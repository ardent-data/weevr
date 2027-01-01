"""Tests for hashing operations — surrogate key and change detection."""

from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from weevr.errors.exceptions import ExecutionError
from weevr.model.dimension import ChangeDetectionGroupConfig, DimensionConfig
from weevr.model.keys import ChangeDetectionConfig, GeneratedKey, KeyConfig
from weevr.operations.hashing import (
    compute_additional_keys,
    compute_dimension_keys,
    compute_keys,
    compute_named_group_hashes,
    resolve_auto_columns,
)
from weevr.operations.key_rendering import render_canonical, render_legacy


@pytest.fixture()
def people_df(spark: SparkSession):
    """DataFrame with name and department columns for key tests."""
    return spark.createDataFrame(
        [
            {"first": "alice", "last": "smith", "dept": "eng"},
            {"first": "bob", "last": "jones", "dept": "ops"},
            {"first": "carol", "last": "smith", "dept": "eng"},
        ]
    )


@pytest.mark.spark
class TestSurrogateKey:
    """Tests for surrogate key generation via compute_keys."""

    def test_surrogate_key_sha256_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="sha256"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        assert result.count() == 3

    def test_surrogate_key_md5_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk_md5", algorithm="md5"),
        )
        result = compute_keys(people_df, keys)
        assert "sk_md5" in result.columns

    def test_surrogate_key_is_non_null(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        result = compute_keys(people_df, keys)
        null_count = result.filter("sk IS NULL").count()
        assert null_count == 0

    def test_surrogate_key_is_same_length(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="sha256"),
        )
        result = compute_keys(people_df, keys)
        lengths = {len(r["sk"]) for r in result.collect()}
        # SHA-256 hex digest is always 64 chars
        assert lengths == {64}

    def test_surrogate_key_md5_length(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="md5"),
        )
        result = compute_keys(people_df, keys)
        lengths = {len(r["sk"]) for r in result.collect()}
        # MD5 hex digest is always 32 chars
        assert lengths == {32}

    def test_same_key_columns_produce_same_hash(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [
                {"id": 1, "k": "abc"},
                {"id": 2, "k": "abc"},
            ]
        )
        keys = KeyConfig(
            business_key=["k"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        result = compute_keys(df, keys)
        hashes = {r["sk"] for r in result.collect()}
        assert len(hashes) == 1

    def test_different_key_columns_produce_different_hashes(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        result = compute_keys(people_df, keys)
        hashes = {r["sk"] for r in result.collect()}
        assert len(hashes) == 3

    def test_null_business_key_produces_consistent_hash(self, spark: SparkSession) -> None:
        schema = StructType(
            [
                StructField("k", StringType(), nullable=True),
                StructField("v", LongType()),
            ]
        )
        df = spark.createDataFrame([(None, 1), (None, 2)], schema=schema)
        keys = KeyConfig(
            business_key=["k"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        result = compute_keys(df, keys)
        # Both null key rows produce the same hash (sentinel applied)
        hashes = {r["sk"] for r in result.collect()}
        assert len(hashes) == 1
        # Hash must be non-null
        assert None not in hashes

    def test_surrogate_key_xxhash64_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="xxhash64"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        assert result.schema["sk"].dataType == LongType()

    def test_surrogate_key_xxhash64_string_output(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="xxhash64", output="string"),
        )
        result = compute_keys(people_df, keys)
        assert result.schema["sk"].dataType == StringType()

    def test_surrogate_key_sha1_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="sha1"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        lengths = {len(r["sk"]) for r in result.collect()}
        assert lengths == {40}  # SHA-1 hex digest is 40 chars

    def test_surrogate_key_sha384_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="sha384"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        lengths = {len(r["sk"]) for r in result.collect()}
        assert lengths == {96}  # SHA-384 hex digest is 96 chars

    def test_surrogate_key_sha512_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="sha512"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        lengths = {len(r["sk"]) for r in result.collect()}
        assert lengths == {128}  # SHA-512 hex digest is 128 chars

    def test_surrogate_key_crc32_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="crc32"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        assert result.schema["sk"].dataType == LongType()

    def test_surrogate_key_crc32_string_output(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="crc32", output="string"),
        )
        result = compute_keys(people_df, keys)
        assert result.schema["sk"].dataType == StringType()

    def test_surrogate_key_murmur3_added(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="murmur3"),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        assert result.schema["sk"].dataType == IntegerType()

    def test_surrogate_key_murmur3_string_output(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="murmur3", output="string"),
        )
        result = compute_keys(people_df, keys)
        assert result.schema["sk"].dataType == StringType()


@pytest.mark.spark
class TestChangeDetection:
    """Tests for change detection hash via compute_keys."""

    def test_change_hash_md5_added(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="row_hash",
                columns=["first", "last", "dept"],
                algorithm="md5",
            )
        )
        result = compute_keys(people_df, keys)
        assert "row_hash" in result.columns
        assert result.count() == 3

    def test_change_hash_sha256_added(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="row_hash",
                columns=["dept"],
                algorithm="sha256",
            )
        )
        result = compute_keys(people_df, keys)
        assert "row_hash" in result.columns

    def test_change_hash_same_rows_produce_same_hash(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [
                {"a": "x", "b": "y"},
                {"a": "x", "b": "y"},
            ]
        )
        keys = KeyConfig(change_detection=ChangeDetectionConfig(name="ch", columns=["a", "b"]))
        result = compute_keys(df, keys)
        hashes = {r["ch"] for r in result.collect()}
        assert len(hashes) == 1

    def test_change_hash_different_rows_produce_different_hashes(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(name="ch", columns=["first", "last", "dept"])
        )
        result = compute_keys(people_df, keys)
        hashes = {r["ch"] for r in result.collect()}
        assert len(hashes) == 3

    def test_change_hash_null_column_produces_consistent_hash(self, spark: SparkSession) -> None:
        schema = StructType(
            [
                StructField("a", StringType(), nullable=True),
                StructField("b", StringType()),
            ]
        )
        df = spark.createDataFrame([(None, "x"), (None, "x")], schema=schema)
        keys = KeyConfig(change_detection=ChangeDetectionConfig(name="ch", columns=["a", "b"]))
        result = compute_keys(df, keys)
        hashes = {r["ch"] for r in result.collect()}
        assert len(hashes) == 1
        assert None not in hashes

    def test_change_hash_subset_of_columns(self, people_df) -> None:
        keys = KeyConfig(change_detection=ChangeDetectionConfig(name="dept_hash", columns=["dept"]))
        result = compute_keys(people_df, keys)
        # alice and carol are both in "eng" → same dept hash
        dept_hashes = {r["dept"]: r["dept_hash"] for r in result.collect()}
        assert dept_hashes["eng"] == dept_hashes["eng"]
        assert dept_hashes["eng"] != dept_hashes["ops"]

    def test_change_hash_xxhash64(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["first", "dept"], algorithm="xxhash64"
            )
        )
        result = compute_keys(people_df, keys)
        assert "ch" in result.columns
        assert result.schema["ch"].dataType == LongType()

    def test_change_hash_xxhash64_string_output(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["first", "dept"], algorithm="xxhash64", output="string"
            )
        )
        result = compute_keys(people_df, keys)
        assert result.schema["ch"].dataType == StringType()

    def test_change_hash_sha1(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["first", "dept"], algorithm="sha1"
            )
        )
        result = compute_keys(people_df, keys)
        assert "ch" in result.columns
        lengths = {len(r["ch"]) for r in result.collect()}
        assert lengths == {40}

    def test_change_hash_sha384(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["first", "dept"], algorithm="sha384"
            )
        )
        result = compute_keys(people_df, keys)
        assert "ch" in result.columns
        lengths = {len(r["ch"]) for r in result.collect()}
        assert lengths == {96}

    def test_change_hash_sha512(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["first", "dept"], algorithm="sha512"
            )
        )
        result = compute_keys(people_df, keys)
        assert "ch" in result.columns
        lengths = {len(r["ch"]) for r in result.collect()}
        assert lengths == {128}

    def test_change_hash_crc32(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(name="ch", columns=["dept"], algorithm="crc32")
        )
        result = compute_keys(people_df, keys)
        assert result.schema["ch"].dataType == LongType()

    def test_change_hash_crc32_string_output(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["dept"], algorithm="crc32", output="string"
            )
        )
        result = compute_keys(people_df, keys)
        assert result.schema["ch"].dataType == StringType()

    def test_change_hash_murmur3(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(name="ch", columns=["dept"], algorithm="murmur3")
        )
        result = compute_keys(people_df, keys)
        assert result.schema["ch"].dataType == IntegerType()

    def test_change_hash_murmur3_string_output(self, people_df) -> None:
        keys = KeyConfig(
            change_detection=ChangeDetectionConfig(
                name="ch", columns=["dept"], algorithm="murmur3", output="string"
            )
        )
        result = compute_keys(people_df, keys)
        assert result.schema["ch"].dataType == StringType()


@pytest.mark.spark
class TestComputeKeysCombined:
    """Tests for combined key configs."""

    def test_surrogate_and_change_detection_together(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk"),
            change_detection=ChangeDetectionConfig(name="ch", columns=["dept"]),
        )
        result = compute_keys(people_df, keys)
        assert "sk" in result.columns
        assert "ch" in result.columns
        assert result.count() == 3

    def test_business_key_only_does_not_add_columns(self, people_df) -> None:
        keys = KeyConfig(business_key=["first", "last"])
        result = compute_keys(people_df, keys)
        assert set(result.columns) == set(people_df.columns)

    def test_missing_business_key_column_raises_execution_error(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "nonexistent"],
            surrogate_key=GeneratedKey(name="sk"),
        )
        with pytest.raises(ExecutionError, match="nonexistent"):
            compute_keys(people_df, keys)

    def test_all_missing_columns_listed_in_error(self, people_df) -> None:
        keys = KeyConfig(business_key=["missing_a", "missing_b"])
        with pytest.raises(ExecutionError) as exc_info:
            compute_keys(people_df, keys)
        assert "missing_a" in str(exc_info.value)
        assert "missing_b" in str(exc_info.value)

    def test_xxhash64_surrogate_with_md5_change_detection(self, people_df) -> None:
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk", algorithm="xxhash64"),
            change_detection=ChangeDetectionConfig(name="ch", columns=["dept"], algorithm="md5"),
        )
        result = compute_keys(people_df, keys)
        assert result.schema["sk"].dataType == LongType()
        assert result.schema["ch"].dataType == StringType()
        assert result.count() == 3


@pytest.mark.spark
class TestThreadAdditionalKeys:
    """A fact thread generates several foreign-key hashes beside its surrogate key."""

    def test_fact_thread_generates_every_foreign_key(self, spark: SparkSession) -> None:
        df = spark.createDataFrame(
            [
                {"order_id": 1, "customer_nbr": "c1", "org": "o1", "sku": "p1", "store": "s1"},
                {"order_id": 2, "customer_nbr": "c2", "org": "o1", "sku": "p2", "store": "s2"},
            ]
        )
        keys = KeyConfig.model_validate(
            {
                "business_key": ["order_id"],
                "surrogate_key": {"name": "order_sk"},
                "additional_keys": {
                    "customer_fk": {"columns": ["customer_nbr", "org"]},
                    "product_fk": {"columns": ["sku", "org"]},
                    "store_fk": {"columns": ["store"], "algorithm": "md5"},
                },
            }
        )
        result = compute_keys(df, keys).orderBy("order_id")

        def alone(name: str, columns: list[str], algorithm: str = "sha256") -> list[object]:
            single = KeyConfig.model_validate(
                {"surrogate_key": {"name": name, "columns": columns, "algorithm": algorithm}}
            )
            return [r[name] for r in compute_keys(df, single).orderBy("order_id").collect()]

        rows = result.collect()
        assert [r["order_sk"] for r in rows] == alone("order_sk", ["order_id"])
        assert [r["customer_fk"] for r in rows] == alone("customer_fk", ["customer_nbr", "org"])
        assert [r["product_fk"] for r in rows] == alone("product_fk", ["sku", "org"])
        assert [r["store_fk"] for r in rows] == alone("store_fk", ["store"], "md5")
        assert result.columns[-4:] == ["order_sk", "customer_fk", "product_fk", "store_fk"]


@pytest.mark.spark
class TestCopyStrategy:
    """A copy key holds its source column's value unchanged."""

    def test_copy_keeps_value_and_type_and_source_column(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(20240229, "a"), (19700101, "b")], "date_id INT, label STRING")
        keys = KeyConfig.model_validate(
            {"business_key": ["date_id"], "surrogate_key": {"name": "date_sk", "algorithm": "copy"}}
        )
        result = compute_keys(df, keys)
        assert dict(result.dtypes)["date_sk"] == "int"
        assert [(r["date_id"], r["date_sk"]) for r in result.orderBy("date_id").collect()] == [
            (19700101, 19700101),
            (20240229, 20240229),
        ]

    def test_copy_string_output_casts(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(7,)], "id INT")
        keys = KeyConfig.model_validate(
            {
                "business_key": ["id"],
                "additional_keys": {"id_text": {"algorithm": "copy", "output": "string"}},
            }
        )
        row = compute_keys(df, keys).collect()[0]
        assert row["id_text"] == "7"

    def test_missing_key_input_column_is_e125(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1,)], "id INT")
        keys = KeyConfig.model_validate(
            {"business_key": ["id"], "additional_keys": {"fk": {"columns": ["absent"]}}}
        )
        with pytest.raises(ExecutionError) as exc_info:
            compute_keys(df, keys)
        assert [d.code for d in exc_info.value.diagnostics] == ["E125"]

    def test_missing_business_key_column_is_e125(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([(1,)], "id INT")
        config = DimensionConfig.model_validate(
            {"business_key": ["absent"], "surrogate_key": {"name": "sk", "columns": ["id"]}}
        )
        with pytest.raises(ExecutionError) as exc_info:
            compute_dimension_keys(df, config)
        assert [d.code for d in exc_info.value.diagnostics] == ["E125"]


_COLLIDING_SQL = """
SELECT * FROM VALUES
  (1, 'a|b', 'c'), (2, 'a', 'b|c'), (3, NULL, 'x'), (4, '__NULL__', 'x'),
  (5, '1:a', ''), (6, '~', NULL), (7, '', ''), (8, NULL, NULL)
  AS t(id, k1, k2)
"""


def _keys(spark: SparkSession, encoding: str) -> list[object]:
    keys = KeyConfig.model_validate(
        {
            "hash_encoding": encoding,
            "business_key": ["k1", "k2"],
            "surrogate_key": {"name": "sk"},
        }
    )
    rows = compute_keys(spark.sql(_COLLIDING_SQL), keys).orderBy("id").collect()
    return [r["sk"] for r in rows]


@pytest.mark.spark
class TestHashEncoding:
    """Canonical keys never collide on the values that collide under legacy."""

    def test_legacy_keeps_the_v1_collisions(self, spark: SparkSession) -> None:
        sk = _keys(spark, "legacy")
        assert sk[0] == sk[1]  # 'a|b','c' vs 'a','b|c'
        assert sk[2] == sk[3]  # NULL vs '__NULL__'

    def test_canonical_keys_are_all_distinct(self, spark: SparkSession) -> None:
        sk = _keys(spark, "canonical")
        assert len(set(sk)) == len(sk)
        assert all(k is not None for k in sk)

    def test_canonical_is_the_default(self, spark: SparkSession) -> None:
        keys = KeyConfig.model_validate(
            {"business_key": ["k1", "k2"], "surrogate_key": {"name": "sk"}}
        )
        rows = compute_keys(spark.sql(_COLLIDING_SQL), keys).orderBy("id").collect()
        assert [r["sk"] for r in rows] == _keys(spark, "canonical")

    def test_dimension_hashes_follow_the_dimension_encoding(self, spark: SparkSession) -> None:
        def run(encoding: str) -> list[tuple[object, ...]]:
            config = DimensionConfig.model_validate(
                {
                    "hash_encoding": encoding,
                    "business_key": ["id"],
                    "surrogate_key": {"name": "sk", "columns": ["k1", "k2"]},
                    "change_detection": {"g": {"columns": ["k1", "k2"], "on_change": "overwrite"}},
                    "additional_keys": {"ak": {"columns": ["k1", "k2"]}},
                }
            )
            df = compute_dimension_keys(spark.sql(_COLLIDING_SQL), config)
            return [(r["sk"], r["g"], r["ak"]) for r in df.orderBy("id").collect()]

        legacy, canonical = run("legacy"), run("canonical")
        assert legacy[0] == legacy[1]
        assert len(set(canonical)) == len(canonical)
        # The surrogate, group and additional hashes share one pre-image.
        assert all(sk == g == ak for sk, g, ak in canonical)

    def test_engine_preimage_matches_the_encoding_model(self, spark: SparkSession) -> None:
        from assurance.core import key_encoding_model as model
        from weevr.operations.hashing import build_key_preimage

        df = spark.sql(_COLLIDING_SQL)
        got = df.select("id", build_key_preimage(df, ["k1", "k2"]).alias("p"), "k1", "k2")
        for row in got.collect():
            assert row["p"] == model.encode((row["k1"], row["k2"])), row

    def test_engine_renders_each_type_like_the_model(self, spark: SparkSession) -> None:
        from datetime import UTC, date, datetime

        from assurance.core import key_encoding_model as model
        from weevr.operations.hashing import build_key_preimage

        df = spark.sql(
            "SELECT 7 AS i, true AS b, CAST('-0.0000000001' AS DECIMAL(38,10)) AS d1,"
            " CAST('100' AS DECIMAL(10,2)) AS d2, DATE'2024-02-29' AS dt,"
            " timestamp_micros(1709251199123456) AS ts, X'00FF' AS bin, 'a|b' AS s,"
            " CAST(NULL AS DECIMAL(10,2)) AS dn"
        )
        expected = (
            7,
            True,
            Decimal("-0.0000000001"),
            Decimal("100.00"),
            date(2024, 2, 29),
            datetime(2024, 2, 29, 23, 59, 59, 123456, tzinfo=UTC),
            b"\x00\xff",
            "a|b",
            None,
        )
        columns = ["i", "b", "d1", "d2", "dt", "ts", "bin", "s", "dn"]
        for column, value in zip(columns, expected, strict=True):
            got = df.select(build_key_preimage(df, [column])).first()
            assert got is not None
            assert got[0] == model.encode((model.render(value),)), column


_DECIMALS = [
    ("0", 10),
    ("0", 6),
    ("0", 7),
    ("-0.0000000001", 10),
    ("0.0000001", 7),
    ("0.000001", 6),
    ("0.0000012345", 10),
    ("-0.00000012345", 11),
    ("12345.6789", 10),
    ("1.5", 1),
    ("99999999999999999999999999.9999999999", 10),
    ("-99999999999999999999999999.9999999999", 10),
    ("0.0000000000000000000000000000000000001", 37),
    ("42", 0),
]


_SMALL_SCALES = [(18, 2), (18, 0), (10, 4), (5, 1), (6, 6), (38, 3), (38, 6)]


def _decimals(precision: int, scale: int) -> list[Decimal | None]:
    """Values of a decimal type that its text could get wrong, both extremes among them."""
    most, one = 10**precision - 1, 10**scale
    units = [0, 1, 10, 25, 100, one, one * 10, one // 2, most, most - 9, 10 ** (precision - 1)]
    fitting = [unit for unit in units if unit <= most]
    signed = [*fitting, *(-unit for unit in fitting)]
    return [None, *(Decimal((int(u < 0), tuple(map(int, str(abs(u)))), -scale)) for u in signed)]


@pytest.mark.spark
class TestDecimalTextAtSmallScales:
    """Decimals with up to six decimal places, against the text Python writes for them."""

    @pytest.mark.parametrize("ansi", ["false", "true"])
    @pytest.mark.parametrize("encoding", ["canonical", "legacy"])
    @pytest.mark.parametrize(("precision", "scale"), _SMALL_SCALES)
    def test_text(
        self, spark: SparkSession, precision: int, scale: int, encoding: str, ansi: str
    ) -> None:
        kind = T.DecimalType(precision, scale)
        values = _decimals(precision, scale)
        df = spark.createDataFrame([(v,) for v in values], T.StructType([T.StructField("v", kind)]))

        def text(value: Decimal | None) -> str | None:
            if value is None:
                return None
            plain = f"{value if value else abs(value):f}"
            if encoding == "canonical" and "." in plain:
                plain = plain.rstrip("0").rstrip(".")
            return plain

        before = spark.conf.get("spark.sql.ansi.enabled")
        assert before is not None
        try:
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            render = render_canonical if encoding == "canonical" else render_legacy
            got = [row[0] for row in df.select(render(F.col("v"), kind)).collect()]
        finally:
            spark.conf.set("spark.sql.ansi.enabled", before)
        assert got == [text(value) for value in values]

    @pytest.mark.parametrize("value", ["100", "CAST('1.50' AS DECIMAL(10, 2))"])
    @pytest.mark.parametrize("render", [render_canonical, render_legacy])
    @pytest.mark.parametrize("scale", [4, 7])
    def test_a_value_of_another_type_is_written_as_the_declared_one(
        self, spark: SparkSession, render: Any, scale: int, value: str
    ) -> None:
        kind = T.DecimalType(18, scale)
        df = spark.sql(f"SELECT {value} AS v, CAST({value} AS DECIMAL(18, {scale})) AS declared")
        row = df.select(render(F.col("v"), kind), render(F.col("declared"), kind)).first()
        assert row is not None
        assert row[0] == row[1]

    @pytest.mark.parametrize("render", [render_canonical, render_legacy])
    @pytest.mark.parametrize(("scale", "native"), [(0, True), (2, True), (6, True), (7, False)])
    def test_the_native_engine_can_write_it(
        self, spark: SparkSession, render: Any, scale: int, native: bool
    ) -> None:
        # format_number is what makes Fabric's native engine leave a hash to Spark.
        kind = T.DecimalType(38, scale)
        df = (
            spark.range(1)
            .select(F.col("id").cast(kind).alias("v"))
            .select(render(F.col("v"), kind))
        )
        plan = df._jdf.queryExecution().analyzed().toString()  # type: ignore[operator]
        assert ("format_number" not in plan) == native


@pytest.mark.spark
class TestLegacyDecimalText:
    """Legacy keys render decimals as 1.x did (cast with ANSI mode off), in any session."""

    def _rows(self, spark: SparkSession):
        return [
            spark.sql(f"SELECT CAST('{value}' AS DECIMAL(38, {scale})) AS v")
            for value, scale in _DECIMALS
        ]

    @pytest.mark.parametrize("ansi", ["false", "true"])
    def test_matches_the_ansi_off_cast(self, spark: SparkSession, ansi: str) -> None:
        from weevr.operations.hashing import build_key_preimage

        before = spark.conf.get("spark.sql.ansi.enabled")
        try:
            spark.conf.set("spark.sql.ansi.enabled", "false")
            expected = [
                df.select(F.col("v").cast("string")).collect()[0][0] for df in self._rows(spark)
            ]
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            got = [
                df.select(build_key_preimage(df, ["v"], "legacy")).collect()[0][0]
                for df in self._rows(spark)
            ]
        finally:
            if before is not None:
                spark.conf.set("spark.sql.ansi.enabled", before)
        assert got == expected
        assert "0E-10" in got and "-1E-10" in got  # the scientific forms are exercised


@pytest.mark.spark
class TestConcatStrategy:
    """A concat key joins its columns' values with the declared separator."""

    def _keys(self, separator: str = "-") -> KeyConfig:
        return KeyConfig.model_validate(
            {
                "additional_keys": {
                    "code": {
                        "columns": ["org", "nbr"],
                        "algorithm": "concat",
                        "separator": separator,
                    }
                }
            }
        )

    def test_concat_joins_with_the_separator(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("ACME", 42)], "org STRING, nbr INT")
        result = compute_keys(df, self._keys())
        assert dict(result.dtypes)["code"] == "string"
        assert result.collect()[0]["code"] == "ACME-42"

    def test_any_null_input_gives_a_null_key(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("ACME", None), (None, 7)], "org STRING, nbr INT")
        assert [r["code"] for r in compute_keys(df, self._keys()).collect()] == [None, None]

    def test_concat_ignores_the_hash_encoding(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([("a|b", 1)], "org STRING, nbr INT")
        legacy = KeyConfig.model_validate({**self._keys().model_dump(), "hash_encoding": "legacy"})
        assert compute_keys(df, legacy).collect()[0]["code"] == "a|b-1"
        assert compute_keys(df, self._keys()).collect()[0]["code"] == "a|b-1"

    def test_timestamp_input_is_the_same_in_every_time_zone(self, spark: SparkSession) -> None:
        keys = KeyConfig.model_validate(
            {
                "additional_keys": {
                    "code": {"columns": ["org", "ts"], "algorithm": "concat", "separator": "/"}
                }
            }
        )
        before = spark.conf.get("spark.sql.session.timeZone")
        values = []
        try:
            for time_zone in ["UTC", "America/New_York"]:
                spark.conf.set("spark.sql.session.timeZone", time_zone)
                df = spark.sql("SELECT 'o' AS org, timestamp_micros(1709251199123456) AS ts")
                values.append(compute_keys(df, keys).collect()[0]["code"])
        finally:
            if before is not None:
                spark.conf.set("spark.sql.session.timeZone", before)
        assert values[0] == values[1] == "o/1709251199123456"


class TestResolveAutoColumns:
    """Tests for resolve_auto_columns utility."""

    def test_returns_remaining_columns_sorted(self) -> None:
        all_cols = ["z_col", "a_col", "m_col", "sk", "bk"]
        exclude = {"sk", "bk"}
        result = resolve_auto_columns(all_cols, exclude)
        assert result == ["a_col", "m_col", "z_col"]

    def test_empty_exclude_returns_all_sorted(self) -> None:
        all_cols = ["c", "a", "b"]
        result = resolve_auto_columns(all_cols, set())
        assert result == ["a", "b", "c"]

    def test_exclude_all_returns_empty(self) -> None:
        all_cols = ["a", "b"]
        result = resolve_auto_columns(all_cols, {"a", "b"})
        assert result == []

    def test_exclude_set_with_unknown_columns_is_safe(self) -> None:
        # Columns in exclude_set that don't exist in df_columns are silently ignored
        all_cols = ["a", "b", "c"]
        result = resolve_auto_columns(all_cols, {"d", "e", "b"})
        assert result == ["a", "c"]


@pytest.mark.spark
class TestComputeNamedGroupHashes:
    """Tests for compute_named_group_hashes."""

    def test_named_group_adds_hash_column(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x", "b": "y"}])
        groups = {
            "core": ChangeDetectionGroupConfig(
                name="core_hash",
                columns=["a", "b"],
                on_change="overwrite",
                algorithm="sha256",
            )
        }
        result = compute_named_group_hashes(df, groups, exclude_columns=set())
        assert "core_hash" in result.columns

    def test_group_dict_key_used_when_name_is_none(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x", "b": "y"}])
        groups = {
            "my_group": ChangeDetectionGroupConfig(
                columns=["a"],
                on_change="overwrite",
                algorithm="sha256",
            )
        }
        result = compute_named_group_hashes(df, groups, exclude_columns=set())
        assert "my_group" in result.columns

    def test_static_group_with_no_name_and_no_algorithm_produces_no_column(
        self, spark: SparkSession
    ) -> None:
        df = spark.createDataFrame([{"a": "x", "b": "y"}])
        groups = {
            "_static": ChangeDetectionGroupConfig(
                columns=["b"],
                on_change="static",
                # name=None, algorithm=None — skip hash computation
            )
        }
        result = compute_named_group_hashes(df, groups, exclude_columns=set())
        # No new columns should be added for a static group with no name/algorithm
        assert set(result.columns) == {"a", "b"}

    def test_auto_columns_resolved_with_exclude(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "val": "x", "sk": "abc"}])
        groups = {
            "_default": ChangeDetectionGroupConfig(
                name="_row_hash",
                columns="auto",
                on_change="overwrite",
                algorithm="sha256",
            )
        }
        result = compute_named_group_hashes(df, groups, exclude_columns={"id", "sk"})
        assert "_row_hash" in result.columns

    def test_default_algorithm_is_sha256_when_none(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x"}])
        groups = {
            "g": ChangeDetectionGroupConfig(
                name="g_hash",
                columns=["a"],
                on_change="overwrite",
                algorithm=None,
            )
        }
        result = compute_named_group_hashes(df, groups, exclude_columns=set())
        assert "g_hash" in result.columns
        # sha256 produces 64-char hex
        lengths = {len(r["g_hash"]) for r in result.collect()}
        assert lengths == {64}

    def test_multiple_groups_each_get_own_column(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x", "b": "y", "c": "z"}])
        groups = {
            "group1": ChangeDetectionGroupConfig(
                name="hash1",
                columns=["a"],
                on_change="overwrite",
                algorithm="sha256",
            ),
            "group2": ChangeDetectionGroupConfig(
                name="hash2",
                columns=["b", "c"],
                on_change="overwrite",
                algorithm="md5",
            ),
        }
        result = compute_named_group_hashes(df, groups, exclude_columns=set())
        assert "hash1" in result.columns
        assert "hash2" in result.columns


@pytest.mark.spark
class TestComputeAdditionalKeys:
    """Tests for compute_additional_keys."""

    def test_additional_key_column_added(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"region": "EU", "category": "tech"}])
        additional_keys = {
            "region_key": GeneratedKey(
                name="region_sk",
                columns=["region", "category"],
                algorithm="sha256",
            )
        }
        result = compute_additional_keys(df, additional_keys)
        assert "region_sk" in result.columns

    def test_multiple_additional_keys(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x", "b": "y", "c": "z"}])
        additional_keys = {
            "key1": GeneratedKey(name="key1_hash", columns=["a"], algorithm="md5"),
            "key2": GeneratedKey(name="key2_hash", columns=["b", "c"], algorithm="sha256"),
        }
        result = compute_additional_keys(df, additional_keys)
        assert "key1_hash" in result.columns
        assert "key2_hash" in result.columns

    def test_additional_key_is_non_null(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"a": "x"}, {"a": "y"}])
        additional_keys = {"ak": GeneratedKey(name="ak_hash", columns=["a"], algorithm="sha256")}
        result = compute_additional_keys(df, additional_keys)
        null_count = result.filter("ak_hash IS NULL").count()
        assert null_count == 0


@pytest.mark.spark
class TestComputeDimensionKeys:
    """Tests for compute_dimension_keys — the top-level dimension hashing function."""

    def _minimal_config(self) -> DimensionConfig:
        return DimensionConfig(
            business_key=["id"],
            surrogate_key=GeneratedKey(name="sk", columns=["id"]),
        )

    def test_minimal_config_adds_sk_and_default_row_hash(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "name": "alice"}, {"id": 2, "name": "bob"}])
        config = self._minimal_config()
        result = compute_dimension_keys(df, config)
        assert "sk" in result.columns
        assert "_row_hash" in result.columns
        assert result.count() == 2

    def test_surrogate_key_is_non_null(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "name": "alice"}])
        config = self._minimal_config()
        result = compute_dimension_keys(df, config)
        null_count = result.filter("sk IS NULL").count()
        assert null_count == 0

    def test_named_groups_each_produce_separate_hash_column(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "name": "alice", "dept": "eng", "status": "A"}])
        config = DimensionConfig(
            business_key=["id"],
            surrogate_key=GeneratedKey(name="sk", columns=["id"]),
            change_detection={
                "core": ChangeDetectionGroupConfig(
                    name="core_hash",
                    columns=["name", "dept"],
                    on_change="overwrite",
                    algorithm="sha256",
                ),
                "meta": ChangeDetectionGroupConfig(
                    name="meta_hash",
                    columns=["status"],
                    on_change="static",
                    algorithm="md5",
                ),
            },
        )
        result = compute_dimension_keys(df, config)
        assert "sk" in result.columns
        assert "core_hash" in result.columns
        assert "meta_hash" in result.columns

    def test_auto_columns_exclude_key_and_sk_columns(self, spark: SparkSession) -> None:
        # 'id' is BK + SK source; 'sk' is SK output; '_row_hash' is auto group output
        # auto should resolve to 'name' only
        df = spark.createDataFrame([{"id": 1, "name": "alice"}])
        config = self._minimal_config()
        result = compute_dimension_keys(df, config)
        # Row hash column should exist and be non-null
        assert "_row_hash" in result.columns
        null_count = result.filter("_row_hash IS NULL").count()
        assert null_count == 0

    def test_additional_keys_are_computed(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "name": "alice", "region": "EU"}])
        config = DimensionConfig(
            business_key=["id"],
            surrogate_key=GeneratedKey(name="sk", columns=["id"]),
            additional_keys={
                "region_key": GeneratedKey(
                    name="region_sk",
                    columns=["region"],
                    algorithm="sha256",
                )
            },
        )
        result = compute_dimension_keys(df, config)
        assert "sk" in result.columns
        assert "region_sk" in result.columns

    def test_missing_business_key_column_raises(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"id": 1, "name": "alice"}])
        config = DimensionConfig(
            business_key=["id", "missing_col"],
            surrogate_key=GeneratedKey(name="sk", columns=["id"]),
        )
        with pytest.raises(ExecutionError, match="missing_col"):
            compute_dimension_keys(df, config)

    def test_audit_columns_excluded_from_auto_hash(self, spark: SparkSession) -> None:
        """Audit columns are excluded from auto group hash when passed."""
        df = spark.createDataFrame(
            [{"id": 1, "name": "alice", "_loaded_at": "2026-01-01", "_run_id": "abc"}]
        )
        config = self._minimal_config()
        # With audit columns: auto should resolve to 'name' only
        result_with = compute_dimension_keys(df, config, audit_columns={"_loaded_at", "_run_id"})
        # Without audit columns: auto resolves to 'name', '_loaded_at', '_run_id'
        result_without = compute_dimension_keys(df, config, audit_columns=None)
        # The hash values should differ because different columns are hashed
        hash_with = result_with.select("_row_hash").collect()[0][0]
        hash_without = result_without.select("_row_hash").collect()[0][0]
        assert hash_with != hash_without

    def test_empty_auto_raises_execution_error(self, spark: SparkSession) -> None:
        """auto resolves to empty set when all columns are engine-managed."""
        # DataFrame with only BK + SK source columns — nothing left for auto
        df = spark.createDataFrame([{"id": 1}])
        config = DimensionConfig(
            business_key=["id"],
            surrogate_key=GeneratedKey(name="sk", columns=["id"]),
        )
        with pytest.raises(ExecutionError, match="no data columns remain"):
            compute_dimension_keys(df, config)

    def test_existing_compute_keys_still_works(self, spark: SparkSession) -> None:
        df = spark.createDataFrame([{"first": "alice", "last": "smith", "dept": "eng"}])
        keys = KeyConfig(
            business_key=["first", "last"],
            surrogate_key=GeneratedKey(name="sk"),
            change_detection=ChangeDetectionConfig(name="ch", columns=["dept"]),
        )
        result = compute_keys(df, keys)
        assert "sk" in result.columns
        assert "ch" in result.columns
