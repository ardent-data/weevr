"""Frozen key values for every v1 key declaration shape.

Each declaration site (thread surrogate key and change hash; dimension surrogate key,
change-detection group and additional key) is built from the config shape a v1 YAML file
uses, so the test holds while the model classes behind those shapes change. The values
were captured before the key models were consolidated and must never be regenerated: a
mismatch means stored keys would change for existing tables.

The shapes run under ``hash_encoding: legacy``, the encoding migrated 1.x projects keep.
Rows 1 and 2 (and 3 and 4) share keys on purpose — they are the separator and NULL
collisions of that encoding.
"""

from __future__ import annotations

import pytest
from pyspark.sql import DataFrame, SparkSession

from weevr.model.dimension import DimensionConfig
from weevr.model.keys import KeyConfig
from weevr.operations.hashing import compute_dimension_keys, compute_keys

_ROWS_SQL = """
SELECT * FROM VALUES
  (1, 'a|b', 'c', 10), (2, 'a', 'b|c', 20), (3, NULL, 'x', 30), (4, '__NULL__', 'x', 40)
  AS t(id, k1, k2, v)
"""

_THREAD_KEYS = {
    "hash_encoding": "legacy",
    "business_key": ["k1", "k2"],
    "surrogate_key": {"name": "sk"},
    "change_detection": {"name": "ch", "columns": ["k2", "v"], "algorithm": "md5"},
}

_DIMENSION = {
    "hash_encoding": "legacy",
    "business_key": ["k1"],
    "surrogate_key": {"name": "dsk", "columns": ["k1", "k2"], "algorithm": "xxhash64"},
    "change_detection": {"attrs": {"columns": ["v"], "on_change": "overwrite"}},
    "additional_keys": {
        "version_key": {"name": "vk", "columns": ["k1", "v"], "algorithm": "md5"},
    },
}

_SK_12 = "a52dd81bfd5e4e66d96b9f598382f6cbf8c5c3897654e6ae9055e03620fcf38e"
_SK_34 = "444ad4582de2b46c4bb9a3b93aab8b6f62f82373705a7dd5ac686279490bfeb7"

THREAD_GOLDEN = [
    (_SK_12, "aed15ab61e0d4ceb17c4fb7655e00d97"),
    (_SK_12, "1d6a2d8340b3380c3a06f424aa38157b"),
    (_SK_34, "6bb6667fce0545996f18fd569654f220"),
    (_SK_34, "a616ac7728dcb719a5ca50725a43f6b9"),
]

DIMENSION_GOLDEN = [
    (
        65021651631550898,
        "4a44dc15364204a80fe80e9039455cc1608281820fe2b24f1e5233ade6af1dd5",
        "ce781c6f46a606a12eb031bfc8439716",
    ),
    (
        65021651631550898,
        "f5ca38f748a1d6eaf726b8a42fb575c3c71f1864a8143301782de13da2d9202b",
        "41fe695825f99bbd33a051455a626117",
    ),
    (
        765993346388178962,
        "624b60c58c9d8bfb6ff1886c2fd605d2adeb6ea4da576068201b6c6958ce93f4",
        "7e71a775c6d18a8f463d6bc1ccf55669",
    ),
    (
        765993346388178962,
        "d59eced1ded07f84c145592f65bdf854358e009c5cd705f5215bf18697fed103",
        "569615107ae03c283ff4e85da9f447c3",
    ),
]


def _rows(spark: SparkSession) -> DataFrame:
    return spark.sql(_ROWS_SQL)


@pytest.mark.spark
def test_thread_keys_match_frozen_values(spark: SparkSession) -> None:
    """The v1 thread shape keeps its surrogate key and change hash values."""
    keys = KeyConfig.model_validate(_THREAD_KEYS)
    rows = compute_keys(_rows(spark), keys).orderBy("id").collect()
    assert [(r["sk"], r["ch"]) for r in rows] == THREAD_GOLDEN


@pytest.mark.spark
def test_dimension_keys_match_frozen_values(spark: SparkSession) -> None:
    """The v1 dimension shape keeps its surrogate, group and additional key values."""
    config = DimensionConfig.model_validate(_DIMENSION)
    rows = compute_dimension_keys(_rows(spark), config).orderBy("id").collect()
    assert [(r["dsk"], r["attrs"], r["vk"]) for r in rows] == DIMENSION_GOLDEN
