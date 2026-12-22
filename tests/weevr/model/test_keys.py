"""Tests for KeyConfig, GeneratedKey, and ChangeDetectionConfig models."""

import pytest
from pydantic import ValidationError

from weevr.model.keys import ChangeDetectionConfig, GeneratedKey, KeyConfig


def _codes(exc: pytest.ExceptionInfo[ValidationError]) -> list[str]:
    return [e["type"] for e in exc.value.errors()]


class TestGeneratedKey:
    """Test the GeneratedKey model on its own."""

    def test_minimal(self):
        """GeneratedKey with just a name."""
        s = GeneratedKey(name="sk_id")
        assert s.name == "sk_id"
        assert s.algorithm == "sha256"
        assert s.columns is None

    def test_name_and_columns_are_optional(self):
        """A bare GeneratedKey leaves name and columns to its declaration site."""
        s = GeneratedKey()
        assert s.name is None
        assert s.columns is None

    def test_md5_algorithm(self):
        """GeneratedKey accepts md5 algorithm."""
        s = GeneratedKey(name="sk_id", algorithm="md5")
        assert s.algorithm == "md5"

    def test_xxhash64_algorithm(self):
        """GeneratedKey accepts xxhash64 algorithm."""
        s = GeneratedKey(name="sk_id", algorithm="xxhash64")
        assert s.algorithm == "xxhash64"

    def test_output_default_native(self):
        """GeneratedKey defaults output to native."""
        s = GeneratedKey(name="sk_id")
        assert s.output == "native"

    def test_output_string(self):
        """GeneratedKey accepts string output."""
        s = GeneratedKey(name="sk_id", algorithm="xxhash64", output="string")
        assert s.output == "string"

    def test_invalid_algorithm_raises(self):
        """Unknown algorithm raises ValidationError."""
        with pytest.raises(ValidationError):
            GeneratedKey(name="sk", algorithm="blake2")  # type: ignore[arg-type]

    def test_frozen(self):
        """GeneratedKey is immutable."""
        s = GeneratedKey(name="sk_id")
        with pytest.raises(ValidationError):
            s.name = "other"  # type: ignore[misc]

    def test_round_trip(self):
        """GeneratedKey round-trips."""
        s = GeneratedKey(name="sk_id", algorithm="md5")
        assert GeneratedKey.model_validate(s.model_dump()) == s


class TestChangeDetectionConfig:
    """Test ChangeDetectionConfig model."""

    def test_minimal(self):
        """ChangeDetectionConfig with name and columns."""
        c = ChangeDetectionConfig(name="hash_row", columns=["col_a", "col_b"])
        assert c.name == "hash_row"
        assert c.columns == ["col_a", "col_b"]
        assert c.algorithm == "md5"

    def test_sha256_algorithm(self):
        """ChangeDetectionConfig accepts sha256."""
        c = ChangeDetectionConfig(name="h", columns=["x"], algorithm="sha256")
        assert c.algorithm == "sha256"

    def test_xxhash64_algorithm(self):
        """ChangeDetectionConfig accepts xxhash64 algorithm."""
        c = ChangeDetectionConfig(name="h", columns=["x"], algorithm="xxhash64")
        assert c.algorithm == "xxhash64"

    def test_output_default_native(self):
        """ChangeDetectionConfig defaults output to native."""
        c = ChangeDetectionConfig(name="h", columns=["x"])
        assert c.output == "native"

    def test_output_string(self):
        """ChangeDetectionConfig accepts string output."""
        c = ChangeDetectionConfig(name="h", columns=["x"], algorithm="xxhash64", output="string")
        assert c.output == "string"

    def test_invalid_algorithm_raises(self):
        """Unknown algorithm raises ValidationError."""
        with pytest.raises(ValidationError):
            ChangeDetectionConfig(name="h", columns=["x"], algorithm="blake2")  # type: ignore[arg-type]

    def test_frozen(self):
        """ChangeDetectionConfig is immutable."""
        c = ChangeDetectionConfig(name="h", columns=["x"])
        with pytest.raises(ValidationError):
            c.columns = ["y"]  # type: ignore[misc]

    def test_round_trip(self):
        """ChangeDetectionConfig round-trips."""
        c = ChangeDetectionConfig(name="h", columns=["a", "b"], algorithm="sha256")
        assert ChangeDetectionConfig.model_validate(c.model_dump()) == c


class TestKeyConfig:
    """Test KeyConfig model."""

    def test_all_none_defaults(self):
        """KeyConfig with no fields is valid."""
        k = KeyConfig()
        assert k.business_key is None
        assert k.surrogate_key is None
        assert k.change_detection is None

    def test_with_business_key(self):
        """KeyConfig with business_key list."""
        k = KeyConfig(business_key=["customer_id", "order_date"])
        assert k.business_key == ["customer_id", "order_date"]

    def test_with_surrogate_key(self):
        """KeyConfig with nested GeneratedKey."""
        k = KeyConfig(business_key=["id"], surrogate_key={"name": "sk_id", "algorithm": "sha256"})  # type: ignore[arg-type]
        assert isinstance(k.surrogate_key, GeneratedKey)
        assert k.surrogate_key.name == "sk_id"

    def test_with_change_detection(self):
        """KeyConfig with nested ChangeDetectionConfig."""
        k = KeyConfig(change_detection={"name": "row_hash", "columns": ["a", "b"]})  # type: ignore[arg-type]
        assert isinstance(k.change_detection, ChangeDetectionConfig)

    def test_all_sub_configs(self):
        """KeyConfig with all sub-configs populated."""
        k = KeyConfig(
            business_key=["id"],
            surrogate_key={"name": "sk", "algorithm": "md5"},  # type: ignore[arg-type]
            change_detection={"name": "ch", "columns": ["col1"]},  # type: ignore[arg-type]
        )
        assert k.business_key == ["id"]
        assert isinstance(k.surrogate_key, GeneratedKey)
        assert isinstance(k.change_detection, ChangeDetectionConfig)

    def test_frozen(self):
        """KeyConfig is immutable."""
        k = KeyConfig(business_key=["id"])
        with pytest.raises(ValidationError):
            k.business_key = ["other"]  # type: ignore[misc]

    def test_round_trip(self):
        """KeyConfig round-trips."""
        k = KeyConfig(
            business_key=["id"],
            surrogate_key={"name": "sk", "algorithm": "sha256"},  # type: ignore[arg-type]
            change_detection={"name": "ch", "columns": ["a"]},  # type: ignore[arg-type]
        )
        assert KeyConfig.model_validate(k.model_dump()) == k


class TestKeyConfigGeneratedKeyDefaults:
    """The thread declaration site fills a GeneratedKey's columns and checks its name."""

    def test_surrogate_key_columns_default_to_business_key(self):
        """A surrogate key without columns hashes the business key."""
        k = KeyConfig(business_key=["a", "b"], surrogate_key={"name": "sk"})  # type: ignore[arg-type]
        assert k.surrogate_key is not None
        assert k.surrogate_key.columns == ["a", "b"]

    def test_surrogate_key_declared_columns_are_kept(self):
        """Declared surrogate key columns win over the business key."""
        k = KeyConfig(
            business_key=["a"],
            surrogate_key={"name": "sk", "columns": ["a", "b"]},  # type: ignore[arg-type]
        )
        assert k.surrogate_key is not None
        assert k.surrogate_key.columns == ["a", "b"]

    def test_surrogate_key_columns_without_business_key(self):
        """A surrogate key may name its own columns with no business key."""
        k = KeyConfig(surrogate_key={"name": "sk", "columns": ["a"]})  # type: ignore[arg-type]
        assert k.surrogate_key is not None
        assert k.surrogate_key.columns == ["a"]

    def test_surrogate_key_with_no_inputs_is_c403(self):
        """No columns and no business key is a load error, not a silently skipped key."""
        with pytest.raises(ValidationError) as exc:
            KeyConfig(surrogate_key={"name": "sk"})  # type: ignore[arg-type]
        assert _codes(exc) == ["C403"]

    def test_surrogate_key_without_name_is_c101(self):
        """A surrogate key must name its output column."""
        with pytest.raises(ValidationError) as exc:
            KeyConfig(business_key=["a"], surrogate_key={})  # type: ignore[arg-type]
        assert _codes(exc) == ["C101"]

    def test_empty_surrogate_key_columns_is_c401(self):
        """An empty columns list is rejected."""
        with pytest.raises(ValidationError) as exc:
            KeyConfig(business_key=["a"], surrogate_key={"name": "sk", "columns": []})  # type: ignore[arg-type]
        assert _codes(exc) == ["C401"]

    def test_filled_config_round_trips(self):
        """The filled columns survive a dump and reload."""
        k = KeyConfig(business_key=["a"], surrogate_key={"name": "sk"})  # type: ignore[arg-type]
        assert KeyConfig.model_validate(k.model_dump()) == k


class TestKeyConfigAdditionalKeys:
    """A thread declares any number of additional generated keys."""

    def test_additional_keys_load_with_map_key_names(self):
        """Each entry outputs to its map key and hashes its own columns."""
        k = KeyConfig(
            business_key=["order_id"],
            surrogate_key={"name": "order_sk"},  # type: ignore[arg-type]
            additional_keys={  # type: ignore[arg-type]
                "customer_fk": {"columns": ["customer_nbr", "org"]},
                "product_fk": {"columns": ["sku"], "algorithm": "md5"},
            },
        )
        assert k.additional_keys is not None
        assert k.additional_keys["customer_fk"].name == "customer_fk"
        assert k.additional_keys["customer_fk"].columns == ["customer_nbr", "org"]
        assert k.additional_keys["product_fk"].algorithm == "md5"

    def test_additional_key_columns_default_to_business_key(self):
        """An entry without columns hashes the business key."""
        k = KeyConfig(business_key=["id"], additional_keys={"durable": {}})  # type: ignore[arg-type]
        assert k.additional_keys is not None
        assert k.additional_keys["durable"].columns == ["id"]

    def test_additional_keys_default_none(self):
        """additional_keys is unset by default."""
        assert KeyConfig().additional_keys is None


class TestCopyStrategy:
    """``algorithm: copy`` adopts exactly one column's value."""

    def test_copy_with_one_column_loads_at_every_site(self):
        """Thread surrogate key, thread additional key and dimension sites accept copy."""
        from weevr.model.dimension import DimensionConfig

        k = KeyConfig(
            business_key=["id"],
            surrogate_key={"name": "sk", "algorithm": "copy"},  # type: ignore[arg-type]
            additional_keys={"legacy_id": {"columns": ["crm_id"], "algorithm": "copy"}},  # type: ignore[arg-type]
        )
        assert k.surrogate_key is not None
        assert k.surrogate_key.algorithm == "copy"
        d = DimensionConfig(
            business_key=["date_id"],
            surrogate_key={"name": "date_sk", "algorithm": "copy"},  # type: ignore[arg-type]
        )
        assert d.surrogate_key.columns == ["date_id"]

    def test_copy_with_two_columns_is_c446(self):
        """copy takes exactly one column."""
        with pytest.raises(ValidationError) as exc:
            KeyConfig(
                business_key=["id"],
                surrogate_key={"name": "sk", "columns": ["a", "b"], "algorithm": "copy"},  # type: ignore[arg-type]
            )
        assert _codes(exc) == ["C446"]

    def test_copy_defaulting_to_a_composite_business_key_is_c446(self):
        """A defaulted two-column business key is two columns too."""
        with pytest.raises(ValidationError) as exc:
            KeyConfig(business_key=["a", "b"], additional_keys={"k": {"algorithm": "copy"}})  # type: ignore[arg-type]
        assert _codes(exc) == ["C446"]


class TestNoneStrategyOnThreads:
    """``none`` is not allowed anywhere on a thread's keys block."""

    def test_thread_surrogate_key_none_is_c447(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(business_key=["id"], surrogate_key={"name": "sk", "algorithm": "none"})  # type: ignore[arg-type]
        assert _codes(exc) == ["C447"]

    def test_thread_additional_key_none_is_c447(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(business_key=["id"], additional_keys={"k": {"algorithm": "none"}})  # type: ignore[arg-type]
        assert _codes(exc) == ["C447"]


class TestHashEncoding:
    """Key blocks choose how hash inputs are encoded."""

    def test_canonical_is_the_default(self):
        from weevr.model.dimension import DimensionConfig

        assert KeyConfig().hash_encoding == "canonical"
        d = DimensionConfig(business_key=["id"], surrogate_key={"name": "sk"})  # type: ignore[arg-type]
        assert d.hash_encoding == "canonical"

    def test_legacy_is_accepted(self):
        assert KeyConfig(hash_encoding="legacy").hash_encoding == "legacy"

    def test_unknown_encoding_is_rejected(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(hash_encoding="v1")  # type: ignore[arg-type]
        assert _codes(exc) == ["literal_error"]  # reported as C103


class TestConcatStrategy:
    """``algorithm: concat`` joins two or more columns with a declared separator."""

    def test_concat_loads_with_separator(self):
        k = KeyConfig(
            additional_keys={  # type: ignore[arg-type]
                "order_code": {"columns": ["org", "nbr"], "algorithm": "concat", "separator": "-"}
            }
        )
        assert k.additional_keys is not None
        assert k.additional_keys["order_code"].separator == "-"

    def test_concat_with_one_column_is_c446(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(
                additional_keys={"k": {"columns": ["a"], "algorithm": "concat", "separator": "-"}}  # type: ignore[arg-type]
            )
        assert _codes(exc) == ["C446"]

    def test_concat_without_separator_is_c403(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(additional_keys={"k": {"columns": ["a", "b"], "algorithm": "concat"}})  # type: ignore[arg-type]
        assert _codes(exc) == ["C403"]

    def test_separator_on_a_hash_is_c404(self):
        with pytest.raises(ValidationError) as exc:
            KeyConfig(additional_keys={"k": {"columns": ["a", "b"], "separator": "-"}})  # type: ignore[arg-type]
        assert _codes(exc) == ["C404"]


class TestKeyStrategies:
    """A key block names how each generated column is derived, for telemetry."""

    def test_thread_block_maps_each_generated_column(self):
        k = KeyConfig(
            business_key=["id"],
            surrogate_key={"name": "sk"},  # type: ignore[arg-type]
            change_detection={"name": "h", "columns": ["a"]},  # type: ignore[arg-type]
            additional_keys={  # type: ignore[arg-type]
                "fk": {"columns": ["a"], "algorithm": "md5"},
                "code": {"columns": ["a", "b"], "algorithm": "concat", "separator": "-"},
            },
        )
        assert k.key_strategies() == {"sk": "sha256", "fk": "md5", "code": "concat"}
        assert k.computes_hashes()

    def test_a_block_without_generated_keys_maps_nothing(self):
        assert KeyConfig(business_key=["id"]).key_strategies() == {}
        assert not KeyConfig(business_key=["id"]).computes_hashes()
        only_change = KeyConfig(change_detection={"name": "h", "columns": ["a"]})  # type: ignore[arg-type]
        assert only_change.key_strategies() == {}
        assert only_change.computes_hashes()

    def test_dimension_block_maps_its_keys(self):
        from weevr.model.dimension import DimensionConfig

        d = DimensionConfig(
            business_key=["id"],
            surrogate_key={"name": "sk", "algorithm": "none"},  # type: ignore[arg-type]
            additional_keys={"durable": {"algorithm": "xxhash64"}},  # type: ignore[arg-type]
        )
        assert d.key_strategies() == {"sk": "none", "durable": "xxhash64"}
        assert d.computes_hashes()


def test_thread_schema_defines_generated_key_once() -> None:
    """Every key declaration site references the one GeneratedKey definition."""
    import json

    from weevr.model import Thread

    schema = Thread.model_json_schema()
    defs = schema["$defs"]
    assert "GeneratedKey" in defs
    assert not {"SurrogateKeyConfig", "DimensionSurrogateKeyConfig", "AdditionalKeyConfig"} & set(
        defs
    )
    assert json.dumps(schema).count('"#/$defs/GeneratedKey"') >= 4
