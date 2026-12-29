"""Tests for Target and ColumnMapping models."""

import pytest
from pydantic import ValidationError

from weevr.diagnostics.pydantic import from_validation_error
from weevr.model.drift import DriftConfig
from weevr.model.target import ColumnMapping, Target
from weevr.model.types import SparkExpr


class TestColumnMapping:
    """Test ColumnMapping model."""

    def test_minimal_empty(self):
        """ColumnMapping with no fields is valid."""
        cm = ColumnMapping()
        assert cm.expr is None
        assert cm.type is None
        assert cm.default is None
        assert cm.discard is False

    def test_with_expr(self):
        """ColumnMapping with a SparkExpr."""
        cm = ColumnMapping(expr=SparkExpr("amount * 1.1"))
        assert cm.expr == "amount * 1.1"

    def test_with_type(self):
        """ColumnMapping with a type cast."""
        cm = ColumnMapping(type="decimal(18,2)")
        assert cm.type == "decimal(18,2)"

    def test_on_error_aborts_by_default(self):
        """A value that can't be cast stops the thread unless the mapping says otherwise."""
        assert ColumnMapping(type="int").on_error == "abort"
        assert ColumnMapping(type="int", on_error="set_null").on_error == "set_null"

    @pytest.mark.parametrize(
        ("data", "code"),
        [({"type": "int", "on_error": "null"}, "C103"), ({"on_error": "set_null"}, "C404")],
    )
    def test_on_error_is_refused(self, data, code):
        """Another option is refused, and so is one for a column that isn't cast."""
        with pytest.raises(ValidationError) as caught:
            ColumnMapping.model_validate(data)
        assert [d.code for d in from_validation_error(caught.value, data)] == [code]

    def test_with_default(self):
        """ColumnMapping with a default value."""
        cm = ColumnMapping(default=0)
        assert cm.default == 0

    def test_drop_flag(self):
        """ColumnMapping with discard=True."""
        cm = ColumnMapping(discard=True)
        assert cm.discard is True

    def test_expr_and_drop_raises(self):
        """expr and discard=True together raise ValidationError."""
        with pytest.raises(ValidationError, match="mutually exclusive"):
            ColumnMapping(expr=SparkExpr("col + 1"), discard=True)

    def test_frozen(self):
        """ColumnMapping is immutable."""
        cm = ColumnMapping(type="string")
        with pytest.raises(ValidationError):
            cm.type = "int"  # type: ignore[misc]

    def test_round_trip(self):
        """ColumnMapping round-trips."""
        cm = ColumnMapping(expr=SparkExpr("x * 2"), type="double")
        assert ColumnMapping.model_validate(cm.model_dump()) == cm


class TestTarget:
    """Test Target model."""

    def test_default_mapping_mode(self):
        """Default mapping mode is 'auto'."""
        t = Target(alias="test")
        assert t.mapping_mode == "auto"

    def test_explicit_mapping_mode(self):
        """explicit mapping mode is valid."""
        t = Target(alias="test", mapping_mode="explicit")
        assert t.mapping_mode == "explicit"

    def test_invalid_mapping_mode_raises(self):
        """Unknown mapping mode raises ValidationError."""
        with pytest.raises(ValidationError):
            Target(mapping_mode="manual")  # type: ignore[arg-type]

    def test_with_columns(self):
        """Target accepts columns dict with ColumnMapping values."""
        t = Target(
            alias="test",
            columns={  # type: ignore[arg-type]
                "amount_usd": {"expr": "amount * rate", "type": "double"},
                "is_active": {"default": True},
            },
        )
        assert t.columns is not None
        assert isinstance(t.columns["amount_usd"], ColumnMapping)
        assert t.columns["amount_usd"].expr == "amount * rate"

    def test_with_partition_by(self):
        """Target accepts partition_by list."""
        t = Target(alias="test", partition_by=["year", "month"])
        assert t.partition_by == ["year", "month"]

    def test_with_audit_columns(self):
        """Target accepts audit_columns dict."""
        t = Target(
            alias="test",
            audit_columns={"_loaded_at": "current_timestamp()", "_run_id": "'abc'"},
        )
        assert t.audit_columns is not None
        assert t.audit_columns["_loaded_at"] == "current_timestamp()"
        assert t.audit_columns["_run_id"] == "'abc'"

    def test_neither_alias_nor_path_raises(self):
        """Target with neither alias nor path raises ValidationError."""
        with pytest.raises(ValidationError, match="alias.*path"):
            Target()

    def test_all_none_optional_defaults(self):
        """Target with only alias has all-None optional fields."""
        t = Target(alias="test")
        assert t.columns is None
        assert t.partition_by is None
        assert t.audit_columns is None
        assert t.path is None

    def test_with_alias(self):
        """Target accepts alias for Delta table name."""
        t = Target(alias="gold.dim_customer")
        assert t.alias == "gold.dim_customer"

    def test_with_path(self):
        """Target accepts path for physical write location."""
        t = Target(path="/mnt/lakehouse/tables/dim_customer")
        assert t.path == "/mnt/lakehouse/tables/dim_customer"

    def test_frozen(self):
        """Target is immutable."""
        t = Target(alias="test", mapping_mode="auto")
        with pytest.raises(ValidationError):
            t.mapping_mode = "explicit"  # type: ignore[misc]

    def test_round_trip(self):
        """Target round-trips."""
        t = Target(
            alias="test",
            mapping_mode="explicit",
            columns={"col_a": {"type": "string"}},  # type: ignore[arg-type]
            partition_by=["date"],
            audit_columns={"_loaded_at": "current_timestamp()"},
        )
        assert Target.model_validate(t.model_dump()) == t

    def test_audit_template_string_sugar(self):
        """audit_template accepts a string and normalizes it to a list."""
        t = Target(alias="test", audit_template="fabric")  # type: ignore[arg-type]
        assert t.audit_template == ["fabric"]

    def test_audit_template_list(self):
        """audit_template accepts a list of strings."""
        t = Target(alias="test", audit_template=["fabric", "custom"])
        assert t.audit_template == ["fabric", "custom"]

    def test_audit_template_default_none(self):
        """audit_template defaults to None."""
        t = Target(alias="test")
        assert t.audit_template is None

    def test_audit_template_inherit_default_true(self):
        """audit_template_inherit defaults to True."""
        t = Target(alias="test")
        assert t.audit_template_inherit is True

    def test_audit_template_inherit_false(self):
        """audit_template_inherit accepts False."""
        t = Target(alias="test", audit_template_inherit=False)
        assert t.audit_template_inherit is False

    def test_audit_columns_exclude_list(self):
        """audit_columns_exclude accepts a list of strings."""
        t = Target(alias="test", audit_columns_exclude=["_loaded_at", "_run_*"])
        assert t.audit_columns_exclude == ["_loaded_at", "_run_*"]

    def test_audit_columns_exclude_default_none(self):
        """audit_columns_exclude defaults to None."""
        t = Target(alias="test")
        assert t.audit_columns_exclude is None

    def test_round_trip_with_new_fields(self):
        """Target round-trips with all new audit template fields."""
        t = Target(
            alias="test",
            audit_template=["fabric", "custom"],
            audit_template_inherit=False,
            audit_columns_exclude=["_loaded_at"],
        )
        assert Target.model_validate(t.model_dump()) == t

    def test_exclude_valid_patterns(self):
        """audit_columns_exclude accepts valid non-empty glob patterns."""
        t = Target(alias="test", audit_columns_exclude=["_batch_*", "_custom"])
        assert t.audit_columns_exclude == ["_batch_*", "_custom"]

    def test_exclude_empty_string_rejected(self):
        """audit_columns_exclude rejects empty string entries."""
        with pytest.raises(ValidationError, match="non-empty"):
            Target(alias="test", audit_columns_exclude=[""])


class TestTargetWarpFields:
    """Test Target warp and drift fields."""

    def test_warp_default_none(self):
        """warp defaults to None (auto-discovery enabled)."""
        t = Target(alias="test")
        assert t.warp is None

    def test_warp_string_reference(self):
        """warp accepts a string naming a .warp file."""
        t = Target(alias="test", warp="dim_customer")
        assert t.warp == "dim_customer"

    def test_warp_false_opt_out(self):
        """warp: false opts out of auto-discovery."""
        t = Target(alias="test", warp=False)
        assert t.warp is False

    def test_warp_mode_auto(self):
        """warp_mode accepts 'auto'."""
        t = Target(alias="test", warp_mode="auto")
        assert t.warp_mode == "auto"

    def test_warp_mode_default_none(self):
        """warp_mode defaults to None."""
        t = Target(alias="test")
        assert t.warp_mode is None

    def test_warp_init_default_false(self):
        """warp_init defaults to False."""
        t = Target(alias="test")
        assert t.warp_init is False

    def test_warp_init_true(self):
        """warp_init accepts True."""
        t = Target(alias="test", warp_init=True)
        assert t.warp_init is True

    def test_on_warp_violation_default_warn(self):
        """on_warp_violation defaults to 'warn'."""
        t = Target(alias="test")
        assert t.on_warp_violation == "warn"

    def test_on_warp_violation_abort(self):
        """on_warp_violation accepts 'abort'."""
        t = Target(alias="test", on_warp_violation="abort")
        assert t.on_warp_violation == "abort"

    def test_on_warp_violation_ignore(self):
        """on_warp_violation accepts 'ignore'."""
        t = Target(alias="test", on_warp_violation="ignore")
        assert t.on_warp_violation == "ignore"

    def test_drift_defaults(self):
        assert Target(alias="test").drift == DriftConfig(tables="create", columns="discard")

    @pytest.mark.parametrize(
        ("kind", "options"),
        [("tables", ["create", "abort"]), ("columns", ["discard", "add", "abort"])],
    )
    def test_drift_options(self, kind: str, options: list[str]):
        for option in options:
            target = Target.model_validate({"alias": "test", "drift": {kind: option}})
            assert getattr(target.drift, kind) == option
        with pytest.raises(ValidationError):
            Target.model_validate({"alias": "test", "drift": {kind: "error"}})

    def test_round_trip_with_warp_fields(self):
        """Target with warp fields round-trips."""
        t = Target(
            alias="test",
            warp="dim_customer",
            warp_mode="auto",
            warp_init=True,
            on_warp_violation="abort",
            drift=DriftConfig(tables="abort", columns="add"),
        )
        assert Target.model_validate(t.model_dump()) == t

    def test_round_trip_warp_false(self):
        """Target with warp: false round-trips."""
        t = Target(alias="test", warp=False)
        assert Target.model_validate(t.model_dump()) == t


class TestTargetConnectionFields:
    """Test Target connection, schema, and table fields."""

    def test_connection_and_table_parses(self):
        """Target with connection + table is valid."""
        t = Target(connection="my_lakehouse", table="dim_customer")
        assert t.connection == "my_lakehouse"
        assert t.table == "dim_customer"
        assert t.schema_override is None

    def test_connection_table_schema_parses(self):
        """Target with connection + table + schema is valid."""
        t = Target.model_validate(
            {"connection": "my_lakehouse", "table": "dim_customer", "schema": "gold"}
        )
        assert t.connection == "my_lakehouse"
        assert t.table == "dim_customer"
        assert t.schema_override == "gold"

    def test_connection_and_alias_raises(self):
        """connection and alias together raise ValidationError."""
        with pytest.raises(ValidationError, match="mutually exclusive"):
            Target(connection="my_lakehouse", alias="gold.dim_customer", table="dim_customer")

    def test_connection_without_table_raises(self):
        """connection without table raises ValidationError."""
        with pytest.raises(ValidationError, match="table"):
            Target(connection="my_lakehouse")

    def test_table_without_connection_means_default(self):
        """table without connection names the default connection."""
        assert Target(table="dim_customer").connection == "default"

    def test_table_beside_a_path_raises(self):
        """table next to a path still needs a connection."""
        with pytest.raises(ValidationError, match="connection"):
            Target(path="Tables/x", table="dim_customer")

    def test_existing_alias_target_unchanged(self):
        """Existing alias-based targets still parse correctly."""
        t = Target(alias="gold.dim_customer")
        assert t.alias == "gold.dim_customer"
        assert t.connection is None
        assert t.table is None

    def test_existing_path_target_unchanged(self):
        """Existing path-based targets still parse correctly."""
        t = Target(path="/mnt/lakehouse/tables/dim_customer")
        assert t.path == "/mnt/lakehouse/tables/dim_customer"
        assert t.connection is None
        assert t.table is None

    def test_round_trip_connection_target(self):
        """Target with connection fields round-trips."""
        t = Target(connection="my_lakehouse", table="dim_customer", schema="gold")
        assert Target.model_validate(t.model_dump()) == t


class TestTargetAnalyticalModes:
    """Test Target dimension, fact, and seed fields."""

    _dimension_data = {
        "business_key": ["customer_id"],
        "surrogate_key": {"name": "_sk", "columns": ["customer_id"]},
    }
    _fact_data = {"foreign_keys": ["customer_sk"]}
    _seed_data = {"rows": [{"id": 1, "name": "test"}]}

    def test_with_dimension(self):
        """Target accepts a dimension config."""
        t = Target(alias="test", dimension=self._dimension_data)  # type: ignore[arg-type]
        assert t.dimension is not None
        assert t.dimension.business_key == ["customer_id"]

    def test_with_fact(self):
        """Target accepts a fact config."""
        t = Target(alias="test", fact=self._fact_data)  # type: ignore[arg-type]
        assert t.fact is not None
        assert t.fact.foreign_keys == ["customer_sk"]

    def test_with_seed(self):
        """Target accepts a seed config."""
        t = Target(alias="test", seed=self._seed_data)  # type: ignore[arg-type]
        assert t.seed is not None
        assert t.seed.rows == [{"id": 1, "name": "test"}]

    def test_dimension_and_fact_mutually_exclusive(self):
        """dimension and fact together raise ValidationError."""
        with pytest.raises(ValidationError, match="mutually exclusive"):
            Target(
                alias="test",
                dimension=self._dimension_data,  # type: ignore[arg-type]
                fact=self._fact_data,  # type: ignore[arg-type]
            )

    def test_dimension_and_seed_compatible(self):
        """dimension and seed together are valid."""
        t = Target(
            alias="test",
            dimension=self._dimension_data,  # type: ignore[arg-type]
            seed=self._seed_data,  # type: ignore[arg-type]
        )
        assert t.dimension is not None
        assert t.seed is not None

    def test_fact_and_seed_compatible(self):
        """fact and seed together are valid."""
        t = Target(
            alias="test",
            fact=self._fact_data,  # type: ignore[arg-type]
            seed=self._seed_data,  # type: ignore[arg-type]
        )
        assert t.fact is not None
        assert t.seed is not None

    def test_round_trip_with_dimension(self):
        """Target with dimension round-trips."""
        t = Target(alias="test", dimension=self._dimension_data)  # type: ignore[arg-type]
        assert Target.model_validate(t.model_dump()) == t

    def test_round_trip_with_fact(self):
        """Target with fact round-trips."""
        t = Target(alias="test", fact=self._fact_data)  # type: ignore[arg-type]
        assert Target.model_validate(t.model_dump()) == t

    def test_round_trip_with_seed(self):
        """Target with seed round-trips."""
        t = Target(alias="test", seed=self._seed_data)  # type: ignore[arg-type]
        assert Target.model_validate(t.model_dump()) == t
