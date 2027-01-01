"""Tests for WriteConfig model."""

import pytest
from pydantic import ValidationError

from weevr.diagnostics.pydantic import from_validation_error
from weevr.model.write import UpdateRules, WriteConfig


class TestWriteConfig:
    """Test WriteConfig model."""

    def test_default_mode_is_overwrite(self):
        """Default write mode is overwrite."""
        w = WriteConfig()
        assert w.mode == "overwrite"

    def test_an_unknown_key_is_rejected(self):
        """A misspelled setting fails instead of being ignored."""
        with pytest.raises(ValidationError) as caught:
            WriteConfig.model_validate({"mode": "overwrite", "match_key": ["id"]})
        [found] = from_validation_error(caught.value, {"match_key": ["id"]})
        assert found.code == "C110"

    def test_append_mode(self):
        """Append mode is valid."""
        w = WriteConfig(mode="append")
        assert w.mode == "append"

    def test_insert_only_mode_invalid(self):
        """insert_only is no longer a valid write mode."""
        with pytest.raises(ValidationError):
            WriteConfig(mode="insert_only")  # type: ignore[arg-type]

    def test_merge_mode_with_keys(self):
        """Merge mode is valid when match_keys is supplied."""
        w = WriteConfig(mode="merge", match_keys=["id"])
        assert w.mode == "merge"
        assert w.match_keys == ["id"]

    def test_merge_without_keys_raises(self):
        """Merge mode without match_keys raises ValidationError."""
        with pytest.raises(ValidationError, match="match_keys"):
            WriteConfig(mode="merge")

    def test_default_on_match(self):
        """Default on_match is 'update'."""
        w = WriteConfig()
        assert w.on_match == "update"

    def test_default_on_no_match_target(self):
        """Default on_no_match_target is 'insert'."""
        w = WriteConfig()
        assert w.on_no_match_target == "insert"

    def test_default_on_no_match_source(self):
        """Default on_no_match_source is 'ignore'."""
        w = WriteConfig()
        assert w.on_no_match_source == "ignore"

    def test_invalid_mode_raises(self):
        """Unknown write mode raises ValidationError."""
        with pytest.raises(ValidationError):
            WriteConfig(mode="upsert")  # type: ignore[arg-type]

    def test_frozen(self):
        """WriteConfig is immutable."""
        w = WriteConfig(mode="append")
        with pytest.raises(ValidationError):
            w.mode = "overwrite"  # type: ignore[misc]

    def test_round_trip(self):
        """WriteConfig round-trips through model_dump/model_validate."""
        w = WriteConfig(
            mode="merge",
            match_keys=["id", "date"],
            on_match="ignore",
            on_no_match_source="hard_delete",
        )
        assert WriteConfig.model_validate(w.model_dump()) == w

    def test_soft_delete_active_value_defaults_to_none(self):
        """soft_delete_active_value is None by default."""
        w = WriteConfig()
        assert w.soft_delete_active_value is None

    def test_soft_delete_active_value_false_round_trip(self):
        """soft_delete_active_value=False round-trips correctly."""
        w = WriteConfig(
            mode="merge",
            match_keys=["id"],
            on_no_match_source="soft_delete",
            soft_delete_column="is_deleted",
            soft_delete_active_value=False,
        )
        restored = WriteConfig.model_validate(w.model_dump())
        assert restored == w
        assert restored.soft_delete_active_value is False

    def test_soft_delete_active_value_true_round_trip(self):
        """soft_delete_active_value=True round-trips correctly."""
        w = WriteConfig(
            mode="merge",
            match_keys=["id"],
            on_no_match_source="soft_delete",
            soft_delete_column="is_deleted",
            soft_delete_active_value=True,
        )
        restored = WriteConfig.model_validate(w.model_dump())
        assert restored == w
        assert restored.soft_delete_active_value is True


class TestUpdateRules:
    """Test which rule a column gets, and rules that can't be read."""

    def test_a_named_column_goes_before_the_star(self):
        rules = UpdateRules.model_validate({"never": ["Price"], "ignore_nulls": "*"})
        assert rules.rule_of("price") == "never"
        assert rules.rule_of("other") == "ignore_nulls"
        assert UpdateRules(max=["a"]).rule_of("other") is None

    @pytest.mark.parametrize(
        ("rules", "code"),
        [
            ({}, "C401"),
            ({"never": None}, "C401"),
            ({"never": []}, "C401"),
            ({"never": ["a"], "max": ["A"]}, "C444"),
            ({"never": ["a", "a"]}, "C444"),
            ({"never": "*", "ignore_nulls": "*"}, "C402"),
            ({"never": ["a", "*"]}, "C402"),
        ],
    )
    def test_rules_that_say_nothing_or_two_things(self, rules, code):
        with pytest.raises(ValidationError) as caught:
            UpdateRules.model_validate(rules)
        assert [d.code for d in from_validation_error(caught.value, rules)] == [code]

    @pytest.mark.parametrize("rules", [{"sum": ["a"]}, {"never": "a"}])
    def test_an_unknown_rule_or_a_bare_name_is_rejected(self, rules):
        with pytest.raises(ValidationError):
            UpdateRules.model_validate(rules)
