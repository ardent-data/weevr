"""Dimension target configuration models."""

from datetime import date
from typing import Any, Literal

from pydantic import Field, field_validator, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase
from weevr.model.keys import (
    GeneratedKey,
    HashAlgorithm,
    HashEncoding,
    check_generated_key,
    check_output_names,
    fill_key_block,
    generated_key_strategies,
    hashes_any,
)


class ChangeDetectionGroupConfig(FrozenBase):
    """Configuration for a single change detection group within a dimension.

    Groups may be named (part of a named-groups map) or anonymous. When
    ``columns`` is ``"auto"``, the engine selects all non-key source columns
    not already claimed by another group.

    Attributes:
        name: Optional display name for the group (used as output column name
            when not overridden by the dict key in DimensionConfig).
        algorithm: Hash algorithm. When ``None``, the engine applies a default.
        columns: Source columns for this group's hash, or ``"auto"`` to let the
            engine select the remaining unclaimed columns.
        on_change: Action when the hash changes: ``version`` creates a new SCD
            row (requires ``track_history: true``), ``overwrite`` updates in
            place, ``static`` marks the group as non-versioned metadata.
        output: Controls the output type for integer-returning algorithms.
    """

    name: str | None = Field(
        default=None,
        description=(
            "Optional display name for the group, used as the output hash column name "
            "when not overridden by the dict key in DimensionConfig."
        ),
    )
    algorithm: HashAlgorithm | None = Field(
        default=None,
        description="Hash algorithm for this group. When ``None``, the engine applies a default.",
    )
    columns: list[str] | Literal["auto"] = Field(
        description=(
            "Source columns for this group's hash, or ``auto`` to let the engine select "
            "the remaining unclaimed columns."
        ),
    )
    on_change: Literal["version", "overwrite", "static"] = Field(
        description=(
            "Action when the hash changes. ``version`` creates a new SCD row, ``overwrite`` "
            "updates in place, ``static`` marks the group as non-versioned metadata."
        ),
    )
    output: Literal["native", "string"] = Field(
        default="native",
        description=(
            "Controls the output type for integer-returning algorithms (xxhash64, crc32, "
            "murmur3). ``native`` preserves the algorithm's return type; ``string`` casts "
            "to StringType."
        ),
    )


class SystemMemberConfig(FrozenBase):
    """Configuration for a single system-reserved dimension member.

    System members occupy negative SK space and represent well-known sentinel
    rows such as "Unknown" or "Not Applicable".

    Attributes:
        sk: Surrogate key value for this system member. Must be negative.
        code: Short business code identifying the member (e.g. ``"UNKNOWN"``).
        label: Human-readable description (e.g. ``"Unknown"``).
    """

    sk: int = Field(
        description="Surrogate key value for this system member. Must be negative.",
    )
    code: str = Field(
        description="Short business code identifying the member (e.g. ``UNKNOWN``).",
    )
    label: str = Field(
        description="Human-readable description for the system member (e.g. ``Unknown``).",
    )

    @field_validator("sk")
    @classmethod
    def sk_must_be_negative(cls, v: int) -> int:
        """Enforce that all system member SK values are negative integers."""
        if v >= 0:
            raise rule_error("C105", f"system member sk must be negative, got {v}")
        return v


class ScdColumnConfig(FrozenBase):
    """SCD tracking column name configuration.

    Attributes:
        valid_from: Column name for the row effective-from timestamp.
        valid_to: Column name for the row effective-to timestamp.
        is_current: Column name for the current-row flag.
    """

    valid_from: str = Field(
        default="_valid_from",
        description="Column name for the row effective-from timestamp.",
    )
    valid_to: str = Field(
        default="_valid_to",
        description="Column name for the row effective-to timestamp.",
    )
    is_current: str = Field(
        default="_is_current",
        description="Column name for the current-row flag.",
    )


class ScdDateConfig(FrozenBase):
    """Boundary dates used in SCD valid-from / valid-to columns.

    Attributes:
        min: Valid-from date of system members, in ``YYYY-MM-DD`` format.
            An entity's first version starts at the run's time instead.
        max: Sentinel valid-to date for currently active rows,
            in ``YYYY-MM-DD`` format.
    """

    min: str = Field(
        default="1970-01-01",
        description=(
            "Valid-from date of system members, in ``YYYY-MM-DD`` format. An entity's first "
            "version starts at the time of the run that loads it."
        ),
    )
    max: str = Field(
        default="9999-12-31",
        description=("Sentinel valid-to date for currently active rows, in ``YYYY-MM-DD`` format."),
    )

    @model_validator(mode="after")
    def min_before_max(self) -> "ScdDateConfig":
        """Validate that min is strictly before max."""
        try:
            min_date = date.fromisoformat(self.min)
            max_date = date.fromisoformat(self.max)
        except ValueError as exc:
            raise rule_error("C103", f"dates must be in YYYY-MM-DD format: {exc}") from exc
        if min_date >= max_date:
            raise rule_error(
                "C406", f"dates.min ({self.min}) must be before dates.max ({self.max})"
            )
        return self


class DimensionConfig(FrozenBase):
    """Full configuration for a dimension analytical target.

    Defines the surrogate key, business key, optional SCD tracking, change
    detection groups, additional keys, system members, and SCD column/date
    boundaries for a dimension table produced by the weevr engine.

    Attributes:
        business_key: One or more source columns that form the natural key.
        surrogate_key: Surrogate key generation configuration.
        track_history: When ``True``, the target is an SCD Type 2 table and
            groups with ``on_change: version`` produce new history rows.
        previous_columns: Map of output column name → source column name for
            capturing the previous value of selected attributes.
        change_detection: Named map of change detection groups. Each key is the
            group name (used as the output hash column name unless the group
            config provides its own ``name``).
        hash_encoding: How hash inputs are encoded: ``canonical`` (default) or
            ``legacy`` (the 1.x encoding, for tables whose keys 1.x wrote).
        additional_keys: Named map of additional generated keys. An entry's output
            column is its ``name``, else its map key; ``columns`` defaults to
            ``business_key``.
        columns: SCD tracking column names. Defaults to ``_valid_from``,
            ``_valid_to``, ``_is_current``.
        dates: SCD boundary dates. Defaults to ``1970-01-01`` / ``9999-12-31``.
        seed_system_members: When ``True``, the engine inserts ``system_members``
            rows during the first load.
        system_members: Reserved sentinel rows with negative SK values.
        label_column: Optional column name for a human-readable row label.
    """

    business_key: list[str] = Field(
        description="One or more source columns that form the natural key.",
    )
    surrogate_key: GeneratedKey = Field(
        description=(
            "Surrogate key generation configuration. ``columns`` defaults to ``business_key``."
        ),
    )
    track_history: bool = Field(
        default=False,
        description=(
            "When ``True``, the target is an SCD Type 2 table and groups with "
            "``on_change: version`` produce new history rows."
        ),
    )
    previous_columns: dict[str, str] | None = Field(
        default=None,
        description=(
            "Map of output column name to source column name for capturing the previous "
            "value of selected attributes."
        ),
    )
    change_detection: dict[str, ChangeDetectionGroupConfig] | None = Field(
        default=None,
        description=(
            "Named map of change detection groups. Each key is the group name used as the "
            "output hash column name unless the group config provides its own ``name``."
        ),
    )
    additional_keys: dict[str, GeneratedKey] | None = Field(
        default=None,
        description=(
            "Named map of additional generated keys. An entry's output column is its "
            "``name``, else its map key; ``columns`` defaults to ``business_key``."
        ),
    )
    hash_encoding: HashEncoding = Field(
        default="canonical",
        description=(
            "How the surrogate key, change-detection and additional-key hash inputs are "
            "encoded. ``canonical`` (default) never gives two different tuples of values the "
            "same hash input; ``legacy`` keeps the 1.x encoding and its stored key values."
        ),
    )
    columns: ScdColumnConfig = Field(
        default=ScdColumnConfig(),
        description=(
            "SCD tracking column names. Defaults to ``_valid_from``, ``_valid_to``, "
            "``_is_current``."
        ),
    )
    dates: ScdDateConfig = Field(
        default=ScdDateConfig(),
        description=("SCD boundary dates. Defaults to ``1970-01-01`` / ``9999-12-31``."),
    )
    seed_system_members: bool = Field(
        default=False,
        description=(
            "When ``True``, the engine inserts ``system_members`` rows during the first load."
        ),
    )
    system_members: list[SystemMemberConfig] | None = Field(
        default=None,
        description="Reserved sentinel rows with negative SK values.",
    )
    label_column: str | None = Field(
        default=None,
        description="Optional column name for a human-readable row label.",
    )

    @model_validator(mode="before")
    @classmethod
    def _apply_change_detection_default(cls, data: Any) -> Any:
        """Populate change_detection with a default group when it is absent."""
        if isinstance(data, dict) and data.get("change_detection") is None:
            track = data.get("track_history", False)
            data = {
                **data,
                "change_detection": {
                    "_default": {
                        "name": "_row_hash",
                        "algorithm": "sha256",
                        "columns": "auto",
                        "on_change": "version" if track else "overwrite",
                    }
                },
            }
        return data

    @model_validator(mode="after")
    def validate_business_key_non_empty(self) -> "DimensionConfig":
        """Validate that business_key contains at least one column."""
        if not self.business_key:
            raise rule_error("C401", "business_key must contain at least one column")
        return self

    def key_strategies(self) -> dict[str, str]:
        """Each generated key column (surrogate and additional), mapped to its strategy."""
        return generated_key_strategies(self.surrogate_key, self.additional_keys)

    def computes_hashes(self) -> bool:
        """Whether the dimension computes any hash, so ``hash_encoding`` applies to it."""
        return bool(self.change_hash_columns()) or hashes_any(self.key_strategies())

    def change_hash_columns(self) -> list[str]:
        """The hash column of each change-detection group that has one.

        A static group with no name and no algorithm computes no hash.
        """
        return [
            group.name if group.name is not None else key
            for key, group in (self.change_detection or {}).items()
            if not (group.on_change == "static" and group.name is None and group.algorithm is None)
        ]

    @model_validator(mode="before")
    @classmethod
    def _fill_generated_keys(cls, data: Any) -> Any:
        """Default key names to their map keys and key columns to the business key."""
        return fill_key_block(data)

    @model_validator(mode="after")
    def validate_generated_keys(self) -> "DimensionConfig":
        """Validate generated keys and that no two generated columns share a name.

        The set covers the surrogate key, every additional key and every change
        detection group that produces a hash column.
        """
        check_generated_key(self.surrogate_key, "surrogate_key", allow_none=True)
        if self.surrogate_key.algorithm == "none" and self.seed_system_members:
            raise rule_error(
                "C402",
                "surrogate_key algorithm none can't be combined with seed_system_members: the "
                "key column belongs to the data, so the engine won't seed sentinel keys into it",
                hint="set seed_system_members: false, or seed the members through target.seed",
            )
        outputs: list[tuple[str, str]] = [("surrogate_key", self.surrogate_key.output_column)]
        for key, group in (self.change_detection or {}).items():
            if group.on_change == "static" and group.name is None and group.algorithm is None:
                continue  # produces no column
            output = group.name if group.name is not None else key
            outputs.append((f"change_detection.{key}", output))
        for key, entry in (self.additional_keys or {}).items():
            check_generated_key(entry, f"additional_keys.{key}")
            outputs.append((f"additional_keys.{key}", entry.output_column))
        check_output_names(outputs)
        return self

    @model_validator(mode="after")
    def validate_change_detection_groups(self) -> "DimensionConfig":
        """Validate cross-group constraints on change_detection.

        Rules enforced:
        - No column may appear in more than one explicit (non-auto) group.
        - At most one group may use ``columns: auto``.
        - When ``track_history`` is ``False``, no group may use
          ``on_change: version``.
        """
        if not self.change_detection:
            return self

        seen_columns: set[str] = set()
        auto_count = 0

        for group_name, group in self.change_detection.items():
            if self.track_history is False and group.on_change == "version":
                raise rule_error(
                    "C403",
                    f"change_detection group '{group_name}' has on_change: version "
                    f"but track_history is False — enable track_history to use versioning",
                )

            if group.columns == "auto":
                auto_count += 1
                if auto_count > 1:
                    raise rule_error(
                        "C402", "at most one change_detection group may use columns: auto"
                    )
            else:
                for col in group.columns:  # type: ignore[union-attr]
                    if col in seen_columns:
                        raise rule_error(
                            "C440", f"column '{col}' appears in multiple change_detection groups"
                        )
                    seen_columns.add(col)

        return self
