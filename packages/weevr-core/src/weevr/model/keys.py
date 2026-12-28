"""Key management models."""

from typing import Any, Literal

from pydantic import Field, model_validator

from weevr.diagnostics.rules import rule_error
from weevr.model.base import FrozenBase

HashAlgorithm = Literal["xxhash64", "sha1", "sha256", "sha384", "sha512", "md5", "crc32", "murmur3"]
"""The hash algorithms a generated key or change-detection hash can use."""

HashEncoding = Literal["canonical", "legacy"]
"""How a key block's hash inputs are encoded before hashing. ``canonical`` (the default)
encodes each value with its length, so distinct tuples of values never share a hash
input; ``legacy`` keeps the 1.x encoding (values joined with ``|``, NULL as the text
``__NULL__``), for tables whose stored keys were written by 1.x."""

KeyStrategy = Literal[HashAlgorithm, "concat", "copy", "none"]
"""How a generated key's value is derived: a hash algorithm, ``concat`` (two or more
columns joined with a separator), ``copy`` (one column's value), or ``none``
(a dimension surrogate key already in the data)."""


class GeneratedKey(FrozenBase):
    """A key column the engine derives from input columns.

    One model serves every declaration site: a thread's ``keys.surrogate_key``,
    a dimension's ``surrogate_key``, and the entries of either block's
    ``additional_keys`` map. The site fills what is left unset: ``columns`` defaults to the business
    key, and an ``additional_keys`` entry's ``name`` defaults to its map key.

    Attributes:
        name: Output column name. Required for a surrogate key; an
            ``additional_keys`` entry without one is named by its map key.
        algorithm: Derivation strategy. A hash algorithm hashes the input columns;
            ``crc32`` has a small 32-bit output space with higher collision risk,
            and ``murmur3`` (Spark's ``hash()``) may produce different results
            across Spark major versions — neither is recommended for
            high-cardinality keys. ``concat`` joins two or more columns' values
            with ``separator`` into a string; any NULL input makes the key NULL.
            ``copy`` takes exactly one column and keeps its value, in the type
            the target stores that column as (the source column stays).
            ``none`` (dimension surrogate key only) derives nothing: ``name``
            points at a key column the data already has, and ``columns`` is not allowed.
        columns: Input columns. Defaults to the declaring block's business key.
        separator: The text ``concat`` puts between values. Required for
            ``concat`` and not allowed with any other strategy.
        output: Controls the output type for integer-returning algorithms
            (xxhash64, crc32, murmur3) and for ``copy``. ``native`` keeps the
            algorithm's type, or for ``copy`` the type the target stores the
            column as; ``string`` casts to StringType. Has no practical
            effect on sha*/md5 which already return hex strings.
    """

    name: str | None = Field(
        default=None,
        description=(
            "Output column name. Required for a surrogate key; an additional_keys entry "
            "without one is named by its map key."
        ),
    )
    algorithm: KeyStrategy = Field(
        default="sha256",
        description=(
            "Derivation strategy: a hash algorithm; ``concat`` (two or more columns joined "
            "with ``separator``; any NULL input makes the key NULL); ``copy`` (exactly one "
            "column; its value, in the type the target stores that column as); or ``none`` "
            "(dimension surrogate key only: the key column already exists in the data, "
            "and ``columns`` is not allowed). ``crc32`` has a small 32-bit "
            "output space with higher collision risk. ``murmur3`` "
            "(Spark's ``hash()``) may produce different results across Spark major versions."
        ),
    )
    columns: list[str] | None = Field(
        default=None,
        description="Input columns. Defaults to the declaring block's business key.",
    )
    separator: str | None = Field(
        default=None,
        description=(
            "The text ``concat`` puts between values. Required for ``concat`` and not "
            "allowed with any other strategy."
        ),
    )
    output: Literal["native", "string"] = Field(
        default="native",
        description=(
            "Controls the output type for integer-returning algorithms (xxhash64, crc32, "
            "murmur3) and for ``copy``. ``native`` keeps the algorithm's type, or for ``copy`` "
            "the type the target stores the column as; ``string`` casts to StringType."
        ),
    )

    @property
    def output_column(self) -> str:
        """The output column name, as filled in by the declaring block.

        Raises:
            PydanticCustomError: ``C101`` if the key was built outside a declaring
                block and has no name.
        """
        if self.name is None:
            raise rule_error("C101", "generated key has no name")
        return self.name

    @property
    def input_columns(self) -> list[str]:
        """The input columns, as filled in by the declaring block (empty when unset)."""
        return list(self.columns or [])


def fill_generated_key(
    entry: Any,
    *,
    name: str | None = None,
    business_key: Any = None,
) -> Any:
    """Fill a generated key's unset ``name`` and ``columns`` before validation.

    Works on raw mappings and built :class:`GeneratedKey` instances alike; anything
    else passes through for the field validator to reject.

    Args:
        entry: The declared key, raw or built.
        name: Default output name (an ``additional_keys`` map key).
        business_key: The declaring block's business key, the default columns.

    Returns:
        The entry with its defaults filled.
    """
    fills: dict[str, Any] = {}
    current = entry.model_dump() if isinstance(entry, GeneratedKey) else entry
    if not isinstance(current, dict):
        return entry
    if name is not None and current.get("name") is None:
        fills["name"] = name
    derives = current.get("algorithm") != "none"  # a none key reads no columns
    if (
        derives
        and current.get("columns") is None
        and isinstance(business_key, list)
        and business_key
    ):
        fills["columns"] = list(business_key)
    if not fills:
        return entry
    if isinstance(entry, GeneratedKey):
        return entry.model_copy(update=fills)
    return {**entry, **fills}


def fill_key_block(data: Any) -> Any:
    """Fill the generated keys of a raw key block (thread ``keys`` or ``dimension``).

    The surrogate key and every ``additional_keys`` entry get their columns from
    the block's business key when unset; entries get their map key as name.

    Args:
        data: The block before validation.

    Returns:
        The block with its generated keys filled; non-mappings pass through.
    """
    if not isinstance(data, dict):
        return data
    business_key = data.get("business_key")
    filled = dict(data)
    if data.get("surrogate_key") is not None:
        filled["surrogate_key"] = fill_generated_key(
            data["surrogate_key"], business_key=business_key
        )
    additional = data.get("additional_keys")
    if isinstance(additional, dict):
        filled["additional_keys"] = {
            key: fill_generated_key(entry, name=str(key), business_key=business_key)
            for key, entry in additional.items()
        }
    return filled


def check_generated_key(key: GeneratedKey, path: str, *, allow_none: bool = False) -> None:
    """Raise the coded error for a generated key its declaring block left incomplete.

    Args:
        key: The filled key.
        path: Where the key is declared, for the message (e.g. ``surrogate_key``).
        allow_none: Whether this site may declare ``algorithm: none`` (only a
            dimension's surrogate key may).

    Raises:
        PydanticCustomError: ``C101`` without a name, ``C447`` for ``none``
            where it isn't allowed, ``C404`` for ``columns`` on a ``none`` key,
            ``C404`` for ``separator`` off ``concat``, ``C403`` without inputs
            or for ``concat`` without ``separator``, ``C401`` for an empty
            ``columns`` list, ``C446`` for a column count its strategy can't take.
    """
    if key.name is None:
        raise rule_error("C101", f"{path}.name is required")
    if key.separator is not None and key.algorithm != "concat":
        raise rule_error(
            "C404",
            f"{path} sets separator, which only algorithm concat uses",
            hint="remove separator, or use algorithm: concat",
        )
    if key.algorithm == "none":
        if not allow_none:
            raise rule_error(
                "C447",
                f"{path} uses algorithm none, which only a dimension surrogate_key can use",
                hint="omit the entry instead; a key column the data already has needs no "
                "declaration here",
            )
        if key.columns is not None:
            raise rule_error(
                "C404",
                f"{path} uses algorithm none, which derives nothing and takes no columns",
                hint="remove columns; name is the existing key column",
            )
        return
    if key.columns is None:
        raise rule_error(
            "C403",
            f"{path} has no columns and its block declares no business_key",
            hint="set columns on the key or declare business_key",
        )
    if not key.columns:
        raise rule_error("C401", f"{path}.columns must contain at least one column")
    if key.algorithm == "concat":
        if len(key.columns) < 2:
            raise rule_error(
                "C446",
                f"{path} uses concat, which takes at least two columns; got {len(key.columns)}",
                hint="list the columns to join, or use copy for a single column",
            )
        if key.separator is None:
            raise rule_error(
                "C403",
                f"{path} uses concat but sets no separator",
                hint='declare the text to put between values, for example separator: "-"',
            )
    if key.algorithm == "copy" and len(key.columns) != 1:
        raise rule_error(
            "C446",
            f"{path} uses copy, which takes exactly one column; got {len(key.columns)}",
            hint="name the one column to copy, or choose a hash algorithm",
        )


def check_output_names(outputs: list[tuple[str, str]]) -> None:
    """Raise ``C442`` when two generated columns share an output name.

    Args:
        outputs: ``(declaration path, output column)`` pairs for every column the
            block generates — surrogate key, additional keys, change-detection hashes.

    Raises:
        PydanticCustomError: ``C442`` naming both declarations.
    """
    seen: dict[str, str] = {}
    for path, column in outputs:
        if column in seen:
            raise rule_error(
                "C442",
                f"{path} and {seen[column]} both generate column '{column}'",
                hint="give each generated key and hash its own output name",
            )
        seen[column] = path


_NON_HASH_STRATEGIES = ("concat", "copy", "none")


def generated_key_strategies(
    surrogate_key: GeneratedKey | None, additional_keys: dict[str, GeneratedKey] | None
) -> dict[str, str]:
    """Each generated key column of a block, mapped to its derivation strategy.

    Args:
        surrogate_key: The block's surrogate key, if any.
        additional_keys: The block's additional keys, if any.

    Returns:
        Output column → strategy, surrogate key first, then additional keys in order.
    """
    keys = [surrogate_key] if surrogate_key is not None else []
    keys.extend((additional_keys or {}).values())
    return {key.output_column: key.algorithm for key in keys}


def hashes_any(keys: dict[str, str]) -> bool:
    """Whether any of the strategies a block maps its key columns to is a hash."""
    return any(strategy not in _NON_HASH_STRATEGIES for strategy in keys.values())


class ChangeDetectionConfig(FrozenBase):
    """Configuration for change detection hash generation.

    Attributes:
        name: Output column name for the generated hash.
        columns: Columns to include in the change detection hash.
        algorithm: Hash algorithm to use. ``crc32`` has a small 32-bit output
            space with higher collision risk. ``murmur3`` (Spark's ``hash()``)
            may produce different results across Spark major versions. Neither
            is recommended for high-cardinality change detection use cases.
        output: Controls the output type for integer-returning algorithms
            (xxhash64, crc32, murmur3). ``native`` preserves the algorithm's
            return type; ``string`` casts to StringType. Has no practical
            effect on sha*/md5 which already return hex strings.
    """

    name: str = Field(description="Output column name for the generated hash.")
    columns: list[str] = Field(description="Columns to include in the change detection hash.")
    algorithm: HashAlgorithm = Field(
        default="md5",
        description=(
            "Hash algorithm to use. ``crc32`` has a small 32-bit output space with higher "
            "collision risk. ``murmur3`` (Spark's ``hash()``) may produce different results "
            "across Spark major versions."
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


class KeyConfig(FrozenBase):
    """Key management configuration for a thread."""

    business_key: list[str] | None = Field(
        default=None,
        description="One or more source columns that form the natural key for the thread.",
    )
    surrogate_key: GeneratedKey | None = Field(
        default=None,
        description=(
            "Surrogate key generation configuration. ``columns`` defaults to ``business_key``."
        ),
    )
    change_detection: ChangeDetectionConfig | None = Field(
        default=None,
        description="Change detection hash generation configuration.",
    )
    hash_encoding: HashEncoding = Field(
        default="canonical",
        description=(
            "How hash inputs are encoded. ``canonical`` (default) never gives two different "
            "tuples of values the same hash input; ``legacy`` keeps the 1.x encoding and its "
            "stored key values, for tables written by 1.x."
        ),
    )
    additional_keys: dict[str, GeneratedKey] | None = Field(
        default=None,
        description=(
            "Named map of additional generated keys, such as fact foreign-key hashes. An "
            "entry's output column is its ``name``, else its map key; ``columns`` defaults "
            "to ``business_key``."
        ),
    )

    def key_strategies(self) -> dict[str, str]:
        """Each generated key column (surrogate and additional), mapped to its strategy."""
        return generated_key_strategies(self.surrogate_key, self.additional_keys)

    def computes_hashes(self) -> bool:
        """Whether the block computes any hash, so ``hash_encoding`` applies to it."""
        return self.change_detection is not None or hashes_any(self.key_strategies())

    @model_validator(mode="before")
    @classmethod
    def _fill_generated_keys(cls, data: Any) -> Any:
        """Default key names to their map keys and key columns to the business key."""
        return fill_key_block(data)

    @model_validator(mode="after")
    def _check_generated_keys(self) -> "KeyConfig":
        """Reject incomplete generated keys and output names used twice."""
        outputs: list[tuple[str, str]] = []
        if self.surrogate_key is not None:
            check_generated_key(self.surrogate_key, "surrogate_key")
            outputs.append(("surrogate_key", self.surrogate_key.output_column))
        if self.change_detection is not None:
            outputs.append(("change_detection", self.change_detection.name))
        for key, entry in (self.additional_keys or {}).items():
            check_generated_key(entry, f"additional_keys.{key}")
            outputs.append((f"additional_keys.{key}", entry.output_column))
        check_output_names(outputs)
        return self
