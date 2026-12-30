"""The variant_extract step: typed columns from JSON text or a variant."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from weevr.delta import quote_identifier
from weevr.model.pipeline import VariantExtractParams, VariantField
from weevr.operations.mixed_types import types_of
from weevr.operations.pipeline.nested import StepPlace, input_field, require_new_names
from weevr.operations.safe_cast import CastChecks

_DOCUMENT = "__weevr_document"
"""The parsed document's column while a step works, so the text is parsed once."""


def apply_variant_extract(
    df: DataFrame, params: VariantExtractParams, place: StepPlace, checks: CastChecks | None = None
) -> DataFrame:
    """Add typed columns read from a document, alike with ANSI mode on or off.

    A path the document doesn't have, and a JSON null, give null. Text that
    isn't valid JSON, and a value that doesn't fit its type, fail the query
    that reads the column, or give null with ``on_error: set_null``.

    Args:
        df: Input DataFrame.
        params: Extraction parameters.
        place: The step, for its errors.
        checks: The thread's casts, to trace a Spark error to the field behind it.

    Returns:
        ``df`` with the fields added last, then ``keep``.

    Raises:
        ExecutionError: With ``E140`` when the column holds neither text nor
            variants, ``E141`` when another column has a new column's name.
    """
    checks = checks if checks is not None else CastChecks()
    source = input_field(df, params.column)
    is_text = isinstance(source.dataType, T.StringType | T.NullType)
    if not is_text and not isinstance(source.dataType, T.VariantType):
        hint = "variant_extract takes JSON text or a variant."
        if isinstance(source.dataType, T.StructType):
            hint += " Use a flatten step to take fields out of a struct."
        raise place.error(
            "E140",
            f"column '{params.column}' is {source.dataType.simpleString()}, not text or a variant",
            [params.column],
            hint=hint,
        )
    require_new_names(place, [*params.fields, *([params.keep] if params.keep else [])], df.columns)

    text = F.col(quote_identifier(source.name))
    document = F.col(_DOCUMENT)
    parsed = df.withColumn(
        _DOCUMENT, F.try_parse_json(text.try_cast("string")) if is_text else text
    )
    checked = parsed
    if is_text and params.on_error == "abort":
        unreadable = text.isNotNull() & document.isNull()
        checked = parsed.withColumn(
            _DOCUMENT,
            checks.extracted(
                parsed,
                document,
                unreadable,
                source.name,
                mark=f"document '{source.name}'",
                problem=f"of column '{source.name}' can't be read as JSON",
                step=place.index,
                scope=place.scope,
            ),
        )
    added: dict[str, Column] = {}
    for name, field in params.fields.items():
        value = F.try_variant_get(document, field.path, field.type)
        if (field.on_error or params.on_error) == "abort":
            value = checks.extracted(
                # Rows are counted where an unreadable document is only a null.
                parsed,
                value,
                unfit(parsed, document, field),
                name,
                mark=f"field '{name}'",
                problem=f"at {field.path} for field '{name}' don't fit {field.type}",
                step=place.index,
                scope=place.scope,
            )
        added[name] = value
    if params.keep:
        added[params.keep] = document
    return checked.withColumns(added).drop(_DOCUMENT)


def unfit(df: DataFrame, document: Column, field: VariantField) -> Column:
    """Whether a document has a value at the field's path that its type can't hold. Never null.

    Args:
        df: The frame the document is read from.
        document: The parsed document.
        field: The field.
    """
    got = F.try_variant_get(document, field.path, field.type)
    (kind,) = types_of(df, got)
    return _lost(F.try_variant_get(document, field.path, "variant"), got, kind)


def _lost(raw: Column, got: Column, kind: T.DataType) -> Column:
    """Whether ``raw`` holds a value that ``got`` lacks, itself or anywhere inside it.

    Spark nulls a bad value inside an array, a map or a struct and keeps the
    rest, so each level is taken apart and compared.
    """
    lost = raw.isNotNull() & ~F.is_variant_null(raw) & got.isNull()
    if isinstance(kind, T.ArrayType):
        items = F.try_variant_get(raw, "$", "array<variant>")
        pairs = F.zip_with(items, got, lambda a, b: _lost(a, b, kind.elementType))
        return lost | F.coalesce(F.exists(pairs, lambda bad: bad), F.lit(False))
    if isinstance(kind, T.MapType):
        entries = F.map_entries(F.try_variant_get(raw, "$", "map<string,variant>"))
        return lost | F.coalesce(
            F.exists(
                entries,
                lambda entry: _lost(
                    entry.getField("value"),
                    F.try_element_at(got, entry.getField("key")),
                    kind.valueType,
                ),
            ),
            F.lit(False),
        )
    if isinstance(kind, T.StructType):
        names = ",".join(f"{quote_identifier(field.name)}:variant" for field in kind)
        inner = F.try_variant_get(raw, "$", f"struct<{names}>")
        for field in kind:
            bad = _lost(inner.getField(field.name), got.getField(field.name), field.dataType)
            lost = lost | F.coalesce(bad, F.lit(False))
    return lost
