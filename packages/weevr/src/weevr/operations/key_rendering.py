"""How key values are rendered as text before a key or change-detection hash.

The text must depend only on the value, never on session settings, since stored keys
outlive the session that wrote them. Spark's own cast to string does not hold to that:
it follows the session time zone for timestamps, and with ANSI mode off it writes small
decimals in scientific notation. ``render_canonical`` is the canonical encoding's
rendering; ``render_legacy`` reproduces the text 1.x hashed, in any session.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    CharType,
    DecimalType,
    MapType,
    StringType,
    StructType,
    TimestampType,
    VarcharType,
)


def render_legacy(df: DataFrame, column: str) -> Column:
    """Render one column's values as 1.x did: ``cast(string)``, with ANSI mode off.

    1.x ran on Spark 3.5, whose sessions default to ANSI mode off. A decimal cast to
    string then follows Java's ``BigDecimal.toString``, which switches to scientific
    notation for small values (``-1E-10``, ``0E-10``); with ANSI on, Spark 4 casts to
    plain text instead. Decimals are therefore rendered explicitly, so legacy keys keep
    the values 1.x stored whatever the session's ANSI mode. Other types cast the same
    way in both modes.
    """
    data_type = df.schema[column].dataType
    if isinstance(data_type, DecimalType) and data_type.scale > 0:
        return _java_decimal_text(F.col(column), data_type.scale)
    return F.col(column).cast("string")


def _plain_decimal_text(value: Column, scale: int) -> Column:
    """A decimal's exact value in plain notation, with all ``scale`` fractional digits."""
    return F.regexp_replace(F.format_number(value, scale), ",", "")


def _java_decimal_text(value: Column, scale: int) -> Column:
    """``BigDecimal.toString`` of a decimal with a positive ``scale``.

    Java writes the plain form unless the adjusted exponent (the unscaled value's
    digit count, minus one, minus the scale) is below -6; then it writes the
    unscaled digits with a point after the first one and ``E<exponent>``.
    """
    plain = _plain_decimal_text(value, scale)
    unscaled = F.regexp_replace(F.regexp_replace(plain, r"[-.]", ""), r"^0+", "")
    digits = F.when(unscaled == "", F.lit("0")).otherwise(unscaled)
    exponent = F.length(digits) - 1 - scale
    sign = F.when(F.substring(plain, 1, 1) == "-", F.lit("-")).otherwise(F.lit(""))
    rest = digits.substr(F.lit(2), F.length(digits))
    mantissa = F.when(
        F.length(digits) > 1, F.concat(digits.substr(1, 1), F.lit("."), rest)
    ).otherwise(digits)
    scientific = F.concat(sign, mantissa, F.lit("E"), exponent.cast("string"))
    return (
        F.when(value.isNull(), F.lit(None).cast("string"))
        .when(exponent < -6, scientific)
        .otherwise(plain)
    )


def render_canonical(df: DataFrame, column: str) -> Column:
    """Render one column's values as the text the canonical encoding segments.

    The text depends only on the value, never on session settings (time zone,
    ANSI mode):

    - strings as they are;
    - timestamps (with local time zone) as microseconds since the epoch, so the
      session time zone can't change them;
    - decimals as their plain value with trailing fractional zeros removed, so
      a change of declared scale keeps the key and ANSI mode can't switch the
      text to scientific notation;
    - binary as upper-case hex, since decoding bytes as text maps invalid
      sequences to one replacement character;
    - arrays, maps and structs as JSON;
    - everything else (integers, booleans, dates, ``timestamp_ntz``, floats)
      cast to string, which no session setting affects.
    """
    value = F.col(column)
    data_type = df.schema[column].dataType
    if isinstance(data_type, StringType | CharType | VarcharType):
        return value.cast("string")
    if isinstance(data_type, TimestampType):
        return F.unix_micros(value).cast("string")
    if isinstance(data_type, DecimalType):
        # format_number at the column's own scale is exact and always plain;
        # cast(string) switches to scientific notation (``-1E-10``, ``0E-10``)
        # when ANSI mode is off, which a session can flip.
        text = _plain_decimal_text(value, data_type.scale)
        text = F.regexp_replace(text, r"(\.[0-9]*[1-9])0+$", "$1")
        return F.regexp_replace(text, r"\.0+$", "")
    if isinstance(data_type, BinaryType):
        return F.hex(value)
    if isinstance(data_type, ArrayType | MapType | StructType):
        return F.to_json(value)
    return value.cast("string")
