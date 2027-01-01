"""How key values are rendered as text before a key or change-detection hash.

The text must depend only on the value, never on session settings, since stored keys
outlive the session that wrote them. Spark's own cast to string does not hold to that:
it follows the session time zone for timestamps, and with ANSI mode off it writes small
decimals in scientific notation. ``render_canonical`` is the canonical encoding's
rendering; ``render_legacy`` reproduces the text 1.x hashed, in any session.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    CharType,
    DataType,
    DecimalType,
    MapType,
    StringType,
    StructType,
    TimestampType,
    VarcharType,
)

_PLAIN_CAST_SCALE = 6
"""The most decimal places with which a decimal's cast to string is always plain text.

Scientific notation starts below 0.000001. ``format_number`` writes plain text at any scale,
but Fabric's native engine can't run it and leaves most of the query to Spark.
"""


def render_legacy(value: Column, data_type: DataType) -> Column:
    """Render a column's values as 1.x did: ``cast(string)``, with ANSI mode off.

    1.x ran on Spark 3.5, whose sessions default to ANSI mode off. A decimal cast to
    string then follows Java's ``BigDecimal.toString``, which switches to scientific
    notation for small values (``-1E-10``, ``0E-10``); with ANSI on, Spark 4 casts to
    plain text instead. Decimals with enough places for that are therefore rendered
    explicitly, so legacy keys keep the values 1.x stored whatever the session's ANSI
    mode. Other types cast the same way in both modes.
    """
    if isinstance(data_type, DecimalType):
        if data_type.scale > _PLAIN_CAST_SCALE:
            return _java_decimal_text(value, data_type.scale)
        return _plain_cast(value, data_type)
    return value.cast("string")


def _plain_decimal_text(value: Column, scale: int) -> Column:
    """A decimal's exact value in plain notation, with all ``scale`` fractional digits."""
    return F.regexp_replace(F.format_number(value, scale), ",", "")


def _plain_cast(value: Column, data_type: DecimalType) -> Column:
    """A decimal's text with all its decimal places, for at most ``_PLAIN_CAST_SCALE``.

    The first cast does nothing to a value that has the declared type already. Without
    it, one of another type would be written with its own number of places.
    """
    return value.cast(data_type).cast("string")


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


def render_canonical(value: Column, data_type: DataType) -> Column:
    """Render a column's values as the text the canonical encoding segments.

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
    if isinstance(data_type, StringType | CharType | VarcharType):
        return value.cast("string")
    if isinstance(data_type, TimestampType):
        return F.unix_micros(value).cast("string")
    if isinstance(data_type, DecimalType):
        if data_type.scale == 0:
            return _plain_cast(value, data_type)
        if data_type.scale <= _PLAIN_CAST_SCALE:
            return F.rtrim(F.rtrim(_plain_cast(value, data_type), F.lit("0")), F.lit("."))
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
