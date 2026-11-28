"""The JSON text of a ``Decimal``."""

from decimal import Decimal

# ----------------------- #

FIXED_POINT_EXPONENT = 100
"""The largest exponent, either way, a ``Decimal`` is written out in fixed point for; past
it the fixed-point text would run long (``1E+999999999`` to a billion characters)."""


def decimal_text(value: Decimal) -> str:
    """*value* exactly, in plain notation and without trailing zeros (``5`` for ``5.0000``,
    ``50`` for ``5E+1``, ``0`` for ``-0E-8``), unless its exponent is past
    :data:`FIXED_POINT_EXPONENT`; then, and for a non-finite value, as ``str`` writes it.

    How a forze model writes a ``Decimal`` field in JSON.
    """

    if not value.is_finite():
        return str(value)

    if not value:
        return "0"

    # Strip the trailing zeros by hand: ``normalize()`` rounds to the context's precision.
    sign, digits, exponent = value.as_tuple()
    kept = len(digits)

    while digits[kept - 1] == 0:
        kept -= 1

    stripped = Decimal((sign, digits[:kept], int(exponent) + len(digits) - kept))

    if abs(int(stripped.as_tuple().exponent)) <= FIXED_POINT_EXPONENT:
        return format(stripped, "f")

    return str(stripped)
