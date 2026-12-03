"""The hot numeric validator keeps its exact original precision/error contract."""

from decimal import Decimal, localcontext

import pytest

from v2_core.quant_indicators import decimal


def original(value):
    if type(value) not in (str, int, Decimal):
        raise ValueError("QUANT_DECIMAL_REQUIRED")
    if isinstance(value, str) and len(value) > 128:
        raise ValueError("QUANT_DECIMAL_RANGE")
    try:
        result = Decimal(value)
    except Exception as exc:
        raise ValueError("QUANT_DECIMAL_INVALID") from exc
    if (
        not result.is_finite()
        or abs(result) > Decimal("1e20")
        or abs(result.as_tuple().exponent) > 200
        or len(result.as_tuple().digits) > 128
    ):
        raise ValueError("QUANT_DECIMAL_RANGE")
    return result


def outcome(fn, value):
    try:
        return ("VALUE", fn(value).as_tuple())
    except (ValueError, ArithmeticError, TypeError) as exc:
        return (type(exc).__name__, str(exc))


@pytest.mark.parametrize("precision", [6, 28, 60])
@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        1.0,
        [],
        {},
        "",
        "abc",
        "NaN",
        "sNaN",
        "Infinity",
        "-Infinity",
        "0",
        "-0",
        "1e-201",
        "1e-200",
        "1e-18",
        "1e20",
        "-1e20",
        "1.00000000000000000000001e20",
        "999999999999999999999",
        0,
        -42,
        Decimal("1.234567890123456789012345678901234567890123456789"),
        "0." + "1" * 126,
        "0." + "1" * 127,
        Decimal("0." + "1" * 128),
        Decimal("0." + "1" * 129),
    ],
)
def test_exact_original_value_and_failure_contract(value, precision):
    with localcontext() as ctx:
        ctx.prec = precision
        assert outcome(decimal, value) == outcome(original, value)
