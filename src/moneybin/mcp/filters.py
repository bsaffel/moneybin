"""AI tool parameters for the filters in ``moneybin.protocol.filters``."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Annotated

from pydantic import BeforeValidator, Field, StrictBool

from moneybin.protocol import filters


def _decimal_from_json_number(value: object) -> Decimal:
    """Convert only real JSON numbers to an exact finite Decimal."""
    if isinstance(value, Decimal):
        parsed = value
    elif isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("amount filters must be JSON numbers")
    else:
        parsed = Decimal(str(value))
    if not parsed.is_finite():
        raise ValueError("amount filters must be finite")
    return parsed


_JSONDecimal = Annotated[
    Decimal,
    BeforeValidator(
        _decimal_from_json_number,
        json_schema_input_type=int | float,
    ),
]

AccountFilter = Annotated[str | None, Field(description=filters.ACCOUNT.help)]
AccountsFilter = Annotated[list[str] | None, Field(description=filters.ACCOUNT.help)]
SecurityFilter = Annotated[str | None, Field(description=filters.SECURITY.help)]
StartFilter = Annotated[date | None, Field(description=filters.START.help)]
EndFilter = Annotated[date | None, Field(description=filters.END.help)]
MinAmountFilter = Annotated[
    _JSONDecimal | None, Field(description=filters.MIN_AMOUNT.help)
]
MaxAmountFilter = Annotated[
    _JSONDecimal | None, Field(description=filters.MAX_AMOUNT.help)
]
# No description: twelve tools carry it, and the name and minimum already say it.
LimitFilter = Annotated[int, Field(strict=True, ge=1)]
IncludeArchivedFilter = Annotated[
    StrictBool, Field(description=filters.INCLUDE_ARCHIVED.help)
]
