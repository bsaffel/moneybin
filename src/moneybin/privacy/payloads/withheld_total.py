"""Why a report returned no complete total, and what it does know."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set

type WithheldTotalCause = Literal[
    "missing_balance",
    "unknown_currency",
    "home_currency_unset",
    "missing_rate",
]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class WithheldAccount:
    """One account that keeps the total from being complete."""

    account_id: Annotated[str, DataClass.RECORD_ID]
    account_name: Annotated[str, DataClass.USER_NOTE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class KnownSubtotal:
    """The known balances in one currency. Never the total."""

    currency_code: Annotated[str, DataClass.CURRENCY]
    known_balance: Annotated[Decimal, DataClass.BALANCE]
    account_count: Annotated[int, DataClass.AGGREGATE]
    missing_account_count: Annotated[int, DataClass.AGGREGATE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class WithheldTotal:
    """What blanks the latest returned date that has no total."""

    balance_date: Annotated[date, DataClass.TXN_DATE]
    dates_without_total: Annotated[int, DataClass.AGGREGATE]
    causes: tuple[Annotated[WithheldTotalCause, DataClass.TXN_TYPE], ...]
    accounts_without_balance: tuple[WithheldAccount, ...]
    accounts_without_currency: tuple[WithheldAccount, ...]
    currencies_without_rate: tuple[Annotated[str, DataClass.CURRENCY], ...]
    known_subtotals: tuple[KnownSubtotal, ...]
