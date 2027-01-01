"""Terminal options for the filters in ``moneybin.protocol.filters``.

Declare a list's filter with one of these, and read it with the parsers below.
"""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

import typer

from moneybin.cli.utils import (
    parse_cli_date,
    parse_cli_decimal,
    parse_cli_timestamp,
)
from moneybin.protocol import filters
from moneybin.protocol.filters import SharedFilter


def _option(
    shared: SharedFilter,
    default: object = None,
    *aliases: str,
    detail: str = "",
    **settings: Any,
) -> Any:
    return typer.Option(
        default,
        shared.option,
        *aliases,
        help=f"{shared.help}{detail}",
        **settings,
    )


account_option: str | None = _option(filters.ACCOUNT)
required_account_option: str = _option(filters.ACCOUNT, ...)
accounts_option: list[str] = _option(filters.ACCOUNT, [], detail=" (repeatable)")

security_option: str | None = _option(filters.SECURITY)
securities_option: list[str] = _option(filters.SECURITY, [], detail=" (repeatable)")

from_option: str | None = _option(filters.START)
to_option: str | None = _option(filters.END)
required_from_option: str = _option(filters.START, ...)
required_to_option: str = _option(filters.END, ...)
from_time_option: str | None = _option(filters.START, detail=", or an ISO timestamp")
to_time_option: str | None = _option(filters.END, detail=", or an ISO timestamp")

min_amount_option: str | None = _option(filters.MIN_AMOUNT)
max_amount_option: str | None = _option(filters.MAX_AMOUNT)

include_archived_option: bool = _option(filters.INCLUDE_ARCHIVED, False)


def limit_option(
    default: int | None, *, min: int = 1, max: int | None = None, detail: str = ""
) -> Any:
    """Declare ``--limit``/``-n`` with this list's default and bounds."""
    return _option(filters.LIMIT, default, "-n", detail=detail, min=min, max=max)


def parse_date_range(
    date_from: str | None, date_to: str | None, *, cli_actor: str | None = None
) -> tuple[date | None, date | None]:
    """Parse ``--from`` and ``--to`` as calendar dates."""

    def parse(value: str | None, shared: SharedFilter) -> date | None:
        if value is None:
            return None
        return parse_cli_date(value, shared.option, cli_actor=cli_actor)

    return parse(date_from, filters.START), parse(date_to, filters.END)


def parse_time_range(
    time_from: str | None, time_to: str | None
) -> tuple[str | None, str | None]:
    """Parse ``--from`` and ``--to`` as ISO timestamps.

    A bare ``--to`` date covers that whole day, as it does for a date filter.
    """
    start = end = None
    if time_from is not None:
        start = parse_cli_timestamp(time_from, filters.START.option).isoformat()
    if time_to is not None:
        parsed = parse_cli_timestamp(time_to, filters.END.option)
        if _is_bare_date(time_to):
            parsed = datetime.combine(parsed.date(), time.max)
        end = parsed.isoformat()
    return start, end


def _is_bare_date(value: str) -> bool:
    """Whether an already valid ISO value names a day and no time."""
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def parse_amount_range(
    min_amount: str | None, max_amount: str | None, *, cli_actor: str | None = None
) -> tuple[Decimal | None, Decimal | None]:
    """Parse ``--min-amount`` and ``--max-amount`` as exact decimals."""

    def parse(value: str | None, shared: SharedFilter) -> Decimal | None:
        if value is None:
            return None
        return parse_cli_decimal(value, shared.option, cli_actor=cli_actor)

    return parse(min_amount, filters.MIN_AMOUNT), parse(max_amount, filters.MAX_AMOUNT)
