"""core:net_worth_currencies / `reports net-worth-currencies` — the currency-grain rung."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from moneybin.database import Database
from moneybin.errors import NextStep
from moneybin.privacy.metadata import classified_next_step, public_literal
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import (
    OutputColumn,
    ReportQuery,
    ReportSemantics,
    report,
)
from moneybin.reports.definitions._shared import (
    net_worth_sync_scope,
    resolve_date_range,
)
from moneybin.tables import REPORTS_NET_WORTH_CURRENCIES

_REPORT_ID = "core:net_worth_currencies"

#: Each headline and the two converted components it must keep equalling.
_TOTALS = (
    ("net_worth", "total_assets", "total_liabilities"),
    ("net_worth_home", "total_assets_home", "total_liabilities_home"),
)


def _recompute_segment_totals(rows: list[dict[str, Any]], _currency: str) -> None:
    """Restate each net worth from its converted components.

    Conversion rounds every money column on its own, so a converted
    `net_worth` can drift a cent from `total_assets + total_liabilities`.
    """
    for row in rows:
        for total, assets_key, liabilities_key in _TOTALS:
            assets = row.get(assets_key)
            liabilities = row.get(liabilities_key)
            if isinstance(assets, Decimal) and isinstance(liabilities, Decimal):
                row[total] = assets + liabilities
            else:
                row[total] = None


@report(
    report_id=_REPORT_ID,
    name="net_worth_currencies",
    view=REPORTS_NET_WORTH_CURRENCIES,
    classes={
        "currency_code": DataClass.CURRENCY,
        "home_currency_code": DataClass.CURRENCY,
        "rate_source": DataClass.TXN_TYPE,
        "balance_date": DataClass.TXN_DATE,
        "rate_published_date": DataClass.TXN_DATE,
        "account_count": DataClass.AGGREGATE,
        "carried_forward_count": DataClass.AGGREGATE,
        "unanchored_account_count": DataClass.AGGREGATE,
        "total_assets": DataClass.BALANCE,
        "total_liabilities": DataClass.BALANCE,
        "net_worth": DataClass.BALANCE,
        "total_assets_home": DataClass.BALANCE,
        "total_liabilities_home": DataClass.BALANCE,
        "net_worth_home": DataClass.BALANCE,
    },
    parameter_classes={"from_date": DataClass.TXN_DATE, "to_date": DataClass.TXN_DATE},
    columns=(
        OutputColumn(
            "currency_code",
            "ISO 4217 currency of this segment; null means unknown.",
            DataClass.CURRENCY,
        ),
        OutputColumn(
            "home_currency_code",
            "The profile's home currency; null until chosen.",
            DataClass.CURRENCY,
        ),
        OutputColumn(
            "rate_source",
            "override, provider, or identity behind the rate that converted "
            "this currency_code to home_currency_code; null when unpriced. "
            "A display_currency conversion's rates appear in the response's "
            "applied_rates instead.",
            DataClass.TXN_TYPE,
        ),
        OutputColumn("balance_date", "Calendar date.", DataClass.TXN_DATE),
        OutputColumn(
            "rate_published_date",
            "Day the currency_code to home_currency_code rate was "
            "published; a display_currency conversion's rates appear in "
            "the response's applied_rates instead.",
            DataClass.TXN_DATE,
        ),
        OutputColumn(
            "account_count",
            "Accounts with a known balance contributing on this date in this currency.",
            DataClass.AGGREGATE,
            numeric=True,
            grouped=True,
        ),
        OutputColumn(
            "carried_forward_count",
            "How many of them are carried forward.",
            DataClass.AGGREGATE,
            numeric=True,
            grouped=True,
        ),
        OutputColumn(
            "unanchored_account_count",
            "Accounts in net worth holding value in this currency with no "
            "balance observation; 0 means none. Every measure on the row is "
            "null while it is above 0.",
            DataClass.AGGREGATE,
            numeric=True,
            grouped=True,
        ),
        OutputColumn(
            "total_assets",
            "Sum of positive balances in currency_code."
            " Null when unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
        ),
        OutputColumn(
            "total_liabilities",
            "Sum of negative balances in currency_code, kept negative."
            " Null when unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
        ),
        OutputColumn(
            "net_worth",
            "This currency's segment in its own unit."
            " Null when unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
        ),
        OutputColumn(
            "total_assets_home",
            "total_assets in the home currency; null when unpriced or "
            "unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
            currency_basis="home",
        ),
        OutputColumn(
            "total_liabilities_home",
            "total_liabilities in the home currency; null when unpriced or "
            "unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
            currency_basis="home",
        ),
        OutputColumn(
            "net_worth_home",
            "This segment in the home currency; null when unpriced or "
            "unanchored_account_count > 0.",
            DataClass.BALANCE,
            money_kind="balance",
            currency_basis="home",
        ),
    ),
    semantics=ReportSemantics(
        unit="currency",
        currency="currency_code",
        sign="assets positive; liabilities negative; net worth is their signed sum",
        kind="position",
        valuation_basis=(
            "daily balance carried forward from the latest observation on or "
            "before balance_date"
        ),
        fx_basis=(
            "each row is one currency on one date, priced from its own "
            "currency_code; *_home columns are already in home_currency_code "
            "and are priced from it; a row that cannot be priced leaves the "
            "whole report segmented per currency_code, never blended"
        ),
        fx_date="balance_date",
        time_basis="one row per currency per day; latest day when no range is given",
        denominator=None,
        comparison_window=None,
        exclusions=(
            "accounts excluded from net worth",
            "archived accounts after their archive date",
            "dates where an account in this currency holds value but has no balance observation (measures are null)",
        ),
        provenance=(
            "reports.net_worth_currencies",
            "core.fct_balances_daily",
            "core.dim_accounts",
            "core.fct_exchange_rates_effective",
        ),
    ),
    default_columns=("currency_code", "balance_date", "net_worth", "net_worth_home"),
    on_converted=_recompute_segment_totals,
)
def net_worth_currencies(
    db: Database,  # contract handle; this runner builds pure SQL
    *,
    from_date: str | None = None,
    to_date: str | None = None,
) -> ReportQuery:
    """Net worth per currency per day: the currency-grain rung of the ladder.

    One row per (currency_code, balance_date), summing every included
    account's balance in that currency, plus the home-currency conversion of
    both totals. Defaults to the latest available day when no range is given.

    Args:
        db: Open read-only database connection.
        from_date: Lower bound (inclusive) as 'YYYY-MM-DD'; leaves the upper
            end open when given alone.
        to_date: Upper bound (inclusive) as 'YYYY-MM-DD'; leaves the lower
            end open when given alone.

    Examples:
        reports(report_id="core:net_worth_currencies")
        reports(report_id="core:net_worth_currencies", parameters={"from_date": "2026-01-01"})
    """
    rng = resolve_date_range(
        from_date, to_date, report_id=_REPORT_ID, view=REPORTS_NET_WORTH_CURRENCIES
    )
    # `rank_in_currency` — each currency's own row sequence, oldest first — is
    # what a row cap consumes: sorting `rank_in_currency`-major guarantees
    # every currency reaches one rank depth before any currency reaches the
    # next, so a cap large enough for one row per currency can never leave a
    # currency with zero rows while another currency still has rows at that
    # depth. This is a guarantee about rank depth, not about dates — two
    # currencies at the same rank can hold different balance_dates if one is
    # observed more often than the other. A plain `balance_date`-major sort
    # has no such guarantee at all: the default (no range given) query never
    # returns more than one date, but an explicit range can, and a cap could
    # then exhaust its budget on one date's currencies before reaching the
    # next date's (test_currency_truncation.py).
    sql = f"""
        WITH ranked AS (
            SELECT currency_code, home_currency_code, rate_source, balance_date,
                   rate_published_date, account_count, carried_forward_count,
                   unanchored_account_count,
                   total_assets, total_liabilities, net_worth, total_assets_home,
                   total_liabilities_home, net_worth_home,
                   ROW_NUMBER() OVER (
                       PARTITION BY currency_code ORDER BY balance_date
                   ) AS rank_in_currency
            FROM {REPORTS_NET_WORTH_CURRENCIES.full_name}
            WHERE 1=1{rng.where_sql}
        )
        SELECT currency_code, home_currency_code, rate_source, balance_date,
               rate_published_date, account_count, carried_forward_count,
               unanchored_account_count,
               total_assets, total_liabilities, net_worth, total_assets_home,
               total_liabilities_home, net_worth_home
        FROM ranked
        ORDER BY rank_in_currency, balance_date, currency_code NULLS LAST
    """  # noqa: S608  # TableRef interpolation, static column list
    actions: list[NextStep] = [
        classified_next_step(
            reason=public_literal("the single home-currency total"),
            cli=("reports", "net-worth"),
            mcp=public_literal("reports(report_id='core:net_worth')"),
        ),
        classified_next_step(
            reason=public_literal("the account-level breakdown"),
            cli=("reports", "net-worth-accounts"),
            mcp=public_literal("reports(report_id='core:net_worth_accounts')"),
        ),
    ]
    return ReportQuery(
        sql,
        rng.params,
        actions=actions,
        period=rng.period,
        sync_scope=net_worth_sync_scope(
            from_date, to_date, view=REPORTS_NET_WORTH_CURRENCIES
        ),
    )
