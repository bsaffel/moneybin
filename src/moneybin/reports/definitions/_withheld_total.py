"""Say why `core:net_worth` returned no total, and what is known without it."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from typing import Annotated, Any, cast

from moneybin.database import Database
from moneybin.errors import NextStep
from moneybin.privacy.metadata import (
    classified_next_step,
    classified_value,
    encoded_value,
    formatted_text,
    mapping_value,
    public_literal,
)
from moneybin.privacy.payloads.withheld_total import (
    KnownSubtotal,
    WithheldAccount,
    WithheldTotal,
    WithheldTotalCause,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import WithheldTotalNote
from moneybin.tables import REPORTS_NET_WORTH_ACCOUNTS


def explain_withheld_net_worth(
    db: Database,
    records: Sequence[Mapping[str, Any]],
    read_gate: Callable[[Database, str], None] | None,
) -> WithheldTotalNote | None:
    """Explain the latest returned row with no `net_worth`; None when all have one."""
    blank_dates = [row["balance_date"] for row in records if row["net_worth"] is None]
    if not blank_dates:
        return None
    on = max(blank_dates)
    sql = f"""
        SELECT account_id, account_name, currency_code, home_currency_code,
               rate_source, account_balance
        FROM {REPORTS_NET_WORTH_ACCOUNTS.full_name}
        WHERE balance_date = ?
        ORDER BY account_name, account_id
    """  # noqa: S608  # TableRef interpolation, static column list
    if read_gate is not None:
        read_gate(db, sql)
    rows = db.execute(sql, [on]).fetchall()

    home = next((row[3] for row in rows), None)
    without_balance: list[WithheldAccount] = []
    without_currency: list[WithheldAccount] = []
    unpriced: set[str] = set()
    known: dict[str, list[Decimal]] = {}
    missing: dict[str, int] = {}
    for account_id, name, currency, _, rate_source, balance in rows:
        account = WithheldAccount(account_id=account_id, account_name=name)
        if balance is None:
            without_balance.append(account)
        if currency is None:
            without_currency.append(account)
            continue
        if home is not None and rate_source is None:
            unpriced.add(currency)
        if balance is None:
            missing[currency] = missing.get(currency, 0) + 1
        else:
            known.setdefault(currency, []).append(balance)

    present: tuple[tuple[WithheldTotalCause, bool], ...] = (
        ("missing_balance", bool(without_balance)),
        ("unknown_currency", bool(without_currency)),
        ("home_currency_unset", home is None),
        ("missing_rate", bool(unpriced)),
    )
    withheld = WithheldTotal(
        balance_date=on,
        dates_without_total=len(blank_dates),
        causes=tuple(cause for cause, holds in present if holds),
        accounts_without_balance=tuple(without_balance),
        accounts_without_currency=tuple(without_currency),
        currencies_without_rate=tuple(sorted(unpriced)),
        known_subtotals=tuple(
            KnownSubtotal(
                currency_code=currency,
                known_balance=sum(known[currency], Decimal(0)),
                account_count=len(known[currency]),
                missing_account_count=missing.get(currency, 0),
            )
            for currency in sorted(known)
        ),
    )
    # Only what the sentence states: it reaches the durable log, so no date,
    # amount, or account name may enter it.
    count = Annotated[int, DataClass.AGGREGATE]
    code = Annotated[str, DataClass.CURRENCY]
    source = mapping_value({
        "blank": classified_value(len(blank_dates), contract_type=count),
        "shown": classified_value(len(records), contract_type=count),
        "no_balance": classified_value(len(without_balance), contract_type=count),
        "no_currency": classified_value(len(without_currency), contract_type=count),
        "home": classified_value(
            home, contract_type=Annotated[str | None, DataClass.CURRENCY]
        ),
        "unpriced": classified_value(sorted(unpriced), contract_type=list[code]),
    })
    text = _reason(cast(dict[str, Any], source.value))
    return WithheldTotalNote(
        withheld=withheld,
        reason=text,
        reason_disclosure=encoded_value(
            text, source, lambda value: _reason(cast(dict[str, Any], value))
        ),
        actions=_next_steps(
            db,
            withheld,
            home=home,
            # A home currency chosen now still needs the other currencies' rates.
            rates_follow=home is None and len(known.keys() | missing.keys()) > 1,
        ),
    )


def _reason(facts: Mapping[str, Any]) -> str:
    """One sentence naming every cause."""

    def accounts(count: int) -> str:
        return "1 account has" if count == 1 else f"{count} accounts have"

    causes: list[str] = []
    if facts["no_balance"]:
        causes.append(f"{accounts(facts['no_balance'])} no recorded balance")
    if facts["no_currency"]:
        causes.append(f"{accounts(facts['no_currency'])} no known currency")
    if facts["home"] is None:
        causes.append("no home currency is set")
    if facts["unpriced"]:
        causes.append(
            f"no exchange rate into {facts['home']} for {', '.join(facts['unpriced'])}"
        )
    listed = ", and ".join(causes)
    if facts["shown"] == 1:
        return f"No complete net worth total: {listed}"
    scope = f"{facts['blank']:,} of {facts['shown']:,} dates shown"
    if facts["blank"] == 1:
        return f"No complete net worth total for {scope}: {listed}"
    return f"No complete net worth total for {scope}. On the latest of them, {listed}"


def _next_steps(
    db: Database, withheld: WithheldTotal, *, home: str | None, rates_follow: bool
) -> tuple[NextStep, ...]:
    """The command that settles each cause, then the refresh some of them need."""
    steps: list[NextStep] = []
    fetchable = rates_follow
    if withheld.accounts_without_balance:
        steps.append(
            classified_next_step(
                reason=public_literal("each account that has no recorded balance"),
                cli=(
                    "accounts",
                    "balance",
                    "assert",
                    "<ACCOUNT>",
                    "<YYYY-MM-DD>",
                    "<AMOUNT>",
                ),
                mcp=public_literal(
                    "accounts_balance_assert(account='<ACCOUNT>', "
                    "as_of='<YYYY-MM-DD>', amount=<AMOUNT>)"
                ),
            )
        )
    if withheld.accounts_without_currency:
        steps.append(
            classified_next_step(
                reason=public_literal("each account that has no known currency"),
                cli=("accounts", "set", "<ACCOUNT>", "--currency", "<CODE>"),
                mcp=public_literal(
                    "accounts_set(account='<ACCOUNT>', currency_code='<CODE>')"
                ),
            )
        )
    if home is None:
        # Deferred: `execute` pulls sqlglot into the CLI's cold start.
        from moneybin.reports._framework.execute import HOME_CURRENCY_HINT

        steps.append(HOME_CURRENCY_HINT)
    elif withheld.currencies_without_rate:
        from moneybin.services.currency_service import build_cache_only_currency_service

        service = build_cache_only_currency_service(db)
        currency = Annotated[str, DataClass.CURRENCY]
        for code in withheld.currencies_without_rate:
            if not service.unsupported(code, home):
                fetchable = True
                continue
            pair = {
                "base": classified_value(code, contract_type=currency),
                "quote": classified_value(home, contract_type=currency),
            }
            steps.append(
                classified_next_step(
                    reason=formatted_text(
                        "the {base} to {quote} rate, which the rate provider does "
                        "not publish",
                        **pair,
                    ),
                    cli=("fx", "set", code, home, "<YYYY-MM-DD>", "<RATE>"),
                    mcp=formatted_text(
                        "moneybin fx set {base} {quote} <YYYY-MM-DD> <RATE>", **pair
                    ),
                )
            )
    # A recorded rate is read directly; a balance or an account currency is not.
    rebuild = bool(
        withheld.accounts_without_balance or withheld.accounts_without_currency
    )
    if rebuild or fetchable:
        steps.append(
            classified_next_step(
                reason=(
                    public_literal("the total to include what you recorded")
                    if rebuild
                    else public_literal("the missing exchange rates")
                ),
                cli=("refresh",),
                mcp=public_literal("refresh_run()"),
            )
        )
    return tuple(steps)
