"""Investments top-level command group.

Owns the investment ledger (``add``, ``list``), positions (``holdings``),
and realized gains (``gains``), and mounts the ``lots`` and ``securities``
sub-groups — thin wrappers over ``InvestmentService`` per THE SPEC
(``docs/specs/investments-data-model.md`` §CLI Interface). Retires the
``accounts investments`` placeholder.

Package layout mirrors the other multi-subgroup CLI nouns (``accounts/``,
``transactions/``, ``system/``): each sub-group is its own module
(``lots.py``, ``securities.py``) with its own ``app``, mounted here — the
established pattern, not a flat single file.

``lots`` and ``securities`` are Typer sub-groups (mirroring the flat
``investments_lots_select`` / ``investments_securities_*`` MCP tool names —
see surface-design.md's CLI-nesting note) rather than the spec's illustrative
bare-noun syntax: every ``typer.Typer()`` group sets ``no_args_is_help=True``
(cli.md), so a noun with 2+ distinct actions is a sub-group with explicit
verbs, not a bare command that also carries a nested one.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date
from decimal import Decimal

import typer

from moneybin.cli.output import (
    OutputFormat,
    applied_rates_note,
    currency_label,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
    share_count,
    wide_option,
)
from moneybin.cli.render import (
    Money,
    build_rows,
    build_summary,
    column_view,
    compose_human_result,
    format_money,
)
from moneybin.cli.utils import (
    get_terminal_policy,
    handle_cli_errors,
    parse_cli_date,
    parse_cli_decimal,
)
from moneybin.database import get_database
from moneybin.privacy.payloads.investments import (
    InvestmentEventsPayload,
    InvestmentGainsPayload,
    InvestmentHoldingsPayload,
    InvestmentRecordPayload,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.investment_service import (
    EventRow,
    HoldingRow,
    InvestmentService,
    RealizedGainRow,
    security_label,
)

from . import lots, matches, prices, securities
from ._reconciliation import with_reconciliation_column

logger = logging.getLogger(__name__)

app = typer.Typer(
    help="Investment ledger, positions, lots, gains, and securities catalog",
    no_args_is_help=True,
)


def _optional_date(value: str | None, flag: str) -> date | None:
    return parse_cli_date(value, flag) if value is not None else None


def _optional_decimal(value: str | None, flag: str) -> Decimal | None:
    return parse_cli_decimal(value, flag) if value is not None else None


# ---------------------------------------------------------------------------
# Ledger: add, list
# ---------------------------------------------------------------------------


@app.command("add")
def investments_add(
    account: str = typer.Option(..., "--account", help="Account name, handle or id"),
    type_: str = typer.Option(
        ...,
        "--type",
        help=(
            "Event type: buy, sell, reinvest, dividend, interest, "
            "capital_gain_distribution, transfer_in, transfer_out, deposit, "
            "withdrawal, split, fee, return_of_capital, other"
        ),
    ),
    date_str: str = typer.Option(..., "--date", help="Trade date YYYY-MM-DD"),
    security: str | None = typer.Option(
        None,
        "--security",
        help="Ticker, CUSIP, ISIN, or catalog name (resolved to a security_id)",
    ),
    quantity: str | None = typer.Option(
        None, "--quantity", help="Signed share/unit quantity"
    ),
    price: str | None = typer.Option(None, "--price", help="Per-unit price"),
    amount: str | None = typer.Option(
        None, "--amount", help="Signed cash amount, including fees"
    ),
    fees: str | None = typer.Option(None, "--fees", help="Transaction fees"),
    subtype: str | None = typer.Option(
        None,
        "--subtype",
        help="Type-specific refinement (e.g. qualified, interest, capital_gain)",
    ),
    acquired: str | None = typer.Option(
        None,
        "--acquired",
        help="Original acquisition date YYYY-MM-DD (transfer_in only)",
    ),
    basis: str | None = typer.Option(
        None, "--basis", help="Supplied cost basis (transfer_in only)"
    ),
    currency: str | None = typer.Option(
        None,
        "--currency",
        help="ISO-4217 currency code; defaults to the account's own currency",
    ),
    description: str | None = typer.Option(
        None, "--description", help="Free-text description"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Record one investment ledger event.

    ``--type reinvest`` atomically writes the acquisition leg AND a paired
    income row sharing one ``event_group_id`` — reports both
    ``investment_transaction_id``s.
    """
    with handle_cli_errors(
        cli_actor="investments_add", payload_type=InvestmentRecordPayload
    ):
        trade_date = parse_cli_date(date_str, "--date")
        parsed_quantity = _optional_decimal(quantity, "--quantity")
        parsed_price = _optional_decimal(price, "--price")
        parsed_amount = _optional_decimal(amount, "--amount")
        parsed_fees = _optional_decimal(fees, "--fees")
        parsed_acquired = _optional_date(acquired, "--acquired")
        parsed_basis = _optional_decimal(basis, "--basis")
        with get_database(read_only=False) as db:
            ids = InvestmentService(db).record_event(
                account_ref=account,
                security_ref=security,
                type_=type_,
                subtype=subtype,
                trade_date=trade_date,
                quantity=parsed_quantity,
                price=parsed_price,
                amount=parsed_amount,
                fees=parsed_fees,
                acquired=parsed_acquired,
                basis=parsed_basis,
                currency_code=currency,
                description=description,
                actor="cli",
                created_by="cli",
            )

    if output == OutputFormat.JSON:
        # No explicit sensitivity: render_or_json derives the tier from the
        # typed payload's Annotated metadata, mirroring the MCP tool.
        render_or_json(
            build_envelope(
                data=InvestmentRecordPayload(investment_transaction_ids=ids)
            ),
            output,
            cli_actor="investments_add",
        )
        return
    policy = get_terminal_policy()
    for txn_id in ids:
        typer.echo(f"{policy.symbols.success} Recorded {txn_id}")


_EVENTS_COLUMNS: tuple[tuple[str, Callable[[EventRow], object]], ...] = (
    ("date", lambda r: r.trade_date),
    ("type", lambda r: r.type),
    (
        "security",
        lambda r: security_label(
            r.ticker,
            r.security_name,
            r.security_id,
            exchange=r.exchange,
            ticker_shared=r.ticker_shared,
        ),
    ),
    ("security id", lambda r: r.security_id or "-"),
    ("quantity", lambda r: share_count(r.quantity)),
    ("amount", lambda r: r.amount),
    ("currency", lambda r: currency_label(r.currency_code)),
)

_EVENTS_DEFAULT = ("date", "type", "security", "quantity", "amount", "currency")
"""Every declared column but the security's catalog id.

`security` is the ticker, because a reader recognises a holding by it and not
by a minted id; `security id` is the one column held back, for the reader who
needs to pass it to `securities set`, and `--wide` carries it.

`currency` stays in the default set. It repeats down a single-currency ledger,
which is what argued for dropping it, but this command takes no currency
filter, so one unfiltered call can span accounts denominated differently — and
`multi-currency.md` makes the row's own `currency_code` the canonical unit of
its `amount`. Two rows reading `1,500.00` are then not the same quantity, with
nothing on screen to say so. `investments holdings` keeps it for that reason,
and the two commands disagreeing was its own defect.
"""

_EVENTS_OPTIONAL = ("security id",)
"""What `--wide` omits, last first, when the whole table is wider than the terminal."""


@app.command("list")
def investments_list(
    account: str | None = typer.Option(
        None, "--account", help="Account name, handle or id"
    ),
    security: str | None = typer.Option(
        None, "--security", help="Ticker, CUSIP, ISIN, or catalog name"
    ),
    type_: str | None = typer.Option(None, "--type", help="Filter by event type"),
    from_: str | None = typer.Option(
        None, "--from", help="Start trade date YYYY-MM-DD (inclusive)"
    ),
    to: str | None = typer.Option(
        None, "--to", help="End trade date YYYY-MM-DD (inclusive)"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # list has no informational chatter; only data
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List ledger events from the canonical investment-transaction fact table.

    Shows the trade date, event type, security (its ticker, or its catalog name
    when it has none), quantity, and the signed amount with the currency it is
    denominated in. ``--wide`` adds the security's catalog id.
    """
    with handle_cli_errors(
        cli_actor="investments_list", payload_type=InvestmentEventsPayload
    ):
        date_from = _optional_date(from_, "--from")
        date_to = _optional_date(to, "--to")
        with get_database(read_only=True) as db:
            result = InvestmentService(db).list_events(
                account_ref=account,
                security_ref=security,
                type_filter=type_,
                date_from=date_from,
                date_to=date_to,
            )
    # No explicit sensitivity: InvestmentEventsPayload carries TXN_AMOUNT
    # (HIGH) fields; render_or_json derives the tier from the typed
    # payload's Annotated metadata — identical to the MCP tool.
    render_or_json(
        build_envelope(data=InvestmentEventsPayload.from_result(result)),
        output,
        cli_actor="investments_list",
    )
    if output == OutputFormat.JSON:
        return
    if result.rows:
        view = column_view(
            _EVENTS_COLUMNS, result.rows, default=_EVENTS_DEFAULT, wide=wide
        )
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            build_rows(
                view.names,
                view.rows,
                # An event's amount is cash moving in or out, so it signs itself. The
                # quantity is a share count, not an amount, so it is never rounded.
                money={"amount": Money("flow")},
                numeric=("quantity",),
                total_columns=view.total,
                optional=_EVENTS_OPTIONAL if wide else None,
                terminal=policy,
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
            wide=wide,
        )
    else:
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            build_summary(
                [("Investments", "No ledger events match these filters.")],
                title=(
                    "Try: moneybin investments list"
                    if any((account, security, type_, from_, to))
                    else "Try: moneybin sync status"
                ),
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )


# ---------------------------------------------------------------------------
# Positions: holdings, gains
# ---------------------------------------------------------------------------

_HOLDINGS_COLUMNS: tuple[tuple[str, Callable[[HoldingRow], object]], ...] = (
    (
        "security",
        lambda r: security_label(
            r.ticker,
            r.security_name,
            r.security_id,
            exchange=r.exchange,
            ticker_shared=r.ticker_shared,
        ),
    ),
    ("security id", lambda r: r.security_id),
    ("quantity", lambda r: share_count(r.quantity)),
    ("cost basis", lambda r: r.cost_basis),
    # A per-unit cost is DECIMAL(28,10); `format_money` rounds to two places,
    # which renders a sub-cent price as 0.00. It is left as stored for the same
    # reason `fx list` leaves a rate.
    ("avg cost", lambda r: r.average_cost if r.average_cost is not None else "-"),
    ("market value", lambda r: r.market_value),
    ("unrealized", lambda r: r.unrealized_gain),
    ("currency", lambda r: currency_label(r.currency_code)),
    ("status", lambda r: r.valuation_status),
    (
        "as of",
        lambda r: (
            f"{r.price_date} ({r.days_since_observed}d)"
            if r.price_date is not None
            else ""
        ),
    ),
)

_HOLDINGS_DEFAULT = (
    "security",
    "quantity",
    "market value",
    "unrealized",
    "currency",
    "status",
)
"""What the command is for: what you hold, what it is worth, whether you are up.

Cost basis, average cost and the observation date are the audit trail behind
those numbers rather than the answer itself, so `--wide` carries them. Chosen
by hand, not by width: a fit that measures columns would drop `market value` —
the figure the command exists to report — because it sits in the middle.

`status` stays because it is the only thing separating the two facts that
render `-`: `unpriced` (no close resolved) and `withheld` (a known-wrong share
count), whose remedies are a price refresh and a position fix.
`InvestmentService.holdings` warns by telling the reader to see each row's
`valuation_status`, so a default view without it names something not on screen
— and that warning prints among the disclosures beneath the table, which `-q`
keeps.

A `reconciliation` column joins the default set only when a row is
unreconciled (`with_reconciliation_column`): that row's figures print but
double-count, and the warning beneath the table names the account count.

`security` is the ticker; the catalog id is `--wide` material like the rest of
the audit trail.
"""

_HOLDINGS_OPTIONAL = ("cost basis", "as of", "avg cost", "security id")
"""What `--wide` omits, last first, when all ten columns are wider than the terminal.

The default set is never omitted: it is the answer, and a measured fit would
drop `market value` from the middle. Cost basis is kept longest because it is
what `unrealized` is computed from; the id goes first because the JSON output
carries it and a reader rarely needs it beside a ticker.
"""


@app.command("holdings")
def investments_holdings(
    account: str | None = typer.Option(
        None, "--account", help="Account name, handle or id"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Current positions: what you hold, what it is worth, and whether you are up.

    Market value and unrealized gain come from the most recent close at or
    before today. A position with no usable price, or one whose share count is
    known wrong, shows ``-`` rather than a zero, and the ``status`` column
    beside it says which — it prints by default, because the two cases have
    different remedies. A position in an account whose investment ledger
    arrives from two sources at once keeps its figures, which double-count: a
    ``reconciliation`` column marks it ``unreconciled`` and a warning beneath
    the table names how many accounts are affected and the fix; ``-q`` does
    not silence it. A warning also names any security your broker lists with no
    shares, or with shares that have not vested, because company stock can then
    be missing or overstated here. A position is named by its ticker.
    ``--wide`` adds the security's catalog id, the cost basis, the average
    cost, and the date the price was observed, omitting those it cannot fit
    the terminal and saying which.

    The closing portfolio line reports ``max_days_since_observed``: the age in
    days of the stalest close behind any figure above, or ``-`` when no
    position priced. It totals market value only when every priced position
    shares one currency; otherwise it shows the per-currency split, because no
    single total exists across currencies.
    """
    with handle_cli_errors(
        cli_actor="investments_holdings", payload_type=InvestmentHoldingsPayload
    ):
        with get_database(read_only=True) as db:
            result = InvestmentService(db).holdings(account_ref=account)
    # No explicit sensitivity: InvestmentHoldingsPayload carries BALANCE
    # (HIGH) fields; render_or_json derives the tier from the typed
    # payload's Annotated metadata — identical to the MCP tool.
    render_or_json(
        build_envelope(
            data=InvestmentHoldingsPayload.from_result(result),
            degraded=result.degraded_reason is not None,
            degraded_reason=result.degraded_reason,
        ),
        output,
        cli_actor="investments_holdings",
    )
    if output == OutputFormat.JSON:
        return
    if result.rows:
        columns, default = with_reconciliation_column(
            _HOLDINGS_COLUMNS, _HOLDINGS_DEFAULT, result.rows
        )
        view = column_view(columns, result.rows, default=default, wide=wide)
        policy = get_terminal_policy(no_pager=no_pager)
        table = build_rows(
            view.names,
            view.rows,
            # Both totals are positions, so they render unsigned and uncoloured;
            # `format_money` already spells an absent one `-` rather than a zero
            # that would read as "worth nothing". The unrealized figure is the one
            # signed number here — above cost is the good direction.
            money={
                "cost basis": Money("balance"),
                "market value": Money("balance"),
                "unrealized": Money("delta", polarity="income"),
            },
            # Neither is an amount — one is a share count, the other a
            # DECIMAL(28,10) per-unit cost — so neither is rounded. They are
            # named here for the no-fold guarantee alone.
            numeric=("quantity", "avg cost"),
            total_columns=view.total,
            optional=_HOLDINGS_OPTIONAL if wide else None,
            terminal=policy,
        )
        # Portfolio-level disclosure, not a status line — `-q` keeps it, the
        # same rule that keeps result rows.
        stalest = (
            result.max_days_since_observed
            if result.max_days_since_observed is not None
            else "-"
        )
        by_ccy = result.market_value_by_currency
        if result.total_market_value is not None:
            total = (
                f"market_value={format_money(result.total_market_value, 'balance', minus=policy.minus)} "
                f"{result.total_market_value_currency}"
            )
            if len(by_ccy) > 1:
                # A converted total is an inference, so it never appears alone:
                # the originals it was computed from print beside it.
                split = " ".join(
                    f"{code}={format_money(amount, 'balance', minus=policy.minus)}"
                    for code, amount in by_ccy.items()
                )
                total += f" (converted from {split})"
        elif by_ccy:
            # No single figure exists across currencies: print the split so no
            # reader can mistake one number for the portfolio's value. Both
            # causes are named because the remedies differ and the result cannot
            # tell them apart — an unset home currency wants `moneybin profile
            # set`, a missing rate wants `moneybin refresh`.
            split = " ".join(
                f"{code}={format_money(amount, 'balance', minus=policy.minus)}"
                for code, amount in by_ccy.items()
            )
            total = (
                "market_value=- (mixed currencies, no home currency or no rate) "
                f"{split}"
            )
        else:
            total = "market_value=- (no position is priced)"
        disclosures = [f"portfolio {total} max_days_since_observed={stalest}"]
        rate_note = applied_rates_note(
            result.applied_rates, result.total_market_value_currency
        )
        if rate_note is not None:
            disclosures.append(rate_note)
        disclosures.extend(result.warnings)
        emit_human_result(
            compose_human_result(
                [table],
                disclosures=disclosures,
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
            wide=wide,
        )
    else:
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            compose_human_result(
                [
                    build_summary(
                        [("Holdings", "No positions match this scope.")],
                        title=(
                            "Try: moneybin investments holdings"
                            if account
                            else "Try: moneybin accounts list"
                        ),
                    )
                ],
                disclosures=list(result.warnings),
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )


_GAINS_COLUMNS: tuple[tuple[str, Callable[[RealizedGainRow], object]], ...] = (
    ("disposed", lambda r: r.disposal_date),
    (
        "security",
        lambda r: security_label(
            r.ticker,
            r.security_name,
            r.security_id,
            exchange=r.exchange,
            ticker_shared=r.ticker_shared,
        ),
    ),
    ("security id", lambda r: r.security_id),
    ("quantity", lambda r: share_count(r.quantity)),
    ("proceeds", lambda r: r.proceeds),
    ("basis", lambda r: r.cost_basis),
    ("gain", lambda r: r.gain_loss),
    ("currency", lambda r: currency_label(r.currency_code)),
    ("term", lambda r: r.term),
    ("note", lambda r: "\u26a0\ufe0f basis_incomplete" if r.basis_incomplete else ""),
)

_GAINS_DEFAULT = ("disposed", "security", "proceeds", "gain", "currency", "term")
"""When it sold, what it was, what it fetched, what you made, in what currency,
and how it is taxed.

Quantity and cost basis are the arithmetic behind the gain rather than the
answer, so `--wide` carries them, and `note` goes with them for a width reason
rather than a relevance one. `investments lots list` keeps its identical marker
in the default view because six columns fit there; measured at 80 with a
12-character security cell (an id, or a catalog name standing in for a missing
ticker), a seventh column here folds the disposal date and
the security id and breaks `⚠️ basis_incomplete` itself across three lines. The
requirement both tables answer is that an incomplete basis must survive `-q` —
the marker is how `lots list` meets it, and the ungated warning below is how
this one does.

`currency` is not `--wide` material either. This command takes no currency
filter, so one unfiltered call can span accounts denominated differently, and
`multi-currency.md` makes the row's own `currency_code` the canonical unit of
its `proceeds`, `basis` and `gain`. Two rows reading `+200.00` are then not the
same quantity, with nothing on screen to say so — the same reason
`investments list` and `investments holdings` keep it.
"""

_GAINS_OPTIONAL = ("basis", "note", "quantity", "security id")
"""What `--wide` omits, last first, when all ten columns are wider than the terminal.

The basis is kept longest because it is what the gain is computed from, and
`note` next because it qualifies that basis; the incomplete-basis warning
survives either way, ungated on stderr. The id goes first, as in `holdings`.
"""


@app.command("gains")
def investments_gains(
    account: str | None = typer.Option(
        None, "--account", help="Account name, handle or id"
    ),
    security: str | None = typer.Option(
        None, "--security", help="Ticker, CUSIP, ISIN, or catalog name"
    ),
    from_: str | None = typer.Option(
        None, "--from", help="Start disposal date YYYY-MM-DD (inclusive)"
    ),
    to: str | None = typer.Option(
        None, "--to", help="End disposal date YYYY-MM-DD (inclusive)"
    ),
    term: str | None = typer.Option(
        None, "--term", help="Filter by holding term: short or long"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # the one note here is a disclosure
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Realized gain/loss (the 1099-B surface) from the realized-gains fact table.

    Shows when each position was disposed, what it was, what it fetched, the
    gain or loss, the currency those figures are denominated in, and whether
    the holding term was short or long. A security is named by its ticker.
    ``--wide`` adds its catalog id, the quantity and cost basis the gain was
    computed from, and a ``note`` column marking each row whose basis is known
    to be incomplete, omitting those it cannot fit the terminal and saying
    which.

    When any row's basis is incomplete the command says so on stderr, and
    ``-q`` does not silence it: the gain shown for such a row is a conservative
    figure rather than the whole one, which qualifies the answer rather than
    commenting on the run.

    Rows in an account whose investment ledger arrives from two sources at once
    double-count outright — proceeds, basis and gain alike. They still print,
    marked ``unreconciled`` in a ``reconciliation`` column, and the warning is
    disclosed the same way; under ``--output json`` it rides
    ``summary.degraded_reason``.
    """
    with handle_cli_errors(
        cli_actor="investments_gains", payload_type=InvestmentGainsPayload
    ):
        date_from = _optional_date(from_, "--from")
        date_to = _optional_date(to, "--to")
        with get_database(read_only=True) as db:
            result = InvestmentService(db).gains(
                account_ref=account,
                security_ref=security,
                date_from=date_from,
                date_to=date_to,
                term=term,
            )
    # No explicit sensitivity: InvestmentGainsPayload carries BALANCE
    # (HIGH) fields; render_or_json derives the tier from the typed
    # payload's Annotated metadata — identical to the MCP tool.
    render_or_json(
        build_envelope(
            data=InvestmentGainsPayload.from_result(result),
            degraded=result.degraded_reason is not None,
            degraded_reason=result.degraded_reason,
        ),
        output,
        cli_actor="investments_gains",
    )
    if output == OutputFormat.JSON:
        return
    if result.rows:
        columns, default = with_reconciliation_column(
            _GAINS_COLUMNS, _GAINS_DEFAULT, result.rows
        )
        view = column_view(columns, result.rows, default=default, wide=wide)
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            compose_human_result(
                [
                    build_rows(
                        view.names,
                        view.rows,
                        # Proceeds and basis are positive by construction; the gain is the
                        # signed answer, and up is the good direction on a realized gain.
                        money={
                            "proceeds": Money("magnitude"),
                            "basis": Money("balance"),
                            "gain": Money("delta", polarity="income"),
                        },
                        numeric=("quantity",),
                        total_columns=view.total,
                        optional=_GAINS_OPTIONAL if wide else None,
                        terminal=policy,
                    )
                ],
                disclosures=list(result.warnings),
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
            wide=wide,
        )
    else:
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            compose_human_result(
                [
                    build_summary(
                        [("Realized gains", "No gains match these filters.")],
                        title="Try: moneybin investments holdings",
                    )
                ],
                disclosures=list(result.warnings),
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )


app.add_typer(lots.app, name="lots")
app.add_typer(matches.app, name="matches")
app.add_typer(prices.app, name="prices")
app.add_typer(securities.app, name="securities")
