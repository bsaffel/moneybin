"""accounts balance — per-account balance workflow.

Subcommands: show, history, assert, list, delete, reconcile.
All delegate to BalanceService — no business logic here.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date as _date
from decimal import Decimal

import typer

from moneybin.cli.output import (
    OutputFormat,
    currency_label,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
    wide_option,
)
from moneybin.cli.render import (
    Money,
    MoneyWithCurrency,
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
from moneybin.database import Database, get_database
from moneybin.errors import UserError, error_codes
from moneybin.privacy.payloads.accounts import BalanceAssertionStatePayload
from moneybin.privacy.payloads.balances import (
    BalanceAssertionListPayload,
    BalanceAssertionRow,
    BalanceObservationListPayload,
    BalanceObservationRow,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.account_resolution_types import UNNAMED_ACCOUNT_LABEL
from moneybin.services.account_resolver import fetch_account_name, fetch_account_names
from moneybin.services.account_service import AccountService
from moneybin.services.balance_service import (
    BalanceAssertionSnapshot,
    BalanceService,
    balances_display_currency,
    resolve_assertion_notes,
)
from moneybin.services.mutation_context import current_operation_id

logger = logging.getLogger(__name__)

app = typer.Typer(
    help="Balance assertions, history, and reconciliation",
    no_args_is_help=True,
)


def _assertion_drift_check(
    expected: BalanceAssertionSnapshot | None,
) -> Callable[[BalanceAssertionSnapshot | None], None]:
    """Bind the write to the assertion read before confirmation."""

    def verify(current: BalanceAssertionSnapshot | None) -> None:
        if current != expected:
            raise UserError(
                "The balance assertion changed while confirmation was open. "
                "Nothing was written. Re-run the command to review it again.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
            )

    return verify


def _confirm_assertion_change(
    before: BalanceAssertionSnapshot,
    *,
    name: str,
    balance: Decimal | None,
    notes: str | None,
    currency_code: str | None,
) -> None:
    """Preview replacement or removal after releasing the read connection."""
    policy = get_terminal_policy()
    if not policy.interactive:
        raise UserError(
            "Changing an existing balance assertion requires an interactive "
            "terminal. Use --yes after reviewing the assertion.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        )
    currency = currency_label(currency_code)
    pairs = [
        ("Account", name),
        ("Date", str(before.assertion_date)),
        (
            "Before balance",
            f"{format_money(before.balance, 'balance', minus=policy.minus)} {currency}",
        ),
        ("Before notes", repr(before.notes)),
        (
            "After balance",
            "absent"
            if balance is None
            else f"{format_money(balance, 'balance', minus=policy.minus)} {currency}",
        ),
        ("After notes", "absent" if balance is None else repr(notes)),
    ]
    if balance is None and before.superseded:
        pairs.append((
            "Also deleted",
            f"{len(before.superseded)} for this date from merged accounts",
        ))
    emit_human_result(
        build_summary(pairs, title="Balance assertion change", terminal=policy),
        policy=policy,
        finite_read=False,
    )
    question = (
        "Delete this balance assertion?"
        if balance is None
        else "Replace this balance assertion?"
    )
    if not typer.confirm(question, default=False, err=True):
        typer.echo("Cancelled — nothing was changed.", err=True)
        raise typer.Exit(0)


def _undo_step(operation_id: str) -> str:
    return f"Undo with: moneybin system audit undo {operation_id}"


def _account_id(db: Database, account: str | None) -> str | None:
    """The id an optional ``--account`` means."""
    return AccountService(db).resolve_account(account) if account else None


def _observation_columns(
    names: dict[str, str],
) -> list[tuple[str, Callable[[BalanceObservationRow], object]]]:
    return [
        ("account", lambda o: names.get(o.account_id, UNNAMED_ACCOUNT_LABEL)),
        ("date", lambda o: o.balance_date),
        # format_money passes a non-empty string through, so the absence reads
        # as a statement rather than the "-" a merely missing amount gets.
        (
            "balance",
            lambda o: (
                "no balance recorded"
                if o.balance is None
                else MoneyWithCurrency(o.balance, currency_label(o.currency_code))
            ),
        ),
        ("observed", lambda o: o.is_observed),
        ("source", lambda o: o.observation_source),
        ("delta", lambda o: o.reconciliation_delta),
        ("account_id", lambda o: o.account_id),
    ]


_OBSERVATION_DEFAULT = ("date", "balance", "observed", "source", "delta")


def _emit_observations(
    observations: list[BalanceObservationRow],
    *,
    names: dict[str, str],
    no_pager: bool,
    wide: bool,
    include_account: bool,
) -> None:
    """Render balance observations as one pageable result with atomic amounts."""
    policy = get_terminal_policy(no_pager=no_pager)
    view = column_view(
        _observation_columns(names),
        observations,
        default=(("account",) if include_account else ()) + _OBSERVATION_DEFAULT,
        wide=wide,
    )
    human = build_rows(
        view.names,
        view.rows,
        money={"balance": Money("balance"), "delta": Money("delta", polarity="income")},
        total_columns=view.total,
        terminal=policy,
    )
    emit_human_result(
        human, policy=policy, finite_read=True, no_pager=no_pager, wide=wide
    )


@app.command("show")
def accounts_balance_show(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # show has no informational chatter
    account: str | None = typer.Option(
        None, "--account", help="Filter to one account: name, handle or id"
    ),
    as_of: str | None = typer.Option(
        None, "--as-of", help="ISO date (YYYY-MM-DD); shows balance on or before"
    ),
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show current or as-of balances per account."""
    with handle_cli_errors(
        cli_actor="accounts_balance_show", payload_type=BalanceObservationListPayload
    ):
        as_of_date = parse_cli_date(as_of, "--as-of") if as_of else None
        with get_database(read_only=True) as db:
            account_id = _account_id(db, account)
            result = BalanceService(db).current_balances(
                account_ids=[account_id] if account_id else None,
                as_of_date=as_of_date,
            )
            names = fetch_account_names(db, (o.account_id for o in result.observations))

    envelope = build_envelope(
        data=result, display_currency=balances_display_currency(result)
    )
    render_or_json(envelope, output, cli_actor="accounts_balance_show")
    if output == OutputFormat.JSON:
        return
    _emit_observations(
        list(result.observations),
        names=names,
        no_pager=no_pager,
        wide=wide,
        include_account=True,
    )


@app.command("history")
def accounts_balance_history(
    account: str = typer.Option(
        ..., "--account", help="Account name, handle or id (required)"
    ),
    from_date: str | None = typer.Option(None, "--from"),
    to_date: str | None = typer.Option(None, "--to"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # history has no informational chatter
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Per-account balance history (daily series)."""
    with handle_cli_errors(
        cli_actor="accounts_balance_history",
        payload_type=BalanceObservationListPayload,
    ):
        from_d = parse_cli_date(from_date, "--from") if from_date else None
        to_d = parse_cli_date(to_date, "--to") if to_date else None
        with get_database(read_only=True) as db:
            result = BalanceService(db).history(
                AccountService(db).resolve_account(account),
                from_date=from_d,
                to_date=to_d,
            )
            names = fetch_account_names(db, (o.account_id for o in result.observations))

    envelope = build_envelope(
        data=result, display_currency=balances_display_currency(result)
    )
    render_or_json(envelope, output, cli_actor="accounts_balance_history")
    if output == OutputFormat.JSON:
        return
    _emit_observations(
        list(result.observations),
        names=names,
        no_pager=no_pager,
        wide=wide,
        include_account=False,
    )


@app.command("assert")
def accounts_balance_assert(
    account: str = typer.Argument(..., help="Account name, handle or id"),
    assertion_date: str = typer.Argument(..., help="ISO date (YYYY-MM-DD)"),
    amount: str = typer.Argument(..., help="Balance amount as decimal"),
    notes: str | None = typer.Option(
        None,
        "--notes",
        help="Note to store. Leave it out to keep the existing note; "
        'pass "" to clear it',
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation when replacing an existing assertion",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Assert a balance for an account on a specific date."""
    parsed_date: _date
    with handle_cli_errors(payload_type=BalanceAssertionStatePayload):
        parsed_date = parse_cli_date(assertion_date, "ASSERTION_DATE")
        parsed_amount = parse_cli_decimal(amount, "AMOUNT")
        verify = None
        with get_database(read_only=True) as db:
            account_id = AccountService(db).resolve_account(account)
            name = fetch_account_name(db, account_id) or UNNAMED_ACCOUNT_LABEL
        if not yes:
            with get_database(read_only=True) as db:
                service = BalanceService(db)
                parsed_amount = service.prepare_assertion_balance(parsed_amount)
                before = service.get_assertion_snapshot(account_id, parsed_date)
                row = service.get_assertion(account_id, parsed_date)
            resolved_notes = resolve_assertion_notes(
                notes, before.notes if before is not None else None
            )
            if before is not None and (
                before.balance != parsed_amount or before.notes != resolved_notes
            ):
                _confirm_assertion_change(
                    before,
                    name=name,
                    balance=parsed_amount,
                    notes=resolved_notes,
                    currency_code=row.currency_code if row is not None else None,
                )
            verify = _assertion_drift_check(before)
        with get_database(read_only=False) as db:
            service = BalanceService(db)
            existed = service.get_assertion(account_id, parsed_date) is not None
            result = service.assert_balance(
                account_id=account_id,
                assertion_date=parsed_date,
                balance=parsed_amount,
                notes=notes,
                actor="cli",
                verify=verify,
            )
        operation_id = current_operation_id()
    render_or_json(
        build_envelope(
            data=BalanceAssertionStatePayload(
                account_id=account_id,
                as_of=parsed_date,
                prior_state="present" if existed else "absent",
                state="present",
                operation_id=operation_id,
            ),
            actions=[_undo_step(operation_id)],
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    policy = get_terminal_policy()
    emit_human_result(
        compose_human_result([
            build_summary(
                [
                    ("Account", name),
                    ("Date", str(parsed_date)),
                    (
                        "Balance",
                        f"{format_money(result.assertion.balance, 'balance', minus=policy.minus)} "
                        f"{currency_label(result.assertion.currency_code)}",
                    ),
                ],
                title="Balance asserted",
                terminal=policy,
            )
        ]),
        policy=policy,
        finite_read=False,
        receipt=True,
    )


@app.command("list")
def accounts_balance_list(
    account: str | None = typer.Option(
        None, "--account", help="Filter to one account: name, handle or id"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # list has no informational chatter
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List balance assertions, optionally filtered by account."""
    with handle_cli_errors(
        cli_actor="accounts_balance_list", payload_type=BalanceAssertionListPayload
    ):
        with get_database(read_only=True) as db:
            result = BalanceService(db).list_assertions(_account_id(db, account))
            names = fetch_account_names(db, (a.account_id for a in result.assertions))
    render_or_json(
        build_envelope(data=result),
        output,
        cli_actor="accounts_balance_list",
    )
    if output == OutputFormat.JSON:
        return
    policy = get_terminal_policy(no_pager=no_pager)
    columns: list[tuple[str, Callable[[BalanceAssertionRow], object]]] = [
        ("account", lambda a: names.get(a.account_id, UNNAMED_ACCOUNT_LABEL)),
        ("date", lambda a: a.assertion_date),
        (
            "balance",
            lambda a: MoneyWithCurrency(a.balance, currency_label(a.currency_code)),
        ),
        ("notes", lambda a: a.notes),
        ("account_id", lambda a: a.account_id),
    ]
    view = column_view(
        columns,
        result.assertions,
        default=("account", "date", "balance", "notes"),
        wide=wide,
    )
    emit_human_result(
        build_rows(
            view.names,
            view.rows,
            money={"balance": Money("balance")},
            total_columns=view.total,
            terminal=policy,
        ),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
        wide=wide,
    )


@app.command("assertion-delete")
def accounts_balance_assertion_delete(
    account: str = typer.Argument(..., help="Account name, handle or id"),
    assertion_date: str = typer.Argument(..., help="ISO date (YYYY-MM-DD)"),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation when deleting an existing assertion",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Delete a balance assertion. Silent no-op if no row exists."""
    parsed_date: _date
    with handle_cli_errors(payload_type=BalanceAssertionStatePayload):
        parsed_date = parse_cli_date(assertion_date, "ASSERTION_DATE")
        verify = None
        with get_database(read_only=True) as db:
            account_id = AccountService(db).resolve_account(account)
            name = fetch_account_name(db, account_id) or UNNAMED_ACCOUNT_LABEL
        if not yes:
            with get_database(read_only=True) as db:
                service = BalanceService(db)
                before = service.get_assertion_snapshot(account_id, parsed_date)
                row = service.get_assertion(account_id, parsed_date)
            if before is not None:
                _confirm_assertion_change(
                    before,
                    name=name,
                    balance=None,
                    notes=None,
                    currency_code=row.currency_code if row is not None else None,
                )
            verify = _assertion_drift_check(before)
        with get_database(read_only=False) as db:
            deleted = BalanceService(db).delete_assertion(
                account_id, parsed_date, actor="cli", verify=verify
            )
        # A no-op records nothing, so its id would name no operation.
        operation_id = current_operation_id() if deleted else None
    render_or_json(
        build_envelope(
            data=BalanceAssertionStatePayload(
                account_id=account_id,
                as_of=parsed_date,
                prior_state="present" if deleted else "absent",
                state="absent",
                operation_id=operation_id,
            ),
            actions=[_undo_step(operation_id)] if operation_id else [],
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    emit_human_result(
        compose_human_result([
            build_summary(
                [("Account", name), ("Date", str(parsed_date))],
                title=(
                    "Balance assertion deleted"
                    if deleted
                    else "No balance assertion found"
                ),
            )
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


@app.command("reconcile")
def accounts_balance_reconcile(
    account: str | None = typer.Option(
        None, "--account", help="Filter to one account: name, handle or id"
    ),
    threshold: str = typer.Option("0.01", "--threshold"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # reconcile has no informational chatter
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show observed balance days with non-zero reconciliation delta."""
    with handle_cli_errors(
        cli_actor="accounts_balance_reconcile",
        payload_type=BalanceObservationListPayload,
    ):
        parsed_threshold = parse_cli_decimal(threshold, "--threshold")
        with get_database(read_only=True) as db:
            account_id = _account_id(db, account)
            result = BalanceService(db).reconcile(
                account_ids=[account_id] if account_id else None,
                threshold=parsed_threshold,
            )
            names = fetch_account_names(db, (o.account_id for o in result.observations))
    render_or_json(
        build_envelope(data=result, display_currency=balances_display_currency(result)),
        output,
        cli_actor="accounts_balance_reconcile",
    )
    if output == OutputFormat.JSON:
        return
    _emit_observations(
        list(result.observations),
        names=names,
        no_pager=no_pager,
        wide=wide,
        include_account=True,
    )
