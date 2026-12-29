"""Accounts top-level command group.

Owns account entity operations (list, get, set, resolve) and per-account
workflows (balance, links) per moneybin-cli.md v2 + account-management.md.
`set` is the single partial-update entry point — account_name,
include_in_net_worth, and is_archived fold in via flags (see
`accounts set --help`). Investment holdings live under the top-level
`investments` group (see `cli/commands/investments.py`), not here.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from decimal import Decimal

import typer

from moneybin import error_codes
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
    build_rows,
    build_summary,
    column_view,
    compose_human_result,
)
from moneybin.cli.render import (
    render_note as render_note,
)
from moneybin.cli.utils import (
    abort_cli_error,
    format_cli_attention,
    get_terminal_policy,
    handle_cli_errors,
    parse_cli_decimal,
    warn_withheld_accounts,
)
from moneybin.cli.utils import (
    generated_cli_command as generated_cli_command,
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.orchestration.account_mutations import update_account_settings
from moneybin.privacy.payloads.accounts import (
    AccountDetail,
    AccountListPayload,
    AccountResolutionItem,
    AccountResolvePayload,
    AccountSettingsPayload,
    AccountSummary,
    AccountSummaryStats,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.account_resolution_types import (
    UNNAMED_ACCOUNT_LABEL,
    is_a_name,
)
from moneybin.services.account_service import (
    CLEAR,
    AccountService,
    is_canonical_holder_category,
    is_canonical_subtype,
    normalize_setting_text,
    suggest_holder_category,
    suggest_subtype,
)
from moneybin.services.balance_service import (
    BalanceService,  # noqa: F401  # re-exported for patch targets in tests  # type: ignore[reportUnusedImport]
)
from moneybin.services.withheld_accounts import withheld_accounts_or_none

from . import balance, links

logger = logging.getLogger(__name__)

app = typer.Typer(
    help="Account listing, settings, and lifecycle ops",
    no_args_is_help=True,
)


_LIST_COLUMNS: list[tuple[str, Callable[[AccountSummary], object]]] = [
    (
        "account",
        lambda a: (
            a.account_name if is_a_name(a.account_name) else UNNAMED_ACCOUNT_LABEL
        ),
    ),
    ("handle", lambda a: a.handle),
    ("institution", lambda a: a.institution_name),
    ("type", lambda a: a.account_type),
    ("ending", lambda a: a.last_four),
    ("account_id", lambda a: a.account_id),
]
_LIST_DEFAULT = ("account", "handle", "institution", "type", "ending")


@app.command("list")
def accounts_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # list has no informational chatter; only data
    wide: bool = wide_option,
    include_archived: bool = typer.Option(
        False, "--include-archived", help="Include archived accounts in the listing"
    ),
    type_filter: str | None = typer.Option(
        None,
        "--type",
        help=(
            "Filter by account_type (canonical: depository, credit, loan, "
            "investment, other) or account_subtype (source detail: checking, "
            "savings, credit card, ...); case-insensitive"
        ),
    ),
    no_pager: bool = no_pager_option,
) -> None:
    """List accounts. Hides archived accounts by default.

    Any command that takes an account accepts its name or its handle.
    ``--wide`` adds the account_id.
    """
    with handle_cli_errors(cli_actor="accounts_list", payload_type=AccountListPayload):
        with get_database(read_only=True) as db:
            result = AccountService(db).list_accounts(
                include_archived=include_archived, type_filter=type_filter
            )
            held = withheld_accounts_or_none(db)
    # Both formats: a missing account is the question this command answers.
    warn_withheld_accounts(held)
    # No explicit sensitivity: AccountSummary carries ACCOUNT_IDENTIFIER
    # (CRITICAL); render_or_json derives the real tier. A literal "medium"
    # understates it at the call site.
    render_or_json(
        build_envelope(data=result),
        output,
        cli_actor="accounts_list",
    )
    if output == OutputFormat.JSON:
        return

    if result.rows:
        policy = get_terminal_policy(no_pager=no_pager)
        view = column_view(_LIST_COLUMNS, result.rows, default=_LIST_DEFAULT, wide=wide)
        emit_human_result(
            build_rows(
                view.names,
                view.rows,
                total_columns=view.total,
                terminal=policy,
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
            wide=wide,
        )


@app.command("summary")
def accounts_summary(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Summarize account counts, lifecycle state, and recent activity."""
    with handle_cli_errors(
        cli_actor="accounts_summary", payload_type=AccountSummaryStats
    ):
        with get_database(read_only=True) as db:
            result = AccountService(db).summary()

    def _render_text(_: object) -> None:
        emit_human_result(
            compose_human_result([
                build_summary(
                    [
                        ("Accounts", result.total_accounts),
                        ("Archived", result.count_archived),
                        (
                            "Excluded from net worth",
                            result.count_excluded_from_net_worth,
                        ),
                        (
                            "With recent activity",
                            result.count_with_recent_activity,
                        ),
                    ],
                    title="Accounts",
                )
            ]),
            policy=get_terminal_policy(no_pager=no_pager),
            finite_read=True,
            no_pager=no_pager,
        )

    render_or_json(
        build_envelope(data=result),
        output,
        render_fn=_render_text,
        cli_actor="accounts_summary",
    )


@app.command("get")
def accounts_get(
    account: str = typer.Argument(..., help="Account name, handle or id"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show one account's identity and lifecycle summary."""
    with handle_cli_errors(cli_actor="accounts_get", payload_type=AccountDetail):
        with get_database(read_only=True) as db:
            accounts = AccountService(db)
            record = accounts.get_account(accounts.resolve_account(account))
    if record is None:
        abort_cli_error(
            LookupError(
                "This account has no refreshed data yet. Run 'moneybin refresh'."
            ),
            output=output,
            exit_code=1,
            cli_actor="accounts_get",
            payload_type=AccountDetail,
        )
    # AccountDetail carries CRITICAL fields; render_or_json derives the tier.
    render_or_json(
        build_envelope(data=record),
        output,
        cli_actor="accounts_get",
    )
    if output == OutputFormat.JSON:
        return
    pairs = [
        ("Name", record.account_name or UNNAMED_ACCOUNT_LABEL),
        ("Handle", record.handle or "-"),
        ("Account ID", record.account_id),
        ("Institution", record.institution_name or "-"),
        ("Type", record.account_type or "-"),
        ("Subtype", record.account_subtype or "-"),
        ("Currency", currency_label(record.currency_code)),
        ("Included in net worth", "yes" if record.include_in_net_worth else "no"),
        ("Status", "archived" if record.archived else "active"),
    ]
    if record.investment_source_type:
        pairs.append(("Investment source", record.investment_source_type))
    emit_human_result(
        compose_human_result([build_summary(pairs, title="Account")]),
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
    )


def _maybe_prompt_soft_validation(
    field_name: str,
    value: str,
    is_canonical: bool,
    suggestion: str | None,
    yes: bool,
    output: OutputFormat = OutputFormat.TEXT,
) -> bool:
    """Return True if the write should proceed.

    TTY mode: print warning and prompt for confirmation.
    Non-TTY mode without --yes: refuse and exit 2.
    Either mode with --yes: print warning, proceed.
    """
    if is_canonical:
        return True
    msg = f"'{value}' is not a known {field_name}"
    if suggestion:
        msg += f" (did you mean '{suggestion}'?)"
    if yes:
        typer.echo(format_cli_attention(msg), err=True)
        return True
    if get_terminal_policy().interactive:
        typer.echo(format_cli_attention(msg), err=True)
        return typer.confirm("Proceed anyway?", default=False)
    # Non-TTY without --yes: refuse.
    abort_cli_error(
        UserError(
            msg,
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint="Refusing to write a non-canonical value in non-interactive "
            "mode without --yes.",
        ),
        output=output,
        exit_code=2,
        payload_type=AccountSettingsPayload,
    )


_SOFT_VALIDATED_FIELDS: dict[
    str, tuple[str, Callable[[str], bool], Callable[[str], str | None]]
] = {
    "account_subtype": ("Plaid subtype", is_canonical_subtype, suggest_subtype),
    "holder_category": (
        "holder category",
        is_canonical_holder_category,
        suggest_holder_category,
    ),
}


@app.command("set")
def accounts_set(
    account: str = typer.Argument(..., help="Account name, handle or id"),
    official_name: str | None = typer.Option(
        None, "--official-name", help="Institution's formal account name"
    ),
    last_four: str | None = typer.Option(
        None, "--last-four", help="Last 4 digits of account number"
    ),
    account_type: str | None = typer.Option(
        None,
        "--type",
        help="Canonical type override: depository, credit, loan, investment, other",
    ),
    subtype: str | None = typer.Option(
        None,
        "--subtype",
        help="Plaid-style account subtype (e.g., checking, savings, credit card)",
    ),
    holder_category: str | None = typer.Option(
        None, "--holder-category", help="Account holder type (personal/business/joint)"
    ),
    currency: str | None = typer.Option(
        None, "--currency", help="ISO-4217 currency code (e.g., USD)"
    ),
    credit_limit: str | None = typer.Option(
        None, "--credit-limit", help="Credit limit (for credit cards / lines)"
    ),
    account_name: str | None = typer.Option(
        None,
        "--account-name",
        help="Rename the account; its old name still finds it",
    ),
    default_cost_basis_method: str | None = typer.Option(
        None,
        "--default-cost-basis-method",
        help="Per-account cost-basis default: fifo, hifo, specific, or average "
        "(NULL falls back to the global FIFO default)",
    ),
    investment_source_type: str | None = typer.Option(
        None,
        "--investment-source-type",
        help="Which investment history feeds this account's ledger: manual "
        "(recorded trades) or plaid (synced). Nothing is deleted; "
        "--clear-investment-source-type uses both again",
    ),
    include_in_net_worth: bool | None = typer.Option(
        None,
        "--include/--exclude",
        help="Include or exclude this account from net worth",
    ),
    is_archived: bool | None = typer.Option(
        None,
        "--archive/--unarchive",
        help="Archive or unarchive this account (does not change --include/--exclude)",
    ),
    clear_official_name: bool = typer.Option(False, "--clear-official-name"),
    clear_last_four: bool = typer.Option(False, "--clear-last-four"),
    clear_subtype: bool = typer.Option(False, "--clear-subtype"),
    clear_type: bool = typer.Option(False, "--clear-type"),
    clear_holder_category: bool = typer.Option(False, "--clear-holder-category"),
    clear_currency: bool = typer.Option(False, "--clear-currency"),
    clear_credit_limit: bool = typer.Option(False, "--clear-credit-limit"),
    clear_default_cost_basis_method: bool = typer.Option(
        False, "--clear-default-cost-basis-method"
    ),
    clear_investment_source_type: bool = typer.Option(
        False, "--clear-investment-source-type"
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Approve the displayed source-switch impact and skip soft-validation prompts",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Update account settings (structural + behavioral fields).

    Structural: --official-name, --last-four, --type, --subtype, --holder-category,
    --currency, --credit-limit, --default-cost-basis-method,
    --investment-source-type (each clearable via --clear-FIELD).
    --default-cost-basis-method must be one of fifo, hifo, specific, average
    and --investment-source-type one of manual, plaid — an invalid value is
    rejected before any write. --investment-source-type picks which
    investment history feeds the account's ledger when it has both recorded
    and synced trades; the other history is kept, not deleted.
    Behavioral: --account-name, --include/--exclude, --archive/--unarchive.
    --archive/--unarchive and --include/--exclude are independent flags with
    different jobs. --archive today excludes the account from net worth
    entirely, history included — the archive date is recorded so a future
    release can make that exclusion date-scoped instead of retroactive, but
    no report reads it that way yet. Use --exclude to exclude an account
    from net worth regardless of its archived status, including one that
    stays active and listed. At least one field flag required.
    """
    diff: dict[str, object] = {}

    def _add(field: str, value: object | None, clear: bool) -> None:
        if clear:
            diff[field] = CLEAR
        elif value is not None:
            diff[field] = value

    _add("official_name", official_name, clear_official_name)
    _add("last_four", last_four, clear_last_four)
    _add("account_subtype", subtype, clear_subtype)
    _add("account_type", account_type, clear_type)
    _add("holder_category", holder_category, clear_holder_category)
    _add("currency_code", currency, clear_currency)
    _add("account_name", account_name, False)
    _add(
        "default_cost_basis_method",
        default_cost_basis_method,
        clear_default_cost_basis_method,
    )
    _add("investment_source_type", investment_source_type, clear_investment_source_type)
    _add(
        "credit_limit",
        parse_cli_decimal(credit_limit, "--credit-limit")
        if credit_limit is not None
        else None,
        clear_credit_limit,
    )
    if include_in_net_worth is not None:
        diff["include_in_net_worth"] = include_in_net_worth
    if is_archived is not None:
        diff["archived"] = is_archived

    if not diff:
        abort_cli_error(
            UserError(
                "At least one --field flag is required (or use --clear-FIELD)",
                code=error_codes.MUTATION_INVALID_INPUT,
            ),
            output=output,
            exit_code=2,
            payload_type=AccountSettingsPayload,
        )

    # Ask about the spelling the service will store. Settings are trimmed on
    # the way in, and a non-TTY run without --yes refuses anything
    # non-canonical outright, so checking the raw flag turns one stray space
    # into a hard refusal of a subtype MoneyBin recognizes.
    for field_key in _SOFT_VALIDATED_FIELDS:
        pending = diff.get(field_key)
        if isinstance(pending, str):
            diff[field_key] = normalize_setting_text(pending)

    # Soft-validation BEFORE writing
    for field_key, (
        label,
        is_canonical_fn,
        suggest_fn,
    ) in _SOFT_VALIDATED_FIELDS.items():
        value = diff.get(field_key)
        if isinstance(value, str):
            ok = _maybe_prompt_soft_validation(
                label, value, is_canonical_fn(value), suggest_fn(value), yes, output
            )
            if not ok:
                raise typer.Exit(2)

    with handle_cli_errors(payload_type=AccountSettingsPayload):
        with get_database(read_only=True) as db:
            account_id = AccountService(db).resolve_account(account)
        source_preview = None
        if "investment_source_type" in diff:
            from moneybin.services.investment_membership_service import (
                InvestmentMembershipService,
            )

            source = diff["investment_source_type"]
            with get_database(read_only=True) as db:
                source_preview = InvestmentMembershipService(db).preview_source_choice(
                    account_id, None if source is CLEAR else str(source)
                )
            if source_preview.changes:
                typer.echo(source_preview.message(), err=True)
                if not yes:
                    if not get_terminal_policy().interactive:
                        raise UserError(
                            "Review this preview, then use --yes or an interactive terminal to confirm.",
                            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                        )
                    if not typer.confirm(
                        "Apply this investment source switch?", default=False, err=True
                    ):
                        typer.echo("Cancelled — nothing was changed.", err=True)
                        raise typer.Exit(0)
        with get_database(read_only=False) as db:
            settings, warnings = update_account_settings(
                db,
                account_id,
                actor="cli",
                verify_source_choice=source_preview.verify if source_preview else None,
                **diff,  # type: ignore[arg-type]  # dynamic settings_update kwargs
            )
            source_confirmation = (
                AccountService(db).investment_source_confirmation(account_id)
                if "investment_source_type" in diff
                else None
            )
    render_or_json(
        build_envelope(
            data=AccountSettingsPayload.from_settings(settings, warnings),
            actions=[source_confirmation] if source_confirmation else None,
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    summary_pairs = [
        ("Account", settings.account_name or UNNAMED_ACCOUNT_LABEL),
        ("Updated fields", ", ".join(sorted(diff))),
    ]
    if "investment_source_type" in diff:
        summary_pairs.append((
            "Investment source",
            source_confirmation or "every source",
        ))
    emit_human_result(
        compose_human_result(
            [build_summary(summary_pairs, title="Account settings updated")],
            disclosures=[str(w.get("message", w)) for w in warnings],
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


_RESOLVE_COLUMNS: list[tuple[str, Callable[[AccountResolutionItem], object]]] = [
    ("account", lambda m: m.account_name or UNNAMED_ACCOUNT_LABEL),
    ("handle", lambda m: m.handle),
    ("subtype", lambda m: m.account_subtype),
    ("institution", lambda m: m.institution_name),
    ("matched_on", lambda m: m.matched_on.replace("_", " ")),
    ("confidence", lambda m: Decimal(str(m.confidence)).quantize(Decimal("0.001"))),
    ("account_id", lambda m: m.account_id),
]
_RESOLVE_DEFAULT = ("account", "handle", "subtype", "institution", "confidence")


@app.command("resolve")
def accounts_resolve(
    query: str = typer.Argument(
        ..., help="Part of an account's name, or its account number"
    ),
    limit: int = typer.Option(
        5,
        "--limit",
        "-n",
        min=1,
        help="Maximum number of candidates to return",
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Search accounts by free text or account number and rank the candidates.

    Fuzzy-matches against account_name, account_subtype, and institution_name.
    An account number matches exactly; when MoneyBin holds only an account's
    last four digits, it is listed as a possible match on those.
    Commands that take an account need its exact name, handle or id; use this
    when you only remember roughly what it is called. ``--wide`` adds the
    account_id.
    """
    with handle_cli_errors(
        cli_actor="accounts_resolve", payload_type=AccountResolvePayload
    ):
        with get_database(read_only=True) as db:
            ranked = AccountService(db).resolve(query=query).matches
    payload = AccountResolvePayload(matches=ranked[:limit])

    # No explicit sensitivity: AccountResolvePayload carries
    # ACCOUNT_IDENTIFIER (CRITICAL), and render_or_json derives the real
    # tier via derive_log_sensitivity. A literal "low" here understates it
    # at the call site even though the emitted value is corrected.
    render_or_json(
        build_envelope(
            data=payload, total_count=len(ranked), returned_count=len(payload.matches)
        ),
        output,
        cli_actor="accounts_resolve",
    )
    if output == OutputFormat.JSON:
        return

    if not payload.matches:
        policy = get_terminal_policy(no_pager=no_pager)
        emit_human_result(
            compose_human_result(
                [
                    build_summary([
                        ("Account resolution", f"No accounts match '{query}'.")
                    ])
                ],
                disclosures=["Try: moneybin accounts list"],
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )
        return
    policy = get_terminal_policy(no_pager=no_pager)
    if not quiet and payload.matches[0].matched_on == "last_four":
        typer.echo(
            f"{policy.symbols.action} Matched on the last four digits only, which "
            "several accounts can share.",
            err=True,
        )
    view = column_view(
        _RESOLVE_COLUMNS, payload.matches, default=_RESOLVE_DEFAULT, wide=wide
    )
    emit_human_result(
        compose_human_result(
            [
                build_rows(
                    view.names,
                    view.rows,
                    numeric=("confidence",),
                    total_columns=view.total,
                    terminal=policy,
                )
            ],
            disclosures=(
                [f"Showing {len(payload.matches):,} of {len(ranked):,} matches."]
                if len(ranked) > len(payload.matches)
                else []
            ),
        ),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
        wide=wide,
    )


app.add_typer(balance.app, name="balance")
app.add_typer(links.app, name="links")
