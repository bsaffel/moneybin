"""Merchant mapping management (list, create, set, delete) and link-review subgroup."""

from typing import TYPE_CHECKING, Any

import typer

from moneybin import error_codes
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_rows, build_summary, compose_human_result
from moneybin.cli.utils import (
    abort_cli_error,
    generated_cli_command,
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.privacy.payloads.categories import MerchantWritePayload
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.vocabulary import CategorizationMatchType

from . import links

if TYPE_CHECKING:
    from moneybin.services.categorization.applier import TaxonomyTargetPlanItem

app = typer.Typer(
    help="Merchant mappings management",
    no_args_is_help=True,
)
app.add_typer(links.app, name="links")


@app.command("list")
def merchants_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List all merchant mappings."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            payload = CategorizationService(db).queries.list_merchants()

    envelope = build_envelope(data=payload, sensitivity="medium")
    render_or_json(envelope, output, cli_actor="merchants_list")
    if output == OutputFormat.JSON:
        return
    policy = get_terminal_policy(no_pager=no_pager)
    parts: list[object] = [
        build_summary(
            [("Mappings", f"{len(payload.merchants):,}")], title="Merchant mappings"
        )
    ]
    if payload.merchants:
        parts.append(
            build_rows(
                [
                    "merchant id",
                    "canonical name",
                    "pattern",
                    "category id",
                    "category",
                ],
                [
                    (
                        row.merchant_id,
                        row.canonical_name,
                        row.raw_pattern or "-",
                        row.category_id or "-",
                        " / ".join(
                            part for part in (row.category, row.subcategory) if part
                        )
                        or "-",
                    )
                    for row in payload.merchants
                ],
                terminal=policy,
            )
        )
    else:
        parts.append(build_summary([("Result", "No merchant mappings found.")]))
    disclosures = (
        ()
        if payload.merchants or quiet
        else ("Next: moneybin transactions categorize run --methods merchants",)
    )
    emit_human_result(
        compose_human_result(parts, disclosures=disclosures),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("create")
def merchants_create(
    pattern: str = typer.Argument(..., help="Merchant name pattern"),
    canonical_name: str = typer.Argument(..., help="Canonical merchant name"),
    default_category: str | None = typer.Option(
        None, "--default-category", help="Default category for this merchant"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Create a merchant mapping."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors():
        with get_database(read_only=False) as db:
            merchant_id = CategorizationService(db).create_merchant(
                pattern,
                canonical_name,
                match_type="contains",
                category=default_category,
                created_by="user",
                actor="cli",
            )
    if output == OutputFormat.JSON:
        render_or_json(
            build_envelope(
                data=MerchantWritePayload(
                    merchant_id=merchant_id,
                    action="created",
                )
            ),
            output,
            cli_actor="merchants_create",
        )
        return
    emit_human_result(
        compose_human_result([
            build_summary(
                [
                    ("Merchant ID", merchant_id),
                    ("Pattern", pattern),
                    ("Canonical name", canonical_name),
                    ("Default category", default_category or "-"),
                ],
                title="Merchant mapping created",
            )
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


def _emit_write(
    merchant_id: str,
    action: str,
    rows: list[tuple[str, str]],
    output: OutputFormat,
    *,
    cli_actor: str,
) -> None:
    """Report one changed (or unchanged) mapping, with its undo command.

    Call inside the write's ``handle_cli_errors`` block, which owns the
    operation id that undo needs.
    """
    from moneybin.services.mutation_context import current_operation_id

    hints = (
        []
        if action == "unchanged"
        else [
            "Undo with: "
            + generated_cli_command("system", "audit", "undo", current_operation_id())
        ]
    )

    def _text(_: ResponseEnvelope[Any]) -> None:
        emit_human_result(
            compose_human_result(
                [
                    build_summary(
                        [("Merchant ID", merchant_id), *rows],
                        title=f"Merchant mapping {action}",
                    )
                ],
                disclosures=hints,
            ),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )

    render_or_json(
        build_envelope(
            data=MerchantWritePayload(merchant_id=merchant_id, action=action),
            actions=hints,
        ),
        output,
        render_fn=_text,
        cli_actor=cli_actor,
    )


def _stored_mapping(item: "TaxonomyTargetPlanItem") -> list[tuple[str, str]]:
    """Label the stored mapping a planned write would change."""
    before = item.before_state
    if before is None:
        raise UserError(
            "Merchant mapping not found.",
            code=error_codes.MUTATION_NOT_FOUND,
            hint=f"List mappings with '{generated_cli_command('merchants', 'list')}'.",
        )
    category = " / ".join(
        str(part) for part in (before["category"], before["subcategory"]) if part
    )
    return [
        ("Pattern", str(before["raw_pattern"] or "-")),
        ("Match type", str(before["match_type"])),
        ("Canonical name", str(before["canonical_name"])),
        ("Default category", category or "-"),
    ]


@app.command("set")
def merchants_set(
    merchant_id: str = typer.Argument(
        ..., help="Merchant ID, from `moneybin merchants list`"
    ),
    pattern: str | None = typer.Option(
        None, "--pattern", help="Transaction text to match"
    ),
    canonical_name: str | None = typer.Option(
        None, "--canonical-name", help="Merchant name to show"
    ),
    match_type: CategorizationMatchType | None = typer.Option(
        None, "--match-type", help="How the pattern is matched"
    ),
    default_category: str | None = typer.Option(
        None,
        "--default-category",
        help="Default category; drops the old subcategory unless you give one",
    ),
    default_subcategory: str | None = typer.Option(
        None, "--default-subcategory", help="Default subcategory"
    ),
    clear_default_category: bool = typer.Option(
        False, "--clear-default-category", help="Remove the default category"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Change a merchant mapping. Fields you leave out stay as they are.

    Transactions already matched show a new name at once. A new pattern, match
    type or category applies only to transactions categorized from now on.
    """
    from moneybin.services.categorization import CategorizationService
    from moneybin.services.categorization.applier import MerchantStateTarget

    if clear_default_category and (default_category or default_subcategory):
        raise typer.BadParameter(
            "--clear-default-category cannot be combined with a new default category"
        )
    fields = {
        "raw_pattern": pattern,
        "canonical_name": canonical_name,
        "match_type": match_type,
        "category": default_category,
        "subcategory": default_subcategory,
    }
    omitted = {name for name, value in fields.items() if value is None}
    if clear_default_category:
        omitted -= {"category", "subcategory"}
    if len(omitted) == len(fields):
        raise typer.BadParameter("Give at least one field to change")
    target = MerchantStateTarget(
        state="present",
        merchant_id=merchant_id,
        omitted=frozenset(omitted),
        **fields,
    )
    with handle_cli_errors(cli_actor="merchants_set"):
        with get_database(read_only=False) as db:
            service = CategorizationService(db)
            changed = bool(service.applier.plan_taxonomy_targets([target]).changed)
            if changed:
                service.apply_taxonomy_targets([target], actor="cli")
            # Planned again after the write, so the receipt shows what is stored.
            stored = _stored_mapping(
                service.applier.plan_taxonomy_targets([target]).items[0]
            )
        _emit_write(
            merchant_id,
            "updated" if changed else "unchanged",
            stored,
            output,
            cli_actor="merchants_set",
        )


@app.command("delete")
def merchants_delete(
    merchant_id: str = typer.Argument(
        ..., help="Merchant ID, from `moneybin merchants list`"
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
    output: OutputFormat = output_option,
) -> None:
    """Delete a merchant mapping, after asking.

    Transactions it matched keep their category and go back to showing the
    merchant name from their source.
    """
    from moneybin.services.categorization import CategorizationService
    from moneybin.services.categorization.applier import MerchantStateTarget

    target = MerchantStateTarget(state="absent", merchant_id=merchant_id)
    if not yes and (
        output == OutputFormat.JSON or not get_terminal_policy().interactive
    ):
        abort_cli_error(
            UserError(
                "Explicit confirmation is required.",
                code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                hint="Re-run with --yes after reviewing the requested change.",
            ),
            output=output,
            exit_code=2,
            cli_actor="merchants_delete",
            payload_type=MerchantWritePayload,
        )
    with handle_cli_errors(cli_actor="merchants_delete"):
        with get_database(read_only=True) as db:
            stored = _stored_mapping(
                CategorizationService(db)
                .applier.plan_taxonomy_targets([target])
                .items[0]
            )
    if not yes:
        labels = dict(stored)
        if not typer.confirm(
            f"Delete the mapping from {labels['Pattern']!r} to "
            f"{labels['Canonical name']!r}?"
        ):
            emit_human_result(
                compose_human_result([
                    build_summary(
                        [("Saved state", "Merchant mapping was not deleted")],
                        title="Merchant mapping deletion cancelled",
                    )
                ]),
                policy=get_terminal_policy(),
                finite_read=False,
                receipt=True,
            )
            raise typer.Exit(0)
    with handle_cli_errors(cli_actor="merchants_delete"):
        with get_database(read_only=False) as db:
            CategorizationService(db).apply_taxonomy_targets([target], actor="cli")
        _emit_write(
            merchant_id, "deleted", stored, output, cli_actor="merchants_delete"
        )
