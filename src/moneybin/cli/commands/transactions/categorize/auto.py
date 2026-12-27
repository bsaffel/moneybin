"""Auto-rule health and the active auto-rules."""

from typing import cast

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import (
    build_rows,
    build_summary,
    compose_human_result,
)
from moneybin.cli.utils import (
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.privacy.payloads.categorize import (
    AutoRuleRow,
    AutoRulesPayload,
)
from moneybin.protocol.envelope import build_envelope

app = typer.Typer(
    help="Rules created from accepted suggestions",
    no_args_is_help=True,
)


@app.command("stats")
def stats(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # stats has no informational chatter; only data
    no_pager: bool = no_pager_option,
) -> None:
    """Show auto-rule health: active rules, pending proposals, transactions categorized."""
    from moneybin.services.auto_rule_service import AutoRuleService

    with handle_cli_errors(cli_actor="categorize_auto_stats"):
        with get_database(read_only=True) as db:
            result = AutoRuleService(db).stats()

    render_or_json(
        build_envelope(data=result),
        output,
        cli_actor="categorize_auto_stats",
    )
    if output == OutputFormat.JSON:
        return

    emit_human_result(
        compose_human_result([
            build_summary(
                [
                    ("Active auto-rules", f"{result.active_auto_rules:,}"),
                    ("Pending proposals", f"{result.pending_proposals:,}"),
                    (
                        "Transactions categorized",
                        f"{result.transactions_categorized:,}",
                    ),
                ],
                title="Auto-rule health",
            )
        ]),
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("rules")
def rules(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
    limit: int | None = typer.Option(
        None,
        "--limit",
        min=1,
        help="Maximum number of auto-rules to display (defaults to configured limit)",
    ),
) -> None:
    """List active auto-rules (rules with created_by='auto_rule')."""
    from moneybin.services.auto_rule_service import AutoRuleService

    with handle_cli_errors(cli_actor="categorize_auto_rules"):
        with get_database(read_only=True) as db:
            svc = AutoRuleService(db)
            active_rules = svc.list_active_rules(limit=limit)
            total = svc.count_active_rules()

    # `total` was a sibling key of `rules`; the envelope already has a slot
    # for "how many exist beyond this page", so it rides there instead.
    render_or_json(
        build_envelope(
            data=AutoRulesPayload(
                rules=[
                    AutoRuleRow(
                        rule_id=cast(str, r["rule_id"]),
                        merchant_pattern=cast(str | None, r["merchant_pattern"]),
                        match_type=cast(str | None, r["match_type"]),
                        category=cast(str | None, r["category"]),
                        subcategory=cast(str | None, r["subcategory"]),
                        priority=cast(int | None, r["priority"]),
                    )
                    for r in active_rules
                ]
            ),
            total_count=total,
            returned_count=len(active_rules),
        ),
        output,
        cli_actor="categorize_auto_rules",
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    if not active_rules:
        parts = [build_summary([("Result", "No active auto-rules.")])]
        disclosures = ("Next: moneybin review list --type auto-rules",)
    else:
        rule_rows: list[tuple[object, object, object, str, object]] = [
            (
                r["rule_id"],
                r["merchant_pattern"],
                r["match_type"],
                " / ".join(
                    str(part)
                    for part in (r["category"], r["subcategory"])
                    if part is not None
                ),
                r["priority"],
            )
            for r in active_rules
        ]
        parts = [
            build_summary(
                [("Active rules", f"{len(active_rules):,}")], title="Auto-rules"
            ),
            build_rows(
                ["rule id", "pattern", "match", "category", "priority"],
                rule_rows,
                numeric=("priority",),
                terminal=policy,
            ),
        ]
        disclosures = (
            (
                f"Showing {len(active_rules):,} of {total:,} active rules."
                if total > len(active_rules)
                else ""
            ),
        )
    emit_human_result(
        compose_human_result(parts, disclosures=tuple(d for d in disclosures if d)),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )
