"""Rule management for categorization (list, apply, create, set, delete)."""

import json
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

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
    render_note,
)
from moneybin.cli.utils import (
    abort_cli_error,
    generated_cli_command,
    get_terminal_policy,
    handle_cli_errors,
    parse_cli_decimal,
    require_confirmation,
)
from moneybin.database import get_database
from moneybin.privacy.payloads.categorize import (
    CategorizationRulesSetPayload,
    CategorizeRunPayload,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.mutation_context import current_operation_id

if TYPE_CHECKING:
    from moneybin.services.categorization import RuleCreationResult, RuleStateChange


class MatchTypeChoice(StrEnum):
    """Mirrors `services.categorization._shared.MatchType` for Typer choice validation."""

    EXACT = "exact"
    CONTAINS = "contains"
    REGEX = "regex"


app = typer.Typer(
    help="Rule management (list, apply, create, switch on or off, delete)",
    no_args_is_help=True,
)


def _label(category: object, subcategory: object) -> str:
    """Render a category pair the way the rest of the surface shows it."""
    return f"{category} / {subcategory}" if subcategory else str(category)


@app.command("list")
def rules_list(
    include_inactive: bool = typer.Option(
        False, "--include-inactive", help="Include rules that are switched off."
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Display active categorization rules, and switched-off ones on request."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors(cli_actor="rules_list"):
        with get_database(read_only=True) as db:
            rows = CategorizationService(db).queries.list_rule_snapshots(
                active=None if include_inactive else True
            )

    rules = [
        {
            "rule_id": row.rule_id,
            "name": row.name,
            "merchant_pattern": row.merchant_pattern,
            "match_type": row.match_type,
            "category": row.category,
            "subcategory": row.subcategory,
            "priority": row.priority,
            "is_active": row.is_active,
        }
        for row in rows
    ]
    render_or_json(
        build_envelope(data=rules, sensitivity="low"),
        output,
        cli_actor="rules_list",
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    if not rows:
        empty = (
            "categorization rules."
            if include_inactive
            else "active categorization rules."
        )
        parts = [build_summary([("Result", f"No {empty}")])]
        disclosures = (
            "Next: moneybin transactions categorize rules create <name> --pattern <pattern> --category <category>",
        )
    else:
        active_count = sum(bool(row.is_active) for row in rows)
        counts = [("Active rules", f"{active_count:,}")]
        columns = ["rule id", "name", "pattern", "match", "category", "priority"]
        if include_inactive:
            counts.append(("Inactive rules", f"{len(rows) - active_count:,}"))
            columns.append("status")
        parts = [
            build_summary(counts, title="Categorization rules"),
            build_rows(
                columns,
                [
                    (
                        row.rule_id,
                        row.name,
                        row.merchant_pattern,
                        row.match_type,
                        _label(row.category, row.subcategory),
                        row.priority,
                        *(
                            ["active" if row.is_active else "inactive"]
                            if include_inactive
                            else []
                        ),
                    )
                    for row in rows
                ],
                numeric=("priority",),
                terminal=policy,
            ),
        ]
        disclosures = ()
    emit_human_result(
        compose_human_result(parts, disclosures=disclosures),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("apply")
def rules_apply(output: OutputFormat = output_option) -> None:
    """Run all active rules against uncategorized transactions."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors(payload_type=CategorizeRunPayload):
        with get_database(read_only=False) as db:
            result = CategorizationService(db).categorize_run(methods=["rules"])
    applied = result["total_applied"]
    render_or_json(
        build_envelope(
            data=CategorizeRunPayload(
                applied_by_method=result["applied_by_method"], total_applied=applied
            )
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    emit_human_result(
        compose_human_result([
            build_summary(
                [("Categorized", f"{applied:,}"), ("Method", "rules")],
                title="Rule application complete",
            )
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


def _warn_refused_rules(result: "RuleCreationResult") -> None:
    """Name each refused rule on stderr, even under ``--quiet``.

    Not through the logger: a rule's name is its author's text, and the log
    pipeline persists to disk.
    """
    for problem in result.problems:
        render_note(f"Attention: {problem['name']}: {problem['reason']}", warn=True)
    for conflict in result.conflicts:
        render_note(f"Attention: {conflict.proposed_name}: {conflict.why()}", warn=True)
        decide = generated_cli_command(
            "review", "decide", "--type", "rule-conflicts", conflict.conflict_id
        )
        render_note(f"› Decide it: {decide} replace", warn=True)
        render_note(f"› Or: {decide} reprioritize --priority <N>", warn=True)
        render_note(f"› Or: {decide} cancel", warn=True)


@app.command("create")
def rules_create(
    name: str | None = typer.Argument(
        None, help="Rule name (omit when --from-file is used)"
    ),
    pattern: str | None = typer.Option(
        None, "--pattern", help="Merchant pattern to match"
    ),
    category: str | None = typer.Option(None, "--category", help="Target category"),
    subcategory: str | None = typer.Option(
        None, "--subcategory", help="Optional target subcategory"
    ),
    match_type: MatchTypeChoice | None = typer.Option(
        None, "--match-type", help="Pattern match strategy (default: contains)"
    ),
    priority: int | None = typer.Option(
        None, "--priority", help="Lower runs first (default: 100)"
    ),
    min_amount: str | None = typer.Option(
        None, "--min-amount", help="Match only amounts at or above this decimal"
    ),
    max_amount: str | None = typer.Option(
        None, "--max-amount", help="Match only amounts at or below this decimal"
    ),
    account: str | None = typer.Option(
        None, "--account", help="Restrict to one account: name, handle or id"
    ),
    from_file: Path | None = typer.Option(
        None, "--from-file", help="JSON file with a list of rule dicts"
    ),
    reapply: bool = typer.Option(
        False,
        "--reapply",
        help="Apply the saved rules to uncategorized rows right away",
    ),
    allow_broad: bool = typer.Option(
        False,
        "--allow-broad",
        help=(
            "Allow a 'contains' rule whose pattern is too short to "
            "discriminate (e.g. 'TO', which matches STORE/AUTO/TOTAL). "
            "Without this flag such rules are refused, not created."
        ),
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Create one or more categorization rules.

    Single rule: pass NAME positionally with --pattern and --category.
    Batch: pass --from-file pointing at a JSON list of rule dicts. If any rule
    is refused, nothing is saved and every problem is listed.

    A 'contains' rule whose pattern is too short to discriminate is refused
    unless --allow-broad is passed — see --allow-broad help.
    """
    # defer import; CLI cold-start hygiene
    from moneybin.services.categorization import (
        CategorizationService,
        is_unselective_contains,
        validate_rule_items,
    )

    if from_file is not None:
        single_rule_flags = {
            "NAME": name,
            "--pattern": pattern,
            "--category": category,
            "--subcategory": subcategory,
            "--match-type": match_type,
            "--priority": priority,
            "--min-amount": min_amount,
            "--max-amount": max_amount,
            "--account": account,
        }
        conflicting = [
            flag for flag, val in single_rule_flags.items() if val is not None
        ]
        if conflicting:
            raise typer.BadParameter(
                f"--from-file is mutually exclusive with single-rule flags: "
                f"{', '.join(conflicting)}"
            )
        try:
            with from_file.open(encoding="utf-8") as f:
                loaded = json.load(f)
        except FileNotFoundError as e:
            abort_cli_error(
                e,
                output=output,
                exit_code=2,
                cli_actor="rules_create",
                message=f"File not found: {from_file}",
            )
        except json.JSONDecodeError as e:
            abort_cli_error(
                e,
                output=output,
                exit_code=1,
                cli_actor="rules_create",
                message=f"Invalid JSON in {from_file}: {e}",
            )
        except OSError as e:
            # PermissionError, IsADirectoryError, broken-mount OSError, etc.
            abort_cli_error(
                e,
                output=output,
                exit_code=2,
                cli_actor="rules_create",
                message=f"Cannot read {from_file}: {e}",
            )
        if not isinstance(loaded, list):
            raise typer.BadParameter(
                "--from-file must point at a JSON list of rule dicts"
            )
        rules: list[dict[str, object]] = loaded
    else:
        if not (name and pattern and category):
            raise typer.BadParameter(
                "Single-rule mode requires NAME + --pattern + --category, "
                "or use --from-file for batch."
            )
        rules = [
            {
                "name": name,
                "merchant_pattern": pattern,
                "category": category,
                "subcategory": subcategory,
                "match_type": (match_type or MatchTypeChoice.CONTAINS).value,
                "priority": priority if priority is not None else 100,
                "min_amount": parse_cli_decimal(
                    min_amount, "--min-amount", cli_actor="rules_create"
                )
                if min_amount is not None
                else None,
                "max_amount": parse_cli_decimal(
                    max_amount, "--max-amount", cli_actor="rules_create"
                )
                if max_amount is not None
                else None,
                "account": account,
            }
        ]

    with handle_cli_errors(cli_actor="rules_create"):
        validated, parse_errors = validate_rule_items(rules)
        with get_database(read_only=False) as db:
            result = CategorizationService(db).create_rules(
                validated,
                reapply=reapply,
                created_by="user",
                actor="cli",
                allow_broad=allow_broad,
                problems=parse_errors,
            )
        if output == OutputFormat.JSON:
            if result.refused:
                # The refusal names no rule in a conflict, so these notes go first.
                _warn_refused_rules(result)
                raise result.refusal_error()
            payload = result.to_payload()
            render_or_json(
                build_envelope(
                    data=payload,
                    sensitivity="low",
                    returned_count=len(payload.rule_ids),
                    actions=[
                        "Use `moneybin transactions categorize rules list` "
                        "to review all rules"
                    ],
                ),
                output,
                cli_actor="rules_create",
            )
            return

    policy = get_terminal_policy()
    counts: list[tuple[str, str | int]]
    if result.refused:
        title = f"{policy.symbols.failure} No rules saved"
        counts = [
            ("Submitted", len(rules)),
            ("Refused", len(result.problems) + len(result.conflicts)),
        ]
    else:
        if result.created:
            title = f"{policy.symbols.success} Rules created"
        elif result.updated:
            title = f"{policy.symbols.success} Rules updated"
        elif result.existing:
            title = f"{policy.symbols.success} Rules already exist"
        else:
            title = f"{policy.symbols.failure} No rules created"
        counts = [
            ("Created", result.created),
            ("Updated", result.updated),
            ("Existing", result.existing),
        ]
        if result.recategorized is not None:
            counts.append((
                "Recategorized",
                f"{result.recategorized:,} rows (every active rule, not just this one)",
            ))
    emit_human_result(
        compose_human_result([build_summary(counts, title=title)]),
        policy=policy,
        finite_read=False,
        receipt=True,
    )
    if not result.refused:
        return
    _warn_refused_rules(result)
    if (
        name
        and pattern
        and category
        and not allow_broad
        and is_unselective_contains(pattern, str(rules[0]["match_type"]))
    ):
        rerun: list[object] = ["transactions", "categorize", "rules", "create", name]
        for flag, value in (
            ("--pattern", pattern),
            ("--category", category),
            ("--subcategory", subcategory),
            ("--match-type", "exact"),
            ("--account", account),
            ("--min-amount", min_amount),
            ("--max-amount", max_amount),
            ("--priority", priority),
        ):
            if value is not None:
                rerun.extend([flag, value])
        if reapply:
            rerun.append("--reapply")
        render_note(
            f"› Rerun with an exact match: {generated_cli_command(*rerun)}", warn=True
        )
    raise typer.Exit(1)


@app.command("set")
def rules_set(
    rule_id: str = typer.Argument(..., help="Rule ID or name"),
    is_active: bool = typer.Option(
        ..., "--active/--inactive", help="Switch the rule on or off"
    ),
    reapply: bool = typer.Option(
        False,
        "--reapply",
        help=(
            "Categorize again right away: with --inactive, clear what this rule "
            "categorized and run the remaining rules"
        ),
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Switch a categorization rule on or off. The rule is kept either way.

    Transactions the rule already categorized keep their category unless you
    pass --reapply. To remove a rule for good, use `rules delete`.
    """
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors(
        cli_actor="rules_set", payload_type=CategorizationRulesSetPayload
    ):
        with get_database(read_only=False) as db:
            change = CategorizationService(db).set_rule_state(
                rule_id,
                "present" if is_active else "inactive",
                reapply=reapply,
                actor="cli",
            )
        operation_id = current_operation_id()

    switched = "on" if is_active else "off"
    _render_rule_state(
        change,
        operation_id,
        output,
        cli_actor="rules_set",
        title=f"Rule switched {switched}"
        if change.result.changed
        else f"Rule already {switched}",
        status="active" if is_active else "inactive",
    )


@app.command("delete")
def rules_delete(
    rule_id: str = typer.Argument(..., help="Rule ID or name"),
    reapply: bool = typer.Option(
        False,
        "--reapply",
        help=(
            "Categorize again right away: clear what this rule categorized and "
            "run the remaining rules"
        ),
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Delete a categorization rule for good, after asking.

    Transactions the rule already categorized keep their category unless you
    pass --reapply. The receipt names the command that undoes the deletion. To
    stop a rule but keep it, use `rules set --inactive`.
    """
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors(
        cli_actor="rules_delete", payload_type=CategorizationRulesSetPayload
    ):
        # Ask with the database closed: a write connection held through the
        # prompt would block every other writer.
        with get_database(read_only=True) as db:
            rule = CategorizationService(db).find_rule(rule_id)
        effect = (
            "Transactions it categorized will be categorized again by the "
            "remaining rules."
            if reapply
            else "Transactions it categorized keep their category."
        )
        if not require_confirmation(
            yes=yes,
            output=output,
            prompt=f"Delete rule {rule.name} ({rule.rule_id}) for good? {effect}",
        ):
            typer.echo("Delete cancelled.", err=True)
            raise typer.Exit(0)
        with get_database(read_only=False) as db:
            change = CategorizationService(db).set_rule_state(
                rule.rule_id, "absent", reapply=reapply, actor="cli"
            )
        operation_id = current_operation_id()

    _render_rule_state(
        change,
        operation_id,
        output,
        cli_actor="rules_delete",
        title="Rule deleted",
        status="deleted for good",
    )


def _render_rule_state(
    change: "RuleStateChange",
    operation_id: str,
    output: OutputFormat,
    *,
    cli_actor: str,
    title: str,
    status: str,
) -> None:
    """Render one rule-state receipt, with the undo command if anything changed."""
    undo = (
        [f"Undo with: moneybin system audit undo {operation_id}"]
        if change.result.changed or change.recategorized
        else []
    )
    summary = [("Rule ID", str(change.result.rule_id)), ("Status", status)]
    if change.recategorized:
        summary.append(("Transactions", "categorized again"))
    render_or_json(
        build_envelope(
            data=CategorizationRulesSetPayload(
                results=[change.result], operation_id=operation_id
            ),
            actions=undo,
        ),
        output,
        cli_actor=cli_actor,
    )
    if output == OutputFormat.JSON:
        return
    emit_human_result(
        compose_human_result(
            [build_summary(summary, title=title)],
            disclosures=undo,
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
