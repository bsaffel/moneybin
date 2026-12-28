"""Rule management for categorization (list, apply, create, delete, resolve)."""

import json
from collections.abc import Sequence
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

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
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.protocol.envelope import build_envelope

if TYPE_CHECKING:
    from moneybin.services.categorization import RuleCreationResult


class MatchTypeChoice(StrEnum):
    """Mirrors `services.categorization._shared.MatchType` for Typer choice validation."""

    EXACT = "exact"
    CONTAINS = "contains"
    REGEX = "regex"


app = typer.Typer(
    help="Rule management (list, apply, create, delete, resolve conflicts)",
    no_args_is_help=True,
)


def _label(category: object, subcategory: object) -> str:
    """Render a category pair the way the rest of the surface shows it."""
    return f"{category} / {subcategory}" if subcategory else str(category)


@app.command("list")
def rules_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Display all active categorization rules."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors(cli_actor="rules_list"):
        with get_database(read_only=True) as db:
            rows = [
                row
                for row in CategorizationService(db).queries.list_rules().rules
                if row.is_active
            ]

    rules = [
        {
            "rule_id": row.rule_id,
            "name": row.name,
            "merchant_pattern": row.merchant_pattern,
            "match_type": row.match_type,
            "category": row.category,
            "subcategory": row.subcategory,
            "priority": row.priority,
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
        parts = [build_summary([("Result", "No active categorization rules.")])]
        disclosures = (
            "Next: moneybin transactions categorize rules create <name> --pattern <pattern> --category <category>",
        )
    else:
        parts = [
            build_summary(
                [("Active rules", f"{len(rows):,}")], title="Categorization rules"
            ),
            build_rows(
                ["rule id", "name", "pattern", "match", "category", "priority"],
                [
                    (
                        row.rule_id,
                        row.name,
                        row.merchant_pattern,
                        row.match_type,
                        _label(row.category, row.subcategory),
                        row.priority,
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
def rules_apply() -> None:
    """Run all active rules against uncategorized transactions."""
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors():
        with get_database(read_only=False) as db:
            result = CategorizationService(db).categorize_run(methods=["rules"])
            applied = result["total_applied"]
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


def _warn_rule_create_rows(
    result: "RuleCreationResult", *, carry: Sequence[str] = ()
) -> None:
    """Report each failed and each refused row on stderr.

    Per-row warnings always surface — they're diagnostic, not informational —
    so neither takes `quiet`. Both go to stderr through `render_note` rather
    than the logger: each names the rule its author named, and the log pipeline
    persists to disk.

    The exact-match rerun carries the refused row's own scoping
    (`account`, amount bounds, a non-default `priority`), read from the
    row itself so a `--from-file` batch keeps each rule's constraints, plus
    ``carry`` — the caller's command-level flags (`--reapply`) — so the
    suggested command creates the rule that was refused, not a broader one:
    an account-scoped proposal must not come back account-agnostic.
    """
    for err in result.error_details:
        render_note(
            f"Attention: {err.get('name', '(unknown)')}: {err.get('reason', 'failed')}",
            warn=True,
        )
        pattern = err.get("merchant_pattern")
        category = err.get("category")
        if pattern is not None and category is not None:
            args: list[object] = [
                "transactions",
                "categorize",
                "rules",
                "create",
                err.get("name", ""),
                "--pattern",
                pattern,
                "--category",
                category,
            ]
            subcategory = err.get("subcategory")
            if subcategory:
                args.extend(["--subcategory", subcategory])
            args.extend(["--match-type", "exact"])
            if account := err.get("account"):
                args.extend(["--account", account])
            if min_amount := err.get("min_amount"):
                args.extend(["--min-amount", min_amount])
            if max_amount := err.get("max_amount"):
                args.extend(["--max-amount", max_amount])
            if (priority := err.get("priority")) and priority != "100":
                args.extend(["--priority", priority])
            args.extend(carry)
            render_note(
                f"› Rerun with an exact match: {generated_cli_command(*args)}",
                warn=True,
            )
    for conflict in result.conflict_details:
        render_note(f"Attention: {conflict.name}: {conflict.reason}", warn=True)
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
        help="Apply newly-created rules to uncategorized rows after insert",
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
    Batch: pass --from-file pointing at a JSON list of rule dicts.

    A 'contains' rule whose pattern is too short to discriminate is refused
    unless --allow-broad is passed — see --allow-broad help.
    """
    # defer import; CLI cold-start hygiene
    from moneybin.services.categorization import (
        CategorizationService,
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
            )
        result.merge_parse_errors(parse_errors)
        # The command-level flag a refused rule's exact-match rerun keeps. Its
        # scoping (account, amounts, priority) rides on the refused row itself,
        # so a --from-file batch keeps each rule's own.
        carry: list[str] = ["--reapply"] if reapply else []
        if output == OutputFormat.JSON and result.conflicts > 0 and result.created == 0:
            # An error promises the call changed nothing. This batch routes
            # each row independently, so one call can create a rule *and*
            # refuse another; only a batch that wrote nothing fails, and
            # `data.conflicts` reports the refusals either way. Text mode prints
            # the receipt below instead, the same one a short-pattern refusal gets.
            #
            # The notes go out first: the refusal below names no rule — a rule
            # name is its author's text —
            # so they carry the conflict id the resolve command needs.
            _warn_rule_create_rows(result, carry=carry)
            raise UserError(
                "A rule in this batch matches the same transactions as an "
                "active rule and assigns a different category.",
                code=error_codes.TAXONOMY_RULE_CONFLICT,
                details={"conflict_ids": list(result.conflict_ids)},
            )

    if output == OutputFormat.JSON:
        actions = [
            "Use `moneybin transactions categorize rules list` to review all rules"
        ]
        if result.conflicts:
            actions.insert(
                0,
                "Use `moneybin review list --type rule-conflicts` to see the "
                "refused rule(s) and decide",
            )
        payload = result.to_payload()
        envelope = build_envelope(
            data=payload,
            sensitivity="low",
            # No total_count: this is a completed, non-paginated write, not a
            # partial page. len(rules) counts the submitted batch, not "how
            # many more exist" — pairing it with total_count made has_more=True
            # whenever a rule was skipped/refused rather than written (MB-175
            # review, matches the MCP tool's fix).
            returned_count=len(payload.rule_ids),
            actions=actions,
        )
        render_or_json(envelope, output, cli_actor="rules_create")
    else:
        policy = get_terminal_policy()
        refused = bool(result.skipped or result.conflicts)
        if result.created > 0 and not refused:
            title = f"{policy.symbols.success} Rules created"
        elif result.created > 0:
            title = f"{policy.symbols.attention} Rules partially created"
        elif not refused and result.existing > 0:
            # Every submitted rule already exists and nothing was refused:
            # re-running the same create is an idempotent success, not a
            # failure, and the command exits 0.
            title = f"{policy.symbols.success} Rules already exist"
        else:
            # Every proposed rule was refused, or the batch was empty.
            title = f"{policy.symbols.failure} No rules created"
        summary_pairs: list[tuple[str, str | int]] = [
            ("Created", result.created),
            ("Existing", result.existing),
            ("Skipped", result.skipped),
            ("Conflicts", result.conflicts),
        ]
        if result.recategorized is not None:
            summary_pairs.append((
                "Recategorized",
                f"{result.recategorized:,} rows (every active rule, not just this one)",
            ))
        emit_human_result(
            compose_human_result([build_summary(summary_pairs, title=title)]),
            policy=policy,
            finite_read=False,
            receipt=True,
        )

    _warn_rule_create_rows(result, carry=carry)

    if result.skipped > 0 or result.conflicts > 0:
        raise typer.Exit(1)


@app.command("delete")
def rules_delete(
    rule_id: str = typer.Argument(..., help="Rule ID to deactivate (soft-delete)"),
    reapply: bool = typer.Option(
        False,
        "--reapply",
        help="Re-evaluate transactions previously categorized by this rule",
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Soft-delete (deactivate) a categorization rule by ID.

    The rule remains in the database with is_active=false. Use --reapply to
    strip categorizations written by this rule and re-evaluate those rows
    against remaining active matchers.
    """
    # defer import; CLI cold-start hygiene
    from moneybin.services.categorization import (
        CategorizationService,
    )

    with handle_cli_errors(cli_actor="rules_delete"):
        with get_database(read_only=False) as db:
            deactivated = CategorizationService(db).deactivate_rule(
                rule_id, reapply=reapply, actor="cli"
            )
        if not deactivated:
            raise UserError(
                f"Rule {rule_id} not found", code=error_codes.TAXONOMY_RULE_NOT_FOUND
            )

    if output == OutputFormat.JSON:
        render_or_json(
            build_envelope(
                data={"rule_id": rule_id, "action": "deactivated"},
                sensitivity="low",
            ),
            output,
            cli_actor="rules_delete",
        )
        return

    emit_human_result(
        compose_human_result([
            build_summary(
                [("Rule ID", rule_id), ("Action", "Deactivated")], title="Rule deleted"
            )
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
