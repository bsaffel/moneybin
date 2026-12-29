"""`moneybin review` — every suggestion that waits for a person.

Its queues are declared in ``moneybin.services.review_queues``.

Bare `moneybin review` prints counts and `--interactive` walks the items in a
terminal. `list` and `decide` do the same one command at a time, for any queue.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Never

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
)
from moneybin.cli.render import (
    Money,
    MoneyWithCurrency,
    build_rows,
    build_summary,
    compose_human_result,
)
from moneybin.cli.utils import (
    abort_cli_error,
    generated_cli_command,
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.errors import ErrorDetail, UserError
from moneybin.limits import RULE_PRIORITY_MAX, RULE_PRIORITY_MIN
from moneybin.protocol.envelope import build_envelope
from moneybin.services.review_queues import CLI_TYPE_HELP, REVIEW_QUEUES

from .review_answers import ANSWERS, Answer, save_answer

if TYPE_CHECKING:
    from moneybin.cli.commands.review_answers import SavedAnswer
    from moneybin.database import Database
    from moneybin.privacy.payloads.transactions import MatchPendingRow
    from moneybin.services.review_decisions_service import IdentityDecisionPlan

app = typer.Typer()

_QUEUES = {queue.cli_type: queue for queue in REVIEW_QUEUES}
_type_option = typer.Option(..., "--type", help=" | ".join(_QUEUES))


# What each answer needs besides its word, and what it may also take.
_NEEDS = {
    ("categorize", "accept"): "--into",
    ("account-links", "accept"): "--into",
    ("merchant-links", "accept"): "--into",
    ("security-links", "accept"): "--into",
    ("source-categories", "map"): "--into",
    ("source-categories", "new"): "--name",
    ("account-names", "rename"): "--name",
    ("rule-conflicts", "reprioritize"): "--priority",
}
_PLACEHOLDERS = {"--into": "id", "--name": "name", "--priority": "number"}
_MAY_TAKE = {
    ("account-links", "accept"): {"--keep-name", "--yes"},
    ("investment-matches", "accept"): {"--field-choice"},
    ("auto-rules", "accept"): {"--allow-broad"},
}
# Answers that would mean something different for each item.
_ONE_AT_A_TIME = {
    ("account-links", "accept"),
    ("account-names", "rename"),
    ("source-categories", "new"),
    ("investment-matches", "accept"),
    ("investment-matches", "reject"),
}
_ALL = {("matches", "accept"), ("auto-rules", "accept"), ("auto-rules", "reject")}


def _answer_words(type_: str) -> list[str]:
    """A queue's answers, each with the option it cannot do without."""
    words: list[str] = []
    for choice in ANSWERS[type_]:
        needed = _NEEDS.get((type_, choice.value))
        words.append(
            choice.value
            if needed is None
            else f"{choice.value} {needed} <{_PLACEHOLDERS[needed]}>"
        )
    return words


_ANSWER_HELP = "; ".join(
    f"{type_}: {', '.join(_answer_words(type_))}" for type_ in ANSWERS
)


@app.callback(invoke_without_command=True)
def review_command(
    ctx: typer.Context,
    type_: str = typer.Option(
        "all",
        "--type",
        help=CLI_TYPE_HELP,
    ),
    status: bool = typer.Option(
        False, "--status", help="Show queue counts (the default)"
    ),
    interactive: bool = typer.Option(
        False,
        "--interactive",
        help="Review pending items with explicit decisions, skip, or quit",
    ),
    limit: int = typer.Option(50, "--limit", help="Cap items per session"),
    no_pager: bool = no_pager_option,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Pending counts across all review queues.

    One sweep answers "what needs my attention?" across all review domains.
    Optional suggestions, such as automatic rules, are counted apart.
    Use --type to filter to a specific queue and --interactive to decide the
    items of any queue one at a time.

    `moneybin review list` shows what is waiting in one queue, and `moneybin
    review decide` answers it without prompting.
    """
    if ctx.invoked_subcommand is not None:
        return
    if type_ != "all" and type_ not in _QUEUES:
        raise typer.BadParameter(
            f"--type must be one of {sorted(['all', *_QUEUES])}, got {type_!r}"
        )
    if status and interactive:
        raise typer.BadParameter("--status and --interactive are different modes")
    if not interactive:
        _print_status(type_, output, no_pager=no_pager, quiet=quiet)
        return
    if limit < 1:
        raise typer.BadParameter("--limit must be at least 1", param_hint="--limit")
    policy = get_terminal_policy(no_pager=True)
    if output != OutputFormat.TEXT or not policy.interactive:
        raise typer.BadParameter(
            "--interactive requires a terminal and text output; use 'moneybin "
            "review list' and 'moneybin review decide' in scripts."
        )
    from moneybin.cli.commands.interactive_review import run_review

    run_review(type_, limit, policy)


def _print_status(
    type_: str, output: OutputFormat, *, no_pager: bool, quiet: bool
) -> None:
    from moneybin.services.review_service import ReviewService

    with handle_cli_errors(cli_actor="review"):
        with get_database(read_only=True) as db:
            s = ReviewService(db).status()

    # Subset per --type filter so the JSON shape matches the documented
    # per-type contract.
    if type_ == "all":
        data: object = {
            **s.by_field(),
            "total": s.total,
            "suggestions": s.suggestions,
        }
    else:
        data = {_QUEUES[type_].count_field: s.counts[_QUEUES[type_].kind]}
    render_or_json(
        build_envelope(data=data, sensitivity="low"),
        output,
        cli_actor="review",
    )
    if output == OutputFormat.JSON:
        return

    selected = [queue for queue in REVIEW_QUEUES if type_ in ("all", queue.cli_type)]
    pairs: list[tuple[str, str | int]] = [
        (queue.label, s.counts[queue.kind])
        for queue in selected
        if type_ != "all" or not queue.is_suggestion
    ]
    if type_ == "all":
        pairs.append(("Total", s.total))
    interactive = generated_cli_command("review", "--interactive")
    if not any(s.counts[queue.kind] for queue in selected):
        if type_ == "matches":
            action = "Run 'moneybin transactions matches run' to find new matches."
        elif type_ == "all":
            action = "No review items are pending. Run 'moneybin review --status' after your next import."
        else:
            action = "Use 'moneybin review --status' to refresh these counts."
    elif type_ != "all":
        action = f"Next: moneybin review list --type {type_}"
    elif s.total:
        action = f"Next: run '{interactive}' to decide them."
    else:
        action = (
            f"Nothing needs a decision. Run '{interactive}' to go "
            "through the optional suggestions."
        )
    policy = get_terminal_policy(no_pager=no_pager)
    parts: list[object] = [build_summary(pairs, title="Review queue")]
    if type_ == "all":
        parts.append(
            build_summary(
                [
                    (queue.label, s.counts[queue.kind])
                    for queue in selected
                    if queue.is_suggestion
                ],
                title="Optional suggestions",
            )
        )
    emit_human_result(
        compose_human_result(parts, disclosures=[] if quiet else [action]),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


def _usage_error(message: str, output: OutputFormat, hint: str | None = None) -> Never:
    abort_cli_error(
        UserError(message, code=error_codes.MUTATION_INVALID_INPUT, hint=hint),
        output=output,
        exit_code=2,
    )


def _check_type(type_: str, output: OutputFormat) -> None:
    if type_ not in _QUEUES:
        _usage_error(f"--type must be one of: {', '.join(_QUEUES)}.", output)


def _match_table(matches: list[MatchPendingRow]) -> object:
    """Both transactions of each match, side A above side B.

    Stacked rather than spread across eight columns, so the two amounts and
    dates line up and fit an 80-column terminal. Matches that share a component
    are copies of one transaction, so they sit together under a heading.
    """
    from moneybin.cli.commands.interactive_review import score_cell

    columns = (
        "id",
        "type",
        "score",
        "source",
        "date",
        "account",
        "amount",
        "description",
    )
    groups: dict[str, list[MatchPendingRow]] = {}
    for match in matches:
        groups.setdefault(match.component_key, []).append(match)
    lines: list[tuple[object, ...]] = []
    for group in groups.values():
        if len(group) > 1:
            lines.append((
                f"{len(group):,} matches",
                *(None,) * (len(columns) - 3),
                " ",  # a blank amount; None would print a dash
                "Possible copies of one transaction:",
            ))
        for match in group:
            head = (
                match.match_id,
                match.match_type,
                score_cell(match.confidence_score),
            )
            for lead, source, side in (
                (head, match.source_type_a, match.transaction_a),
                ((None,) * len(head), match.source_type_b, match.transaction_b),
            ):
                evidence = (
                    ("-", "-", None, "Transaction not loaded")
                    if side is None
                    else (
                        side.transaction_date,
                        side.account_name,
                        MoneyWithCurrency(
                            side.amount, currency_label(side.currency_code)
                        ),
                        side.description,
                    )
                )
                lines.append((*lead, source, *evidence))
    shown = [
        at
        for at in range(len(columns))
        if any(line[at] not in (None, "-", " ") for line in lines)
    ]
    names = [columns[at] for at in shown]
    return build_rows(
        names,
        [[line[at] for at in shown] for line in lines],
        money={"amount": Money("flow")} if "amount" in names else None,
        numeric=[name for name in ("score",) if name in names],
        nowrap=[name for name in ("id", "date") if name in names],
        optional=[name for name in ("type", "score", "source") if name in names],
    )


@app.command("list")
def review_list(
    type_: str = _type_option,
    history: bool = typer.Option(
        False, "--history", help="Show what was decided instead of what is waiting"
    ),
    limit: int = typer.Option(50, "--limit", "-n", min=1, help="Max items to show"),
    cursor: str | None = typer.Option(
        None, "--cursor", help="Continue after an earlier page"
    ),
    no_pager: bool = no_pager_option,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """List one queue's waiting items, or its past decisions with --history.

    Each waiting item shows its evidence and the id that `moneybin review decide`
    takes.

    Examples:
      moneybin review list --type matches
      moneybin review list --type merchant-links --history
    """
    from moneybin.adapters.review_views import read_review_page, review_rows
    from moneybin.cli.commands.interactive_review import evidence_by_decision

    _check_type(type_, output)
    status = "history" if history else "pending"
    with handle_cli_errors():
        with get_database(read_only=True) as db:
            page = read_review_page(
                db, _QUEUES[type_].kind, status, limit=limit, cursor=cursor
            )
            rows = review_rows(page.view)
            evidence = (
                evidence_by_decision(db, type_, rows)
                if output == OutputFormat.TEXT and not history and type_ != "matches"
                else {}
            )
    more = (
        generated_cli_command(
            "review",
            "list",
            "--type",
            type_,
            *(["--history"] if history else []),
            "--limit",
            str(limit),
            "--cursor",
            page.next_cursor,
        )
        if page.next_cursor is not None
        else None
    )
    decide = (
        f"moneybin review decide --type {type_} <id> {' | '.join(_answer_words(type_))}"
    )
    # An imported term can be answered again, which changes its category.
    can_decide = bool(rows) and (not history or type_ == "source-categories")
    render_or_json(
        build_envelope(
            data=page.view,
            total_count=page.total_count,
            returned_count=len(rows),
            next_cursor=page.next_cursor,
            has_more=more is not None,
            actions=[
                *([f"Decide with: {decide}"] if can_decide else []),
                *([f"Continue with: {more}"] if more else []),
            ],
            display_currency=page.display_currency,
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    title = f"{type_}: {'decided' if history else 'waiting'}"
    matches: list[MatchPendingRow] = (
        [row.details.match for row in rows]
        if type_ == "matches" and not history
        else []
    )
    parts: list[object] = [
        build_summary(
            [("Items", f"{len(rows):,} of {page.total_count:,}")], title=title
        )
    ]
    if history and rows:
        parts.append(
            build_rows(
                ["date", "status", "decision", "id"],
                [
                    (
                        row.created_at or "-",
                        # Imported terms are listed as they stand, not by event.
                        "-" if row.status == "history" else row.status,
                        row.summary,
                        row.decision_id,
                    )
                    for row in rows
                ],
                terminal=policy,
            )
        )
    elif matches:
        parts.append(_match_table(matches))
    elif not history:
        parts.extend(
            build_summary([
                ("Id", row.decision_id),
                *evidence.get(row.decision_id, (("Summary", row.summary),)),
            ])
            for row in rows
        )
    emit_human_result(
        compose_human_result(
            parts,
            disclosures=[
                # A group cut by the page shows no sign of its missing part.
                *(
                    ["Later pages may hold more copies of these transactions."]
                    if more and any(match.match_type == "dedup" for match in matches)
                    else []
                ),
                *([f"More: {more}"] if more else []),
                *([f"Next: {decide}"] if can_decide and not quiet else []),
            ],
        ),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("decide")
def review_decide(
    ids_and_answer: list[str] = typer.Argument(
        ..., metavar="ID... ANSWER", help=f"Item ids, then one answer. {_ANSWER_HELP}"
    ),
    type_: str = _type_option,
    into: str | None = typer.Option(
        None,
        "--into",
        help="What to accept into: an account (name, handle or id), or a "
        "merchant, security or category id",
    ),
    name: str | None = typer.Option(
        None, "--name", help="The new name, for rename and new"
    ),
    priority: int | None = typer.Option(
        None,
        "--priority",
        min=RULE_PRIORITY_MIN,
        max=RULE_PRIORITY_MAX,
        help=f"For reprioritize ({RULE_PRIORITY_MIN}-{RULE_PRIORITY_MAX}, lower "
        "runs first)",
    ),
    field_choice: list[str] | None = typer.Option(
        None,
        "--field-choice",
        help="For an investment match: conflict-id=choice-id (repeatable)",
    ),
    keep_name: Literal["survivor", "absorbed"] | None = typer.Option(
        None,
        "--keep-name",
        help="For an account merge: whose name to keep (survivor unless given)",
    ),
    allow_broad: bool = typer.Option(
        False,
        "--allow-broad",
        help="Accept a suggested rule even if it matches far more than its evidence",
    ),
    all_: bool = typer.Option(
        False, "--all", help="Every waiting item: matches accept, or auto-rules"
    ),
    yes: bool = typer.Option(
        False, "--yes", "-y", help="Skip the account merge confirmation"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Answer one or more waiting items of one queue.

    The answer is the last word. Several ids given together get the same answer.
    Accepting an account link merges two accounts, so it first shows what moves
    and asks. Accepting a security link moves the provider's references, lots,
    manual entries and prices to the chosen security and deletes the provisional
    one, unless the item only links a price symbol.

    An imported category that is already mapped can be answered again: its
    transactions move to the new category at once.

    Examples:
      moneybin review decide 1a2b accept --type matches
      moneybin review decide 1a2b accept --type merchant-links --into merch01
      moneybin review decide 1a2b 3c4d replace --type rule-conflicts
      moneybin review decide --all reject --type auto-rules
    """
    _check_type(type_, output)
    *given_ids, word = ids_and_answer
    ids = list(dict.fromkeys(given_ids))
    key = (type_, word)
    if word not in {choice.value for choice in ANSWERS[type_]}:
        _usage_error(
            f"The last word must be an answer for {type_}: "
            f"{', '.join(choice.value for choice in ANSWERS[type_])}.",
            output,
        )
    given = {
        flag
        for flag, value in {
            "--into": into,
            "--name": name,
            "--priority": priority is not None,
            "--field-choice": field_choice,
            "--keep-name": keep_name,
            "--allow-broad": allow_broad,
            "--yes": yes,
        }.items()
        if value
    }
    needed = _NEEDS.get(key)
    if needed is not None and needed not in given:
        _usage_error(f"{word} needs {needed} for {type_}.", output)
    extra = given - {needed} - _MAY_TAKE.get(key, set())
    if extra:
        _usage_error(
            f"{', '.join(sorted(extra))} does not apply to {word} for {type_}.", output
        )
    if all_ and key not in _ALL:
        _usage_error(f"--all cannot {word} {type_}; name each item.", output)
    if all_ == bool(ids):
        _usage_error("Pass item ids or --all, not both.", output)
    if key in _ONE_AT_A_TIME and len(ids) > 1:
        _usage_error(f"{word} takes one {type_} item at a time.", output)

    answer = Answer(
        word,
        into=into,
        name=name,
        priority=priority,
        field_choices=_field_choices(field_choice or [], output),
        allow_broad=allow_broad,
        keep_name=keep_name or "survivor",
    )
    with handle_cli_errors():
        approved: IdentityDecisionPlan | None = None
        if type_.endswith("-links"):
            with get_database(read_only=True) as db:
                ids, answer = _resolve_links(db, type_, ids, answer)
        if key == ("account-links", "accept") and not yes:
            approved = _confirm_merge(ids[0], answer, output)
        with get_database(read_only=False) as db:
            if all_:
                ids = _waiting_ids(db, type_)
            saved = save_answer(db, type_, ids, answer, approved=approved)
        _report_answer(saved, type_, word, output)


def _field_choices(
    values: list[str], output: OutputFormat
) -> tuple[tuple[str, str], ...]:
    pairs: list[tuple[str, str]] = []
    for value in values:
        conflict, separator, choice = value.partition("=")
        if not (conflict and separator and choice) or "=" in choice:
            _usage_error("--field-choice must be conflict-id=choice-id.", output)
        if conflict in dict(pairs):
            _usage_error(f"--field-choice names {conflict} more than once.", output)
        pairs.append((conflict, choice))
    return tuple(pairs)


def _resolve_links(
    db: Database, type_: str, ids: list[str], answer: Answer
) -> tuple[list[str], Answer]:
    """Point each id at the decision for the chosen candidate.

    An item with several candidates holds one decision for each, and `list`
    shows it once.
    """
    from dataclasses import replace

    from moneybin.cli.commands.interactive_review import load_items

    if answer.into is None:
        return ids, answer
    if type_ == "account-links":
        from moneybin.services.account_service import AccountService

        answer = replace(answer, into=AccountService(db).resolve_account(answer.into))
    resolved: list[str] = []
    for item_id in ids:
        candidates = [
            candidate
            for item in load_items(type_, decision_id=item_id, db=db)
            for candidate in item.candidates
        ]
        resolved.append(
            next(
                (c.decision_id for c in candidates if c.target_id == answer.into),
                item_id,
            )
        )
    return resolved, answer


def _waiting_ids(db: Database, type_: str) -> list[str]:
    if type_ == "matches":
        from moneybin.services.matching_service import MatchingService

        ids = [str(row["match_id"]) for row in MatchingService(db).get_pending()]
    else:
        from moneybin.services.auto_rule_service import AutoRuleService

        ids = [
            str(row["proposed_rule_id"])
            for row in AutoRuleService(db).list_pending_proposals()
        ]
    if not ids:
        raise UserError(
            f"No {type_} items are waiting.", code=error_codes.MUTATION_NOTHING_TO_DO
        )
    return ids


def _confirm_merge(
    decision_id: str, answer: Answer, output: OutputFormat
) -> IdentityDecisionPlan:
    from moneybin.cli.commands.interactive_review import confirm_account_merge
    from moneybin.cli.commands.review_answers import preview_account_merge

    if output == OutputFormat.TEXT and get_terminal_policy().interactive:
        return confirm_account_merge(decision_id, answer)
    with get_database(read_only=True) as db:
        _, message = preview_account_merge(db, decision_id, answer)
    typer.echo(message, err=True)
    abort_cli_error(
        UserError(
            "Merging two accounts needs a confirmation.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint="Run the same command with --yes once you have read what it moves.",
        ),
        output=output,
        exit_code=2,
    )


def _report_answer(
    saved: SavedAnswer, type_: str, word: str, output: OutputFormat
) -> None:
    from moneybin.adapters.rematch_report import rematch_count, rematch_recovery_actions
    from moneybin.cli.commands.interactive_review import show_effects
    from moneybin.privacy.payloads.reviews import (
        ReviewAnswerOutcome,
        ReviewAnswerPayload,
    )
    from moneybin.services.mutation_context import current_operation_id

    problems = [item for item in saved.items if item.problem is not None]
    operation_id = current_operation_id()
    envelope = build_envelope(
        data=ReviewAnswerPayload(
            kind=_QUEUES[type_].kind,
            answer=word,
            results=[
                ReviewAnswerOutcome(
                    decision_id=item.decision_id,
                    status=item.status,
                    reason=item.problem,
                )
                for item in saved.items
            ],
            applied_count=len(saved.items) - len(problems),
            operation_id=operation_id,
            transactions_categorized=saved.categorized,
            categories_withdrawn=saved.recategorized,
            transfers_retired=saved.transfers_retired,
            rule_conflict_impact=saved.rule_conflict_impact,
            rematch_auto_merged=rematch_count(saved.rematch, "auto_merged"),
            rematch_pending_review=rematch_count(saved.rematch, "pending_review"),
            rematch_pending_transfers=rematch_count(saved.rematch, "pending_transfers"),
        ),
        actions=[f"Undo with: moneybin system audit undo {operation_id}"],
        recovery_actions=rematch_recovery_actions(saved.rematch) or None,
    )
    if problems:
        envelope = envelope.with_error(
            ErrorDetail(
                message=f"{len(problems)} item(s) did not end up as asked.",
                code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
            )
        )
    render_or_json(envelope, output)
    if output == OutputFormat.TEXT:
        emit_human_result(
            compose_human_result([
                build_summary(
                    [
                        ("Answer", word),
                        ("Saved", f"{len(saved.items) - len(problems):,}"),
                        *(
                            [("Not saved as asked", f"{len(problems):,}")]
                            if problems
                            else []
                        ),
                    ],
                    title=f"{type_} answered",
                )
            ]),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )
        for item in problems:
            typer.echo(
                f"Attention: {item.decision_id} is {item.status}: {item.problem}."
                + (
                    " Accepting it takes --allow-broad."
                    if type_ == "auto-rules"
                    else ""
                ),
                err=True,
            )
    followed_up = show_effects(saved, quiet=output == OutputFormat.JSON)
    if problems or not followed_up:
        raise typer.Exit(1)
