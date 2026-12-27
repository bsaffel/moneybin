"""Explicit, bounded terminal decisions over the shipped review queues."""

from __future__ import annotations

from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any

import typer

from moneybin import error_codes
from moneybin.cli.commands.review_answers import (
    ANSWERS,
    Answer,
    SavedAnswer,
    preview_account_merge,
    save_answer,
)
from moneybin.cli.output import currency_label, emit_human_result, share_count
from moneybin.cli.prompts import Choice, choose_required
from moneybin.cli.render import build_summary, compose_human_result, format_money
from moneybin.cli.utils import (
    format_cli_attention,
    handle_cli_errors,
    warn_refresh_steps,
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.limits import RULE_PRIORITY_MAX, RULE_PRIORITY_MIN
from moneybin.matching.reconciliation import RETIRED_SIDES_OR_ACCOUNTS_COLLAPSED
from moneybin.services.review_queues import REVIEW_QUEUES

if TYPE_CHECKING:
    from moneybin.cli.terminal import TerminalPolicy
    from moneybin.database import Database
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.privacy.payloads.category_mappings import UnmappedSourceTermRow
    from moneybin.privacy.payloads.reviews import InvestmentFieldChoice
    from moneybin.services.account_name_reviews_service import PendingAccountName
    from moneybin.services.ledger_overlap import LedgerOverlap
    from moneybin.services.review_decisions_service import IdentityDecisionPlan

# Raised only once a decision is committed, unless the item is still waiting.
_AFTER_COMMIT = {
    error_codes.REFRESH_MODEL_FAILED,
    error_codes.REFRESH_CATEGORIZE_FAILED,
}
# The rest keep their service's order, which puts the most useful first.
_SORTED_BY_ID = {"account-links", "merchant-links", "security-links", "account-names"}


@dataclass(frozen=True)
class ReviewCandidate:
    """An explicitly selectable decision and its own identity target."""

    decision_id: str
    target_id: str
    label: str


class SavedDecisionError(Exception):
    """A decision committed but its required follow-up failed."""

    def __init__(self, error: UserError | None = None) -> None:
        """Retain the original recovery error for the session handler."""
        super().__init__()
        self.error = error


class LeftPendingError(Exception):
    """The person backed out of a decision, or it was refused; nothing was saved."""


@dataclass(frozen=True)
class ReviewItem:
    """A displayed decision and the evidence its authorization covers."""

    queue: str
    item_id: str
    evidence: tuple[tuple[str, str | int], ...]
    candidates: tuple[ReviewCandidate, ...] = ()
    transaction_id: str | None = None
    account_name: str | None = None
    field_choices: tuple[InvestmentFieldChoice, ...] = ()
    source_term: UnmappedSourceTermRow | None = field(default=None, compare=False)
    # Shown with the evidence, but another decision in the same session can move
    # it without changing what this one does, so it never makes the item stale.
    context: tuple[tuple[str, str | int], ...] = field(default=(), compare=False)


def account_name_facts(
    account: PendingAccountName,
) -> tuple[tuple[str, str | int], ...]:
    """What tells its owner which account this is."""
    return (
        ("Current name", account.account_name),
        ("Institution", account.institution_name or "-"),
        ("Subtype", account.account_subtype or "-"),
        ("Ending", account.last_four or "-"),
        ("Dates", account.date_range or "-"),
        ("Transactions", account.transaction_count),
    )


def _category_label(category: object, subcategory: object) -> str:
    return f"{category} / {subcategory}" if subcategory else str(category)


def _investment_items(db: Database) -> list[ReviewItem]:
    from moneybin.adapters.investment_matching_adapters import investment_review_view

    items: list[ReviewItem] = []
    for row in investment_review_view(db, "pending").rows:
        details = row.details
        facts = [
            ("Proposal", row.summary),
            ("Confidence", details.confidence_band),
        ]
        for leg in details.legs:
            source = f"{leg.leg_role} from {leg.source_type}/{leg.source_origin}"
            facts.extend(
                (f"{source}: {name}", str(value))
                for name, value in (
                    ("type", _category_label(leg.type, leg.subtype)),
                    ("description", leg.description),
                    ("trade date", leg.trade_date),
                    ("settlement date", leg.settlement_date),
                    ("quantity", share_count(leg.quantity)),
                    ("price", leg.price),
                    (
                        "amount",
                        None
                        if leg.amount is None
                        else format_money(leg.amount, "flow", minus="-"),
                    ),
                    ("fees", leg.fees),
                    ("currency", leg.currency_code),
                    ("account", leg.account_id),
                    ("security", leg.security_id),
                )
                if value is not None
            )
        facts.extend(
            (
                f"Choice needed: {conflict.leg_role} {conflict.field}",
                "; ".join(
                    f"{choice.value} from {choice.source_type}/{choice.source_origin}"
                    for choice in conflict.choices
                ),
            )
            for conflict in details.field_choices
        )
        facts.extend(
            ("Competing alternative", " / ".join(members))
            for members in details.alternatives
        )
        facts.extend(
            ("Replaces accepted match", prior.decision_id)
            for prior in details.supersession
        )
        facts.extend(
            (f"Effect: {name.replace('_', ' ')}", str(value))
            for name, value in details.downstream_effects.items()
        )
        # Covers the leg and comparison fields that are not spelled out above.
        facts.append(("Evidence version", details.relationship_fingerprint))
        items.append(
            ReviewItem(
                "investment-matches",
                row.decision_id,
                tuple(facts),
                field_choices=tuple(details.field_choices),
            )
        )
    return items


def _rule_conflict_items(db: Database) -> list[ReviewItem]:
    from moneybin.services.categorization import CategorizationService

    items: list[ReviewItem] = []
    for row in CategorizationService(db).conflicts.list_pending():
        matcher = [
            ("Pattern", str(row["proposed_merchant_pattern"])),
            ("Match type", str(row["proposed_match_type"])),
            *(
                (label, str(row[key]))
                for label, key in (
                    ("Minimum amount", "proposed_min_amount"),
                    ("Maximum amount", "proposed_max_amount"),
                    ("Account", "proposed_account_id"),
                )
                if row[key] is not None
            ),
        ]
        rules = [
            (
                f"{title} rule",
                f"{row[f'{side}_name']}: "
                f"{_category_label(row[f'{side}_category'], row[f'{side}_subcategory'])}"
                f" (priority {row[f'{side}_priority']})",
            )
            for title, side in (("Active", "existing"), ("Refused", "proposed"))
        ]
        items.append(
            ReviewItem("rule-conflicts", str(row["conflict_id"]), (*matcher, *rules))
        )
    return items


def _source_category_items(db: Database) -> list[ReviewItem]:
    from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
    from moneybin.services.categorization import CategorizationService

    return [
        ReviewItem(
            "source-categories",
            CategorySourceMapRepo.target_id(
                term.source_type,
                term.source_origin,
                term.category,
                term.subcategory or "",
            ),
            (
                ("Imported term", _category_label(term.category, term.subcategory)),
                ("Source", f"{term.source_type}/{term.source_origin or '-'}"),
            ),
            source_term=term,
            context=(
                ("Transactions to categorize", term.transaction_count),
                ("Similar categories", ", ".join(term.suggestions) or "-"),
            ),
        )
        for term in CategorizationService(db).queries.list_unmapped_source_terms()
    ]


def _auto_rule_items(
    db: Database, limit: int | None, *, estimate: bool
) -> list[ReviewItem]:
    """Suggested rules, with how far each reaches unless ``estimate`` is off.

    Estimating reads every transaction, so a session does it once.
    """
    from moneybin.services.auto_rule_service import AutoRuleService

    service = AutoRuleService(db)
    proposals: list[dict[str, Any]] = (
        service.review(
            limit=service.count_pending_proposals() if limit is None else limit
        ).proposals
        if estimate
        else service.list_pending_proposals(limit=limit)
    )
    return [_auto_rule_item(proposal, estimate=estimate) for proposal in proposals]


def _auto_rule_item(proposal: dict[str, Any], *, estimate: bool = True) -> ReviewItem:
    return ReviewItem(
        "auto-rules",
        str(proposal["proposed_rule_id"]),
        (
            ("Pattern", str(proposal["merchant_pattern"])),
            ("Match type", str(proposal["match_type"])),
            (
                "Category",
                _category_label(proposal["category"], proposal["subcategory"]),
            ),
        ),
        context=(
            ("Times you chose it", int(proposal["trigger_count"])),
            (
                "Transactions it matches",
                f"{proposal['estimated_match_count']:,}"
                f"{' (broad)' if proposal['is_broad'] else ''}",
            ),
            ("Example transactions", ", ".join(proposal["sample_txn_ids"]) or "-"),
        )
        if estimate
        else (),
    )


def _overlap_cell(overlap: LedgerOverlap) -> str:
    """One cell of measured evidence, or an honest dash when there is none.

    "0 of 0" would read as two ledgers with nothing in common — evidence against
    the merge — where no comparable period means the probe could not look.

    The tolerance rides along because the ratio does not mean what it looks
    like without it: two sources date the same purchase differently, so these
    are amounts agreeing within a posting-lag window, not on an exact date. Read
    from the measurement rather than from the module default, so a caller that
    widened the window cannot render a number under a width it never used.
    """
    if not overlap.measurable:
        return "no shared period"
    return f"{overlap.matched:,} of {overlap.comparable:,} ±{overlap.window_days}d"


def score_cell(score: float | None) -> str:
    """A match score, or a dash: an exact-id match records none, which is not 0."""
    return "-" if score is None else f"{score:.2f}"


def _amount(row: Mapping[str, Any]) -> str:
    amount = format_money(row["amount"], "flow", minus="-")
    return f"{amount} {currency_label(row['currency_code'])}"


def _match_side(
    side: str, source: str, transaction: Mapping[str, Any]
) -> tuple[tuple[str, str], ...]:
    """What decides whether this side is the same money as the other one."""
    label = f"Transaction {side.upper()}"
    return (
        (f"{label} date", str(transaction["transaction_date"])),
        (f"{label} account", str(transaction["account_name"] or "-")),
        (f"{label} amount", _amount(transaction)),
        (f"{label} description", str(transaction["description"] or "-")),
        (f"{label} source", source),
    )


def load_items(
    type_: str,
    limit: int | None = None,
    *,
    transaction_id: str | None = None,
    match_id: str | None = None,
    decision_id: str | None = None,
    db: Database | None = None,
    estimate: bool = True,
) -> list[ReviewItem]:
    """Read pending decisions without creating categorization attempts."""
    from moneybin.services.account_links_service import AccountLinksService
    from moneybin.services.account_name_reviews_service import AccountNameReviewsService
    from moneybin.services.categorization import CategorizationService
    from moneybin.services.matching_service import MatchingService
    from moneybin.services.merchant_links_service import MerchantLinksService
    from moneybin.services.security_links_service import SecurityLinksService

    items: list[ReviewItem] = []
    queues = (
        tuple(queue.cli_type for queue in REVIEW_QUEUES) if type_ == "all" else (type_,)
    )
    connection = nullcontext(db) if db is not None else get_database(read_only=True)
    with connection as db:
        for queue in queues:
            remaining = None if limit is None else limit - len(items)
            if remaining == 0:
                break
            pending: list[ReviewItem] = []
            if queue == "matches":
                match_service = MatchingService(db)
                for row in match_service.get_pending(
                    limit=remaining, match_id=match_id
                ):
                    sides = (row["transaction_a"], row["transaction_b"])
                    if None in sides:
                        continue
                    pending.append(
                        ReviewItem(
                            queue,
                            str(row["match_id"]),
                            (
                                ("Match type", str(row["match_type"] or "dedup")),
                                ("Score", score_cell(row["confidence_score"])),
                                *(
                                    fact
                                    for side, transaction in zip(
                                        "ab", sides, strict=True
                                    )
                                    for fact in _match_side(
                                        side,
                                        str(row[f"source_type_{side}"]),
                                        transaction,
                                    )
                                ),
                            ),
                        )
                    )
            elif queue == "categorize":
                svc = CategorizationService(db)
                rows = (
                    svc.list_pending_review_transactions(
                        limit=remaining, transaction_id=transaction_id
                    )
                    or []
                )
                for row in rows:
                    pending.append(
                        ReviewItem(
                            queue,
                            str(row["decision_id"]),
                            (
                                ("Date", str(row["txn_date"])),
                                ("Account", str(row["account_name"] or "-")),
                                ("Amount", _amount(row)),
                                ("Description", str(row["description"] or "-")),
                                ("Source", str(row["source_type"])),
                                ("Transaction", str(row["transaction_id"])),
                                *(
                                    [("Pending transfer match", "Yes")]
                                    if row["pending_transfer_match"]
                                    else []
                                ),
                            ),
                            transaction_id=str(row["transaction_id"]),
                        )
                    )
            elif queue == "account-links":
                for group in AccountLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    candidates = sorted(group.candidates, key=lambda c: c.decision_id)
                    pending.append(
                        ReviewItem(
                            queue,
                            group.provisional_account_id,
                            (
                                (
                                    "Provisional account",
                                    group.provisional_account_name or "Unnamed account",
                                ),
                                ("Transactions affected", group.transactions),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_account_name} [{c.candidate_account_id}]; {c.signal}; {_overlap_cell(c.overlap)}",
                                    )
                                    for c in candidates
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_account_id,
                                    c.candidate_account_name,
                                )
                                for c in candidates
                            ),
                        )
                    )
            elif queue == "merchant-links":
                for merchant_group in MerchantLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    merchants = sorted(
                        merchant_group.candidates, key=lambda c: c.decision_id
                    )
                    pending.append(
                        ReviewItem(
                            queue,
                            f"{merchant_group.source_type}:{merchant_group.ref_value}",
                            (
                                ("Provider entity", merchant_group.ref_value),
                                (
                                    "Provider merchant",
                                    merchant_group.provider_merchant_name or "-",
                                ),
                                ("Source", merchant_group.source_type),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_canonical_name} [{c.candidate_merchant_id}]; confidence {c.confidence}",
                                    )
                                    for c in merchants
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_merchant_id,
                                    c.candidate_canonical_name,
                                )
                                for c in merchants
                            ),
                        )
                    )
            elif queue == "account-names":
                for account in AccountNameReviewsService(db).pending(limit=remaining):
                    pending.append(
                        ReviewItem(
                            queue,
                            account.account_id,
                            account_name_facts(account),
                            account_name=account.account_name,
                        )
                    )
            elif queue == "investment-matches":
                pending = _investment_items(db)
            elif queue == "rule-conflicts":
                pending = _rule_conflict_items(db)
            elif queue == "source-categories":
                pending = _source_category_items(db)
            elif queue == "auto-rules":
                pending = _auto_rule_items(db, remaining, estimate=estimate)
            elif queue == "security-links":
                from moneybin.price_sources import FEED_KEY_REF_KINDS

                for security_group in SecurityLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    securities = sorted(
                        security_group.candidates, key=lambda c: c.decision_id
                    )
                    pending.append(
                        ReviewItem(
                            queue,
                            f"{security_group.source_type}:{security_group.ref_kind}:{security_group.ref_value}",
                            (
                                ("Reference kind", security_group.ref_kind),
                                ("Provider reference", security_group.ref_value),
                                (
                                    "Provider ticker",
                                    security_group.provider_ticker or "-",
                                ),
                                ("Provider name", security_group.provider_name or "-"),
                                ("Source", security_group.source_type),
                                (
                                    "Accept effect",
                                    "Bind price-feed key; delete nothing"
                                    if security_group.ref_kind in FEED_KEY_REF_KINDS
                                    else "Merge: move references, tax lots, manual ledger rows and price marks; delete provisional security",
                                ),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_ticker or '-'} / {c.candidate_name or '-'} [{c.candidate_security_id}]; reason {c.match_reason or '-'}; confidence {c.confidence}",
                                    )
                                    for c in securities
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_security_id,
                                    c.candidate_name
                                    or c.candidate_ticker
                                    or "Candidate",
                                )
                                for c in securities
                            ),
                        )
                    )
            else:
                raise ValueError(f"No interactive review for {queue!r}")
            if queue in _SORTED_BY_ID:
                pending.sort(key=lambda item: item.item_id)
            items.extend(pending if remaining is None else pending[:remaining])
    return items


def evidence_by_decision(
    db: Database, type_: str, rows: Sequence[Any]
) -> dict[str, tuple[tuple[str, str | int], ...]]:
    """What the listed ``rows`` show, by every decision id an item answers to."""
    items = (
        # The rows carry how far each rule reaches; reading it again would scan
        # every transaction a second time.
        [_auto_rule_item(asdict(row.details.proposal)) for row in rows]
        if type_ == "auto-rules"
        else load_items(type_, db=db)
    )
    return {
        decision_id: (
            *item.evidence,
            *item.context,
            *(
                (
                    f"To take {conflict.leg_role} {conflict.field} {choice.value}",
                    f"--field-choice {conflict.conflict_id}={choice.choice_id}",
                )
                for conflict in item.field_choices
                for choice in conflict.choices
            ),
        )
        for item in items
        for decision_id in (
            [candidate.decision_id for candidate in item.candidates] or [item.item_id]
        )
    }


def _current_item(item: ReviewItem, *, db: Database | None = None) -> ReviewItem | None:
    """Revalidate the displayed decision or complete group, independent of rank."""
    if item.queue == "categorize" and item.transaction_id is not None:
        rows = load_items(item.queue, 1, transaction_id=item.transaction_id, db=db)
    elif item.queue == "matches":
        rows = load_items(item.queue, 1, match_id=item.item_id, db=db)
    elif item.candidates:
        rows = load_items(
            item.queue, 1, decision_id=item.candidates[0].decision_id, db=db
        )
    elif item.queue == "auto-rules":
        rows = load_items(item.queue, db=db, estimate=False)
    else:
        rows = load_items(item.queue, db=db)
    return next((row for row in rows if row.item_id == item.item_id), None)


def _show(
    pairs: Sequence[tuple[str, str | int]], title: str, policy: TerminalPolicy
) -> None:
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title)]),
        policy=policy,
        finite_read=False,
        receipt=True,
    )


def _count_unavailable_matches(type_: str) -> int:
    """Pending matches the session cannot offer because a source row is gone."""
    if type_ not in {"all", "matches"}:
        return 0
    from moneybin.services.matching_service import MatchingService

    with get_database(read_only=True) as db:
        return MatchingService(db).count_unavailable()


def run_review(type_: str, limit: int, policy: TerminalPolicy) -> None:
    """Count displayed items, including skips, and retain partial receipts."""
    shown = saved = skipped = stale = unavailable = 0
    outcome = "complete"
    try:
        with handle_cli_errors(cli_actor="review"):
            unavailable = _count_unavailable_matches(type_)
            selection = load_items(type_, limit)[:limit]
            for item in selection:
                shown += 1
                _show(
                    [("Decision", item.item_id), *item.evidence, *item.context],
                    item.queue,
                    policy,
                )
                action = choose_required(
                    None,
                    choices=(
                        *ANSWERS[item.queue],
                        Choice("skip", "Skip"),
                        Choice("quit", "Quit"),
                    ),
                    flag="decision",
                    policy=policy,
                )
                if action == "quit":
                    outcome = "quit"
                    break
                if action == "skip":
                    skipped += 1
                    continue
                if _current_item(item) != item:
                    stale += 1
                    typer.echo(
                        "Decision changed since display; skipped. Refresh the review queue.",
                        err=True,
                    )
                    continue
                try:
                    if apply_decision(item, action, policy):
                        saved += 1
                        _show(
                            [("Item", item.item_id), ("Decision", action)],
                            "Review decision saved",
                            policy,
                        )
                    else:
                        stale += 1
                except LeftPendingError:
                    skipped += 1
                except SavedDecisionError as exc:
                    saved += 1
                    if exc.error is not None:
                        raise exc.error from exc.error.__cause__
                    raise typer.Exit(1) from None
    except (typer.Abort, KeyboardInterrupt, EOFError):
        outcome = "cancelled"
        raise typer.Abort() from None
    except typer.Exit as exc:
        outcome = "cancelled" if exc.exit_code == 0 else "stopped"
        raise
    except BaseException:
        outcome = "stopped"
        raise
    finally:
        _show(
            [
                ("Session", outcome),
                ("Items shown", shown),
                ("Decisions saved", saved),
                ("Skipped", skipped),
                ("Stale items", stale),
                *([("Unavailable matches", unavailable)] if unavailable else []),
            ],
            "Review session",
            policy,
        )
        if unavailable:
            typer.echo(
                f"{unavailable} pending match(es) skipped: a transaction they compare "
                "is no longer loaded. Run 'moneybin refresh' to clear the ones your "
                "bank connection removed; the others return when you import that "
                "file again.",
                err=True,
            )


def _ask_name(account_id: str) -> str:
    """Ask for an account's new name until one is free to use."""
    from moneybin.services.account_service import AccountService

    while True:
        answer = typer.prompt("New name")
        try:
            with get_database(read_only=True) as db:
                return AccountService(db).check_rename(account_id, answer)
        except UserError as exc:
            typer.echo(format_cli_attention(exc.message), err=True)
            if exc.hint:
                typer.echo(exc.hint, err=True)


def _active_categories(db: Database) -> list[dict[str, str | bool | None]]:
    from moneybin.services.categorization import CategorizationService

    return CategorizationService(db).queries.get_active_categories()


def _choose_category(policy: TerminalPolicy) -> dict[str, str | bool | None]:
    """Ask for one active category."""
    with get_database(read_only=True) as db:
        categories = _active_categories(db)
    category_id = choose_required(
        None,
        choices=tuple(
            Choice(
                str(row["category_id"]),
                f"{row['category']} / {row['subcategory'] or '-'} [{row['category_id']}]",
            )
            for row in categories
        ),
        flag="category",
        policy=policy,
    )
    return next(row for row in categories if str(row["category_id"]) == category_id)


@contextmanager
def _open_to_decide(
    item: ReviewItem, category: dict[str, str | bool | None] | None
) -> Generator[Database | None, None, None]:
    """Open for writing, or yield None when what was displayed has changed.

    The check runs under the writer lock, after every prompt has been answered.
    """
    with get_database(read_only=False) as db:
        if _current_item(item, db=db) == item and (
            category is None or category in _active_categories(db)
        ):
            yield db
            return
        typer.echo("Decision changed before writing; no decision saved.", err=True)
        yield None


def _ask(item: ReviewItem, action: str, policy: TerminalPolicy) -> Answer:
    """Ask for whatever an answer needs besides the word itself."""
    if item.queue == "investment-matches" and action == "accept":
        return Answer(
            action,
            field_choices=tuple(
                (
                    conflict.conflict_id,
                    choose_required(
                        None,
                        choices=tuple(
                            Choice(
                                choice.choice_id,
                                f"{choice.value} from {choice.source_type}/"
                                f"{choice.source_origin} [{choice.choice_id}]",
                            )
                            for choice in conflict.choices
                        ),
                        flag=f"{conflict.leg_role} {conflict.field}",
                        policy=policy,
                    ),
                )
                for conflict in item.field_choices
            ),
        )
    if action == "reprioritize":
        return Answer(action, priority=_ask_priority())
    if action == "rename":
        return Answer(action, name=_ask_name(item.item_id))
    if action == "new":
        return Answer(action, name=typer.prompt("New category name"))
    return Answer(action)


def _ask_priority() -> int:
    while True:
        answer = typer.prompt(
            f"Priority for the refused rule ({RULE_PRIORITY_MIN}-{RULE_PRIORITY_MAX}, "
            "lower runs first)",
            type=int,
        )
        if RULE_PRIORITY_MIN <= answer <= RULE_PRIORITY_MAX:
            return answer
        typer.echo(
            f"{answer} is outside {RULE_PRIORITY_MIN}-{RULE_PRIORITY_MAX}.", err=True
        )


def _choose_candidate(
    item: ReviewItem, action: str, policy: TerminalPolicy
) -> ReviewCandidate:
    """Which of a link's candidates the answer is about."""
    if action == "reject" and item.queue != "security-links":
        # The service rejects every sibling in this explicitly rejected group.
        return item.candidates[0]
    selected = choose_required(
        None,
        choices=tuple(
            Choice(
                c.decision_id, f"{c.label} [{c.target_id}] (decision {c.decision_id})"
            )
            for c in item.candidates
        ),
        flag="identity target",
        policy=policy,
    )
    return next(c for c in item.candidates if c.decision_id == selected)


def _accept_risky_rule(problem: str, policy: TerminalPolicy) -> bool:
    """Ask before creating a rule its guard refused, with no connection open."""
    typer.echo(format_cli_attention(f"This rule: {problem}."), err=True)
    return (
        choose_required(
            None,
            choices=(
                Choice("keep", "Leave it pending"),
                Choice("allow", "Create it anyway"),
            ),
            flag="what to do",
            policy=policy,
        )
        == "allow"
    )


def confirm_account_merge(decision_id: str, answer: Answer) -> IdentityDecisionPlan:
    """Show what a merge moves and ask; the plan returned is what was approved."""
    with get_database(read_only=True) as db:
        plan, message = preview_account_merge(db, decision_id, answer)
    typer.echo(message, err=True)
    if not typer.confirm("Merge these accounts?", default=False, err=True):
        typer.echo("Cancelled — nothing was merged.", err=True)
        raise typer.Exit(0)
    return plan


def apply_decision(item: ReviewItem, action: str, policy: TerminalPolicy) -> bool:
    """Ask for the rest of one answer and save it; False when the item moved."""
    answer = _ask(item, action, policy)
    decision_id = item.item_id
    category: dict[str, str | bool | None] | None = None
    if item.candidates:
        candidate = _choose_candidate(item, action, policy)
        decision_id = candidate.decision_id
        if action == "accept":
            answer = replace(answer, into=candidate.target_id)
    elif action == "map" or (item.queue == "categorize" and action == "accept"):
        category = _choose_category(policy)
        answer = replace(answer, into=str(category["category_id"]))
    approved = (
        confirm_account_merge(decision_id, answer)
        if item.queue == "account-links" and action == "accept"
        else None
    )
    while True:
        with _open_to_decide(item, category) as db:
            if db is None:
                return False
            try:
                saved = save_answer(
                    db, item.queue, [decision_id], answer, approved=approved
                )
            except UserError as exc:
                # Some decisions commit before the rebuild that follows them.
                if exc.code in _AFTER_COMMIT and _current_item(item, db=db) is None:
                    raise SavedDecisionError(exc) from None
                if exc.code == error_codes.MUTATION_AMBIGUOUS:
                    typer.echo(format_cli_attention(exc.message), err=True)
                    raise LeftPendingError from None
                if exc.code == error_codes.TAXONOMY_CATEGORY_ALREADY_EXISTS:
                    typer.echo(format_cli_attention(exc.message), err=True)
                    typer.echo(
                        "The term stays pending; map it to that category.", err=True
                    )
                    raise LeftPendingError from None
                raise
        (result,) = saved.items
        if item.queue != "auto-rules" or result.problem is None:
            break
        if not _accept_risky_rule(result.problem, policy):
            raise LeftPendingError
        answer = replace(answer, allow_broad=True)
    if result.problem is not None:
        typer.echo(
            f"Requested decision did not stand: {result.status} — {result.problem}.",
            err=True,
        )
        raise typer.Exit(1)
    if not show_effects(saved):
        typer.echo("Account decision saved; follow-up rebuild failed.", err=True)
        raise SavedDecisionError()
    return True


def _report_rematch(rematch: RefreshResult | None) -> list[str]:
    """Say what the post-merge match pass did — it may have merged rows unasked.

    ``None`` means no pass ran (a standalone reject repoints nothing), and
    printing nothing is then the honest output.
    """
    if rematch is None:
        return []
    notices: list[str] = []
    # Deferred, and below the guard: matching_service pulls duckdb and the match
    # engine, this module is on the CLI cold-start path (.claude/rules/cli.md),
    # and the reject path reaches here needing none of it.
    from moneybin.adapters.rematch_report import rematch_recovery_actions
    from moneybin.orchestration.refresh import step_outcome
    from moneybin.services.matching_service import (
        PENDING_MATCHES_HINT,
    )

    outcome = step_outcome(rematch)
    match_retry = (
        "moneybin refresh --step match"
        if outcome.transform_blocked
        else "moneybin refresh"
    )

    # The two failures are independent — refresh() attempts the transform step
    # whether or not the match step raised, so one call can carry both — and
    # they say different things: nothing was proposed, *and* the merge itself
    # is not visible yet. Neither may short-circuit the other.
    match = rematch.stage("match")
    if match is None or not match.ran:
        # Zero counts here mean nothing was examined, not that nothing was
        # found — so the clean-run line below would be inventing a result. An
        # absent stage lands here for the same reason: this caller always asks
        # for the match step, so a missing entry is no more evidence of a clean
        # pass than a declined one is.
        notices.append(
            "Attention: re-match after the merge could not run — its matching views "
            "were missing or stale, so the newly co-resident rows were never "
            f"examined; re-run '{match_retry}'"
        )
    elif match.error is not None:
        # Not "still unproposed": the matcher commits each edge as it goes and
        # wraps no transaction around the run, so a crash mid-pass leaves
        # earlier tiers' decisions durable. `MatchRunError` carries those counts
        # and `refresh` copies them into the stage, so this branch can name
        # them exactly instead of hedging — and zero is trustworthy too, because
        # a run that committed nothing raises unwrapped and never reaches the
        # branch that would populate them.
        landed = ", ".join(
            f"{count} {noun}"
            for count, noun in (
                (match.count("auto_merged"), "auto-merged"),
                (match.count("pending_review"), "new proposal(s)"),
                (match.count("pending_transfers"), "possible transfer(s)"),
            )
            if count
        )
        committed = (
            f"after committing {landed}, which are durable"
            if landed
            else "before it had committed anything"
        )
        notices.append(
            f"Attention: re-match after the merge stopped partway {committed}; its "
            f"remaining counts are incomplete — re-run '{match_retry}', then "
            "check 'moneybin review list --type matches' and "
            "'moneybin system audit list'"
        )
    else:
        merged = match.count("auto_merged")
        pending = match.count("pending_review")
        # The pass is a full match run, so it raises Tier 4 transfer candidates
        # too. Judging it clean on the dedup counters alone would report "no new
        # duplicates" over a merge that just queued transfers for review.
        transfers = match.count("pending_transfers")
        if not merged and not pending and not transfers:
            notices.append("Re-matched after the merge: no new duplicates found.")
        else:
            notices.append(
                f"Re-matched after the merge: {merged} auto-merged, "
                f"{pending} new proposal(s) to review, "
                f"{transfers} possible transfer(s)"
            )
            if pending:
                notices.append(PENDING_MATCHES_HINT)
            if transfers:
                notices.append(
                    "Review possible transfers with 'moneybin review list --type matches'"
                )
    # Independent of every branch above: this is a decision the *user* made being
    # undone, so it must be stated whether or not the pass was otherwise clean,
    # and it must name the way back.
    if rematch.transfers_retired:
        notices.append(
            f"Attention: retired {rematch.transfers_retired} previously accepted "
            f"transfer(s) — {RETIRED_SIDES_OR_ACCOUNTS_COLLAPSED}; inspect with "
            "'moneybin system audit list' and restore with 'moneybin system audit "
            "undo <operation-id>' if that was wrong"
        )
    warn_refresh_steps(outcome)
    if outcome.transform_blocked:
        notices.append(
            "The account merge committed, but investment planning prevented its "
            "rebuild from running, so the merge is not reflected in your accounts "
            "or totals yet."
        )
        for recovery in rematch_recovery_actions(rematch):
            if recovery.tool == "refresh_run":
                for step in recovery.arguments["steps"]:
                    if step != "match":
                        notices.append(f"Re-run 'moneybin refresh --step {step}'.")
    if rematch.error is not None:
        # The counts above are true — match decisions were written — but the
        # SQLMesh apply that follows them is what rebuilds core.dim_accounts,
        # a kind FULL model. Without it the merge is invisible: the accounts
        # dimension still lists both, which reads as a merge that never
        # happened. Reporting the counts and stopping would describe a
        # collapse the user cannot find anywhere.
        notices.append(
            "Attention: the rebuild after the merge failed, so the merge is not "
            "reflected in your accounts or totals yet; re-run "
            "'moneybin refresh'"
        )
    return notices


def show_effects(saved: SavedAnswer, *, quiet: bool = False) -> bool:
    """Print what a saved answer also did; False when its follow-up failed.

    ``quiet`` keeps standard output for JSON, which carries the same counts.
    """
    from moneybin.cli.utils import warn_transfers_retired

    if saved.note and not quiet:
        typer.echo(saved.note)
    if saved.categorized is not None and not quiet:
        typer.echo(f"Transactions categorized: {saved.categorized:,}")
    if saved.recategorized and not quiet:
        typer.echo(f"Earlier categories withdrawn: {saved.recategorized:,}")
    if saved.rematch is not None:
        from moneybin.orchestration.refresh import step_outcome

        for note in _report_rematch(saved.rematch):
            typer.echo(note, err=True)
        return not (
            saved.rematch.error is not None
            or step_outcome(saved.rematch).transform_blocked
        )
    if saved.transfers_retired:
        from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED

        warn_transfers_retired(
            saved.transfers_retired,
            cause=RETIRED_SIDES_COLLAPSED,
            rematch_follow_up=True,
        )
    return True
