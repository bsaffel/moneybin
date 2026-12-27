"""Explicit, bounded terminal decisions over the shipped review queues."""

from __future__ import annotations

from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

import typer

from moneybin import error_codes
from moneybin.cli.output import emit_human_result, share_count
from moneybin.cli.prompts import Choice, choose_required
from moneybin.cli.render import build_summary, compose_human_result, format_money
from moneybin.cli.utils import format_cli_attention, handle_cli_errors
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.limits import RULE_PRIORITY_MAX, RULE_PRIORITY_MIN
from moneybin.services.review_queues import REVIEW_QUEUES

if TYPE_CHECKING:
    from moneybin.cli.terminal import TerminalPolicy
    from moneybin.database import Database
    from moneybin.privacy.payloads.category_mappings import UnmappedSourceTermRow
    from moneybin.privacy.payloads.reviews import InvestmentFieldChoice
    from moneybin.services.account_name_reviews_service import PendingAccountName

# The rest keep their service's order, which puts the most useful first.
_SORTED_BY_ID = {"account-links", "merchant-links", "security-links", "account-names"}
_CHOICES = (Choice("accept", "Accept"), Choice("reject", "Reject"))
# What accepting and rejecting mean where the plain words would mislead.
_QUEUE_CHOICES = {
    "account-links": (
        Choice("accept", "Accept"),
        Choice("reject", "Keep standalone (reject all candidates)"),
    ),
    "merchant-links": (
        Choice("accept", "Accept"),
        Choice("reject", "New merchant (reject all candidates)"),
    ),
    "account-names": (
        Choice("keep", "Keep this name"),
        Choice("rename", "Give another name"),
    ),
    "rule-conflicts": (
        Choice("replace", "Replace the active rule with the refused one"),
        Choice("reprioritize", "Keep both, with a priority for the refused rule"),
        Choice("cancel", "Keep the active rule and discard the refused one"),
    ),
    "source-categories": (
        Choice("map", "Map to an existing category"),
        Choice("new", "Create a new category and map to it"),
        Choice("ignore", "Ignore this term"),
    ),
    "auto-rules": (
        Choice("accept", "Create this rule"),
        Choice("reject", "Dismiss this suggestion"),
    ),
}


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
    return [
        ReviewItem(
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
            )
            if estimate
            else (),
        )
        for proposal in proposals
    ]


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
                    evidence = [
                        (key.replace("_", " "), str(value))
                        for key, value in sorted(row.items())
                        if key not in {"transaction_a", "transaction_b"}
                    ]
                    for side in ("a", "b"):
                        observation = row[f"transaction_{side}"]
                        if observation is None:
                            break
                        evidence.extend(
                            (
                                f"Transaction {side.upper()} {key.replace('_', ' ')}",
                                format_money(value, "flow", minus="-")
                                if key == "amount"
                                else str(value or "-"),
                            )
                            for key, value in observation.items()
                        )
                    else:
                        pending.append(
                            ReviewItem(queue, str(row["match_id"]), tuple(evidence))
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
                            tuple(
                                (
                                    key.replace("_", " "),
                                    format_money(value, "flow")
                                    if key == "amount"
                                    else str(value),
                                )
                                for key, value in sorted(row.items())
                                if key
                                not in {"age_days", "priority_score", "decision_id"}
                            ),
                            transaction_id=str(row["transaction_id"]),
                        )
                    )
            elif queue == "account-links":
                from moneybin.cli.commands.accounts.links import overlap_cell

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
                                        f"{c.candidate_account_name} [{c.candidate_account_id}]; {c.signal}; {overlap_cell(c.overlap)}",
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
                        *_QUEUE_CHOICES.get(item.queue, _CHOICES),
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
                except UserError as exc:
                    if (
                        item.queue == "matches"
                        and exc.code == error_codes.REFRESH_MODEL_FAILED
                    ):
                        from moneybin.matching.persistence import get_match_decision

                        with get_database(read_only=True) as db:
                            committed = get_match_decision(db, item.item_id)
                        if committed is not None:
                            state = str(committed["match_status"])
                            if state == (
                                "accepted" if action == "accept" else "rejected"
                            ):
                                saved += 1
                            _show(
                                [("Match", item.item_id), ("Committed status", state)],
                                "Match decision committed; FX accounting stale",
                                policy,
                            )
                    raise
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


def _choose_category(policy: TerminalPolicy) -> dict[str, str | bool | None]:
    """Ask for one active category."""
    from moneybin.services.categorization import CategorizationService

    with get_database(read_only=True) as db:
        categories = CategorizationService(db).queries.get_active_categories()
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
def _open_to_decide(item: ReviewItem) -> Generator[Database | None, None, None]:
    """Open for writing, or yield None when the item is no longer as displayed.

    The check runs under the writer lock, after every prompt has been answered.
    """
    with get_database(read_only=False) as db:
        if _current_item(item, db=db) == item:
            yield db
            return
        typer.echo("Decision changed before writing; no decision saved.", err=True)
        yield None


def _decide_investment(item: ReviewItem, action: str, policy: TerminalPolicy) -> bool:
    from moneybin.protocol.write_contracts import (
        InvestmentFieldChoiceRequest,
        InvestmentMatchDecisionRequest,
    )
    from moneybin.services.investment_matching_service import InvestmentMatchingService
    from moneybin.services.review_decisions_service import ReviewDecisionsService

    if action == "accept":
        request = InvestmentMatchDecisionRequest(
            kind="investment_match",
            decision_id=item.item_id,
            decision="accept",
            field_choices=[
                InvestmentFieldChoiceRequest(
                    conflict_id=conflict.conflict_id,
                    choice_id=choose_required(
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
            ],
        )
    else:
        request = InvestmentMatchDecisionRequest(
            kind="investment_match", decision_id=item.item_id, decision="reject"
        )
    with _open_to_decide(item) as db:
        if db is None:
            return False
        try:
            ReviewDecisionsService(db, actor="cli").apply_ordinary([request])
        except UserError as exc:
            # The decision commits before the reports that read it are rebuilt.
            if exc.code == error_codes.REFRESH_MODEL_FAILED and all(
                row["proposal_id"] != item.item_id
                for row in InvestmentMatchingService(db).pending()
            ):
                raise SavedDecisionError(exc) from None
            raise
    return True


def _decide_rule_conflict(
    item: ReviewItem, action: str, policy: TerminalPolicy
) -> bool:
    from moneybin.services.categorization import (
        CategorizationService,
        ConflictDecision,
    )

    priority: int | None = None
    while action == "reprioritize" and priority is None:
        answer = typer.prompt(
            f"Priority for the refused rule ({RULE_PRIORITY_MIN}-{RULE_PRIORITY_MAX}, "
            "lower runs first)",
            type=int,
        )
        if RULE_PRIORITY_MIN <= answer <= RULE_PRIORITY_MAX:
            priority = answer
        else:
            typer.echo(
                f"{answer} is outside {RULE_PRIORITY_MIN}-{RULE_PRIORITY_MAX}.",
                err=True,
            )
    with _open_to_decide(item) as db:
        if db is None:
            return False
        CategorizationService(db).conflicts.decide(
            [
                ConflictDecision(
                    conflict_id=item.item_id,
                    resolution=cast(
                        Literal["replace", "reprioritize", "cancel"], action
                    ),
                    priority=priority,
                )
            ],
            actor="cli",
        )
    return True


def _decide_source_category(
    item: ReviewItem, action: str, policy: TerminalPolicy
) -> bool:
    from moneybin.services.categorization import CategorizationService

    term = item.source_term
    if term is None:
        raise ValueError("A source-category item carries its term")
    category_id = (
        str(_choose_category(policy)["category_id"]) if action == "map" else None
    )
    new_category = typer.prompt("New category name") if action == "new" else None
    with _open_to_decide(item) as db:
        if db is None:
            return False
        try:
            mapping = CategorizationService(db).resolve_source_term(
                source_type=term.source_type,
                source_origin=term.source_origin,
                category=term.category,
                subcategory=term.subcategory,
                category_id=category_id,
                new_category=new_category,
                ignore=action == "ignore",
                actor="cli",
            )
        except UserError as exc:
            if exc.code == error_codes.REFRESH_CATEGORIZE_FAILED:
                raise SavedDecisionError(exc) from None
            if exc.code == error_codes.TAXONOMY_CATEGORY_ALREADY_EXISTS:
                typer.echo(format_cli_attention(exc.message), err=True)
                typer.echo("The term stays pending; map it to that category.", err=True)
                raise LeftPendingError from None
            raise
    if action != "ignore":
        typer.echo(f"Transactions categorized: {mapping.categorized:,}")
    return True


def _decide_auto_rule(item: ReviewItem, action: str, policy: TerminalPolicy) -> bool:
    from moneybin.services.auto_rule_service import AutoRuleService

    accepted = [item.item_id] if action == "accept" else []
    allowed: set[str] = set()
    while True:
        with _open_to_decide(item) as db:
            if db is None:
                return False
            impact = (
                AutoRuleService(db)
                .decide(
                    expected_pending_ids=[item.item_id],
                    accept=accepted,
                    reject=[] if accepted else [item.item_id],
                    actor="cli",
                    allow_broad_ids=allowed,
                )
                .impact
            )
        if not (impact.refused_broad or impact.refused_unselective):
            break
        # The service refuses these until someone takes the risk explicitly, so
        # ask with the connection closed and send the answer back.
        typer.echo(
            format_cli_attention(
                "This rule matches far more transactions than the evidence behind it."
                if impact.refused_broad
                else "This rule's pattern is too short to match one merchant."
            ),
            err=True,
        )
        if (
            choose_required(
                None,
                choices=(
                    Choice("keep", "Leave it pending"),
                    Choice("allow", "Create it anyway"),
                ),
                flag="what to do",
                policy=policy,
            )
            == "keep"
        ):
            raise LeftPendingError
        allowed = {item.item_id}
    if accepted:
        typer.echo(f"Transactions categorized: {impact.newly_categorized}")
    return True


_DECIDERS: dict[str, Callable[[ReviewItem, str, TerminalPolicy], bool]] = {
    "investment-matches": _decide_investment,
    "rule-conflicts": _decide_rule_conflict,
    "source-categories": _decide_source_category,
    "auto-rules": _decide_auto_rule,
}


def apply_decision(item: ReviewItem, action: str, policy: TerminalPolicy) -> bool:
    """Use each domain's existing decision service and confirmation boundary."""
    if item.queue in _DECIDERS:
        return _DECIDERS[item.queue](item, action, policy)
    target: str | None = None
    category: dict[str, str | bool | None] | None = None
    decision_id = item.item_id
    if item.candidates:
        if action == "accept" or item.queue == "security-links":
            selected = choose_required(
                None,
                choices=tuple(
                    Choice(
                        c.decision_id,
                        f"{c.label} [{c.target_id}] (decision {c.decision_id})",
                    )
                    for c in item.candidates
                ),
                flag="identity target",
                policy=policy,
            )
            candidate = next(c for c in item.candidates if c.decision_id == selected)
        else:
            # The service rejects every sibling in this explicitly rejected group.
            candidate = item.candidates[0]
        decision_id = candidate.decision_id
        if action == "accept":
            target = candidate.target_id
    if item.queue == "categorize" and action == "accept":
        category = _choose_category(policy)
    new_name = item.account_name
    if action == "rename":
        new_name = _ask_name(item.item_id)
    # The last prompt can span a concurrent decision/import, so re-read again.
    if _current_item(item) != item:
        typer.echo(
            "Decision changed while choosing its target; no decision saved.", err=True
        )
        return False
    if item.queue == "account-links":
        from moneybin.cli.commands.accounts.links import (
            confirm_merge,
            merge_drift_check,
            report_rematch,
        )
        from moneybin.orchestration.refresh import step_outcome
        from moneybin.services.account_links_service import AccountLinksService

        approved = confirm_merge(decision_id, target) if target is not None else None
        with get_database(read_only=False) as db:
            if _current_item(item, db=db) != item:
                typer.echo(
                    "Decision changed before writing; no decision saved.", err=True
                )
                return False
            rematch = AccountLinksService(db, actor="cli").set(
                decision_id,
                target_account_id=target,
                decided_by="user",
                verify_accept=merge_drift_check(db, decision_id, approved),
            )
        for note in report_rematch(rematch):
            typer.echo(note, err=True)
        # The merge is durable even when its follow-up refresh fails.
        if rematch is not None and (
            rematch.error is not None or step_outcome(rematch).transform_blocked
        ):
            typer.echo("Account decision saved; follow-up rebuild failed.", err=True)
            raise SavedDecisionError()
        return True
    with get_database(read_only=False) as db:
        # The writer lock closes the gap after the last read-only check.
        if _current_item(item, db=db) != item:
            typer.echo("Decision changed before writing; no decision saved.", err=True)
            return False
        if item.queue == "matches":
            from moneybin.cli.utils import warn_transfers_retired
            from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
            from moneybin.services.matching_service import MatchingService

            result = MatchingService(db).set_status(
                item.item_id,
                status="accepted" if action == "accept" else "rejected",
                actor="cli",
            )
            warn_transfers_retired(
                result.transfers_retired,
                cause=RETIRED_SIDES_COLLAPSED,
                rematch_follow_up=True,
            )
            if result.match_status != (
                "accepted" if action == "accept" else "rejected"
            ):
                typer.echo(
                    f"Requested decision did not stand: {result.match_status}.",
                    err=True,
                )
                raise typer.Exit(1)
        elif item.queue == "categorize":
            if category is not None:
                from moneybin.services.categorization import CategorizationService

                # The review service resolves labels; they must still name the chosen ID.
                targets = [
                    row
                    for row in CategorizationService(db).queries.get_active_categories()
                    if row["category"] == category["category"]
                    and row["subcategory"] == category["subcategory"]
                ]
                if len(targets) != 1 or any(
                    targets[0].get(field) != category.get(field)
                    for field in ("category_id", "category", "subcategory", "class")
                ):
                    typer.echo(
                        "Category target changed or is ambiguous; no decision saved.",
                        err=True,
                    )
                    return False
            from moneybin.protocol.write_contracts import CategorizationDecisionRequest
            from moneybin.services.review_decisions_service import (
                ReviewDecisionsService,
            )

            request = (
                CategorizationDecisionRequest(
                    kind="categorization",
                    decision_id=item.item_id,
                    decision="accept" if action == "accept" else "reject",
                )
                if category is None
                else CategorizationDecisionRequest(
                    kind="categorization",
                    decision_id=item.item_id,
                    decision="accept",
                    category=cast(str, category["category"]),
                    subcategory=cast(str | None, category["subcategory"]),
                )
            )
            ReviewDecisionsService(db, actor="cli").apply_ordinary([request])
        elif item.queue == "account-names":
            from moneybin.services.account_service import AccountService

            AccountService(db).settings_update(
                item.item_id, account_name=new_name, actor="cli"
            )
        elif item.queue == "merchant-links":
            from moneybin.services.merchant_links_service import MerchantLinksService

            MerchantLinksService(db, actor="cli").set(
                decision_id, target_merchant_id=target, decided_by="user"
            )
        elif item.queue == "security-links":
            from moneybin.services.security_links_service import SecurityLinksService

            service = SecurityLinksService(db, actor="cli")
            if target is not None:
                try:
                    result_kind = service.accept(
                        decision_id, into=target, decided_by="user"
                    )
                except UserError as exc:
                    if exc.code == error_codes.REFRESH_MODEL_FAILED:
                        committed = service.decision_by_id(decision_id)
                        if (
                            committed is not None
                            and committed["status"] == "accepted"
                            and committed.get("reversed_at") is None
                            and committed["candidate_security_id"] == target
                        ):
                            _show(
                                [
                                    ("Decision", decision_id),
                                    ("Committed status", "accepted"),
                                ],
                                "Security decision committed; reports stale",
                                policy,
                            )
                            raise SavedDecisionError(exc) from None
                    raise
                typer.echo(f"Security decision saved: {result_kind}.")
            else:
                service.reject_merge(decision_id, decided_by="user")
        else:
            raise ValueError(f"No interactive decision for {item.queue!r}")
    return True
