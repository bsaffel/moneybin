"""The answers each review queue takes, and the one path that saves them.

``moneybin review decide`` and ``moneybin review --interactive`` differ only in
how they collect an :class:`Answer`; both save it through :func:`save_answer`.
"""

from __future__ import annotations

from collections.abc import Callable, Container, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Literal, cast

from moneybin import error_codes
from moneybin.cli.prompts import Choice
from moneybin.cli.utils import terminal_safe_line
from moneybin.errors import UserError

if TYPE_CHECKING:
    from moneybin.database import Database
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.privacy.payloads.reviews import RuleConflictImpact
    from moneybin.protocol.write_contracts import (
        IdentityDecisionRequest,
        OrdinaryReviewDecisionRequest,
    )
    from moneybin.services.identity_confirmation import AccountLedgerFacts
    from moneybin.services.review_decisions_service import IdentityDecisionPlan

# Every declared queue's answers, by its ``--type`` value.
ANSWERS: dict[str, tuple[Choice, ...]] = {
    "matches": (Choice("accept", "Accept"), Choice("reject", "Reject")),
    "investment-matches": (Choice("accept", "Accept"), Choice("reject", "Reject")),
    "categorize": (Choice("accept", "Accept"), Choice("reject", "Reject")),
    "account-links": (
        Choice("accept", "Accept"),
        Choice("reject", "Keep standalone (reject all candidates)"),
    ),
    "merchant-links": (
        Choice("accept", "Accept"),
        Choice("reject", "New merchant (reject all candidates)"),
    ),
    "security-links": (Choice("accept", "Accept"), Choice("reject", "Reject")),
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

REFUSED_BROAD = "matches far more transactions than the evidence behind it"
REFUSED_SHORT = "its pattern is too short to match one merchant"


@dataclass(frozen=True, slots=True)
class Answer:
    """One answer and whatever it needs besides the word itself."""

    word: str
    into: str | None = None
    """The account, merchant, security or category id it points at."""
    name: str | None = None
    priority: int | None = None
    field_choices: tuple[tuple[str, str], ...] = ()
    """An investment match's (conflict id, choice id) pairs."""
    allow_broad: bool = False
    keep_name: Literal["survivor", "absorbed"] = "survivor"


@dataclass(frozen=True, slots=True)
class SavedItem:
    """What one item committed as, and why when that is not what was asked."""

    decision_id: str
    status: str
    problem: str | None = None


@dataclass(frozen=True, slots=True)
class SavedAnswer:
    """What saving one answer did."""

    items: tuple[SavedItem, ...]
    note: str | None = None
    categorized: int | None = None
    recategorized: int | None = None
    transfers_retired: int | None = None
    rule_conflict_impact: RuleConflictImpact | None = None
    rematch: RefreshResult | None = field(default=None, compare=False)


# Mapped to themselves so every code that reaches ``--output json`` is a declared
# constant; the scan that proves it reads literals, not a service's dict.
_REASON_CODES = {
    code: code
    for code in (
        error_codes.MUTATION_INVALID_INPUT,
        error_codes.MUTATION_NOT_FOUND,
        error_codes.MUTATION_CONSTRAINT_VIOLATION,
        error_codes.MUTATION_NOTHING_TO_DO,
    )
}


def _explain_refusal(exc: UserError) -> UserError:
    """Put a batch refusal's per-item reasons into its message.

    The services keep them in ``details``, which text output never prints.
    """
    details = exc.details or {}
    code = exc.code
    errors: list[dict[str, object]] = details.get("errors") or []
    stale: list[str] = details.get("decision_ids") or []
    if len(errors) == 1:
        message = str(errors[0]["reason"])
        code = _REASON_CODES.get(str(errors[0]["code"]), exc.code)
    elif errors:
        message = "Nothing was saved. " + " ".join(
            f"{error['decision_id']}: {error['reason']}" for error in errors
        )
    elif stale:
        message = f"Nothing was saved. Not waiting for a decision: {', '.join(stale)}."
    else:
        return exc
    return UserError(
        message,
        code=code,
        hint=exc.hint,
        details=details,
        recovery_actions=exc.recovery_actions,
    )


@contextmanager
def explained_refusals() -> Generator[None]:
    """Re-raise a batch refusal with its per-item reasons in the message."""
    try:
        yield
    except UserError as exc:
        explained = _explain_refusal(exc)
        if explained is exc:
            raise
        raise explained from exc


def _save_ordinary(
    db: Database, requests: Sequence[OrdinaryReviewDecisionRequest]
) -> SavedAnswer:
    from moneybin.services.review_decisions_service import ReviewDecisionsService

    applied = ReviewDecisionsService(db, actor="cli").apply_ordinary(list(requests))
    return SavedAnswer(
        items=tuple(
            SavedItem(
                item.request.decision_id,
                item.status,
                "an accepted transfer already claims the merged pair, and the "
                "earlier decision stands"
                if item.status == "reversed"
                else None,
            )
            for item in applied.items
        ),
        transfers_retired=applied.transfers_retired,
    )


def _save_matches(db: Database, ids: Sequence[str], answer: Answer) -> SavedAnswer:
    from moneybin.protocol.write_contracts import MatchDecisionRequest

    return _save_ordinary(
        db,
        [
            MatchDecisionRequest(
                kind="match",
                decision_id=item_id,
                decision=cast(Literal["accept", "reject"], answer.word),
            )
            for item_id in ids
        ],
    )


def _save_investment_matches(
    db: Database, ids: Sequence[str], answer: Answer
) -> SavedAnswer:
    from moneybin.protocol.write_contracts import (
        InvestmentFieldChoiceRequest,
        InvestmentMatchDecisionRequest,
    )

    return _save_ordinary(
        db,
        [
            InvestmentMatchDecisionRequest(
                kind="investment_match",
                decision_id=item_id,
                decision="accept",
                field_choices=[
                    InvestmentFieldChoiceRequest(conflict_id=conflict, choice_id=choice)
                    for conflict, choice in answer.field_choices
                ],
            )
            if answer.word == "accept"
            else InvestmentMatchDecisionRequest(
                kind="investment_match", decision_id=item_id, decision="reject"
            )
            for item_id in ids
        ],
    )


def _save_categorize(db: Database, ids: Sequence[str], answer: Answer) -> SavedAnswer:
    from moneybin.protocol.write_contracts import CategorizationDecisionRequest
    from moneybin.services.categorization import CategorizationService

    if answer.word == "reject":
        return _save_ordinary(
            db,
            [
                CategorizationDecisionRequest(
                    kind="categorization", decision_id=item_id, decision="reject"
                )
                for item_id in ids
            ],
        )
    active = CategorizationService(db).queries.get_active_categories()
    chosen = next((row for row in active if row["category_id"] == answer.into), None)
    if chosen is None:
        raise UserError(
            "--into does not name an active category.",
            code=error_codes.TAXONOMY_CATEGORY_NOT_FOUND,
            hint="Run 'moneybin categories list' to see the category ids.",
        )
    # The request names the category by label, so the label has to be unique.
    label = (chosen["category"], chosen["subcategory"])
    if sum((row["category"], row["subcategory"]) == label for row in active) > 1:
        raise UserError(
            "Several active categories share this category's name.",
            code=error_codes.MUTATION_AMBIGUOUS,
            hint="Rename or disable one of them, then answer again.",
        )
    return _save_ordinary(
        db,
        [
            CategorizationDecisionRequest(
                kind="categorization",
                decision_id=item_id,
                decision="accept",
                category=cast(str, chosen["category"]),
                subcategory=cast("str | None", chosen["subcategory"]),
            )
            for item_id in ids
        ],
    )


def identity_requests(
    queue: str, ids: Sequence[str], answer: Answer
) -> list[IdentityDecisionRequest]:
    """The link decisions an answer asks for."""
    from moneybin.protocol.write_contracts import (
        AccountLinkDecisionRequest,
        MerchantLinkDecisionRequest,
        SecurityLinkDecisionRequest,
    )

    requests: list[IdentityDecisionRequest] = []
    for item_id in ids:
        if queue == "account-links":
            requests.append(
                AccountLinkDecisionRequest(
                    kind="account_link",
                    decision_id=item_id,
                    decision="accept",
                    target_id=answer.into,
                    keep_name=answer.keep_name,
                )
                if answer.word == "accept"
                else AccountLinkDecisionRequest(
                    kind="account_link", decision_id=item_id, decision="reject"
                )
            )
        elif queue == "merchant-links":
            requests.append(
                MerchantLinkDecisionRequest(
                    kind="merchant_link",
                    decision_id=item_id,
                    decision="accept",
                    target_id=answer.into,
                )
                if answer.word == "accept"
                else MerchantLinkDecisionRequest(
                    kind="merchant_link", decision_id=item_id, decision="reject"
                )
            )
        else:
            requests.append(
                SecurityLinkDecisionRequest(
                    kind="security_link",
                    decision_id=item_id,
                    decision="accept",
                    target_id=answer.into,
                )
                if answer.word == "accept"
                else SecurityLinkDecisionRequest(
                    kind="security_link", decision_id=item_id, decision="reject"
                )
            )
    return requests


def _one_line_names(side: AccountLedgerFacts) -> AccountLedgerFacts:
    """Keep a source's text from adding lines or escapes to the merge prompt."""
    return replace(
        side,
        account_name=terminal_safe_line(side.account_name),
        subtype=terminal_safe_line(side.subtype) if side.subtype else None,
        currency_code=(
            terminal_safe_line(side.currency_code) if side.currency_code else None
        ),
    )


def preview_account_merge(
    db: Database, decision_id: str, answer: Answer
) -> tuple[IdentityDecisionPlan, str]:
    """What an account merge would move, and the sentence that says so."""
    from moneybin.services.account_links_service import AccountLinksService
    from moneybin.services.identity_confirmation import identity_confirm_message
    from moneybin.services.review_decisions_service import ReviewDecisionsService

    with explained_refusals():
        plan = ReviewDecisionsService(db, actor="cli").plan_identity(
            identity_requests("account-links", [decision_id], answer)
        )
    (item,) = plan.items
    facts = AccountLinksService(db, actor="cli").merge_facts(
        absorbed_account_id=item.source_id,
        survivor_account_id=item.target_id,
        keep_name=answer.keep_name,
    )
    facts = replace(
        facts,
        absorbed=_one_line_names(facts.absorbed),
        survivor=_one_line_names(facts.survivor),
    )
    return plan, identity_confirm_message(
        plan.blast_radius, surface="cli", merges=[facts], kinds=["account_link"]
    )


def _save_links(
    db: Database,
    queue: str,
    ids: Sequence[str],
    answer: Answer,
    approved: IdentityDecisionPlan | None,
) -> SavedAnswer:
    from moneybin.services.review_decisions_service import ReviewDecisionsService
    from moneybin.services.security_links_service import SecurityLinksService

    def verify(live: IdentityDecisionPlan) -> None:
        if approved is not None and live != approved:
            raise UserError(
                "This merge changed while the confirmation was open, so nothing "
                "was written. Run the command again to see what it moves now.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
            )

    plan = ReviewDecisionsService(db, actor="cli").apply_identity(
        identity_requests(queue, ids, answer), verify=verify
    )
    note = None
    if queue == "security-links" and answer.word == "accept":
        ref_kinds = [
            str(cast("dict[str, Any]", item.before_state)["decision"]["ref_kind"])
            for item in plan.items
        ]
        note = (
            "Linked for prices only; nothing was merged or deleted."
            if all(map(SecurityLinksService.binds_a_feed_key, ref_kinds))
            else "Merged into the chosen security."
        )
    return SavedAnswer(
        items=tuple(
            SavedItem(item.request.decision_id, item.status) for item in plan.items
        ),
        note=note,
        transfers_retired=(
            None if plan.rematch is None else plan.rematch.transfers_retired
        ),
        rematch=plan.rematch,
    )


def _save_account_names(
    db: Database, ids: Sequence[str], answer: Answer
) -> SavedAnswer:
    from moneybin.services.account_name_reviews_service import AccountNameReviewsService
    from moneybin.services.account_service import AccountService

    pending = {
        account.account_id: account.account_name
        for account in AccountNameReviewsService(db).pending()
    }
    _require_waiting(ids, pending)
    service = AccountService(db)
    for account_id in ids:
        service.settings_update(
            account_id, account_name=answer.name or pending[account_id], actor="cli"
        )
    status = "kept" if answer.word == "keep" else "renamed"
    return SavedAnswer(items=tuple(SavedItem(item_id, status) for item_id in ids))


def _save_rule_conflicts(
    db: Database, ids: Sequence[str], answer: Answer
) -> SavedAnswer:
    from moneybin.privacy.payloads.reviews import RuleConflictImpact
    from moneybin.services.categorization import CategorizationService, ConflictDecision

    resolved = CategorizationService(db).conflicts.decide(
        [
            ConflictDecision(
                conflict_id=item_id,
                resolution=cast(
                    Literal["replace", "reprioritize", "cancel"], answer.word
                ),
                priority=answer.priority,
            )
            for item_id in ids
        ],
        actor="cli",
    )
    return SavedAnswer(
        items=tuple(SavedItem(item.conflict_id, "resolved") for item in resolved),
        rule_conflict_impact=RuleConflictImpact(
            resolved=len(resolved),
            activated_rule_ids=[
                item.rule_id for item in resolved if item.rule_id is not None
            ],
            superseded_rule_ids=[
                rule_id for item in resolved for rule_id in item.superseded_rule_ids
            ],
        ),
    )


def _save_source_categories(
    db: Database, ids: Sequence[str], answer: Answer
) -> SavedAnswer:
    """Map or ignore imported terms, including ones already decided."""
    from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
    from moneybin.services.categorization import CategorizationService

    service = CategorizationService(db)
    terms = {
        CategorySourceMapRepo.target_id(
            term.source_type, term.source_origin, term.category, term.subcategory or ""
        ): term
        for term in (
            *service.queries.list_unmapped_source_terms(),
            *service.queries.list_source_term_mappings(),
        )
    }
    _require_waiting(ids, terms)
    mappings = [
        service.resolve_source_term(
            source_type=terms[item_id].source_type,
            source_origin=terms[item_id].source_origin,
            category=terms[item_id].category,
            subcategory=terms[item_id].subcategory,
            category_id=answer.into,
            new_category=answer.name,
            ignore=answer.word == "ignore",
            actor="cli",
        )
        for item_id in ids
    ]
    status = "ignored" if answer.word == "ignore" else "mapped"
    return SavedAnswer(
        items=tuple(SavedItem(item_id, status) for item_id in ids),
        categorized=sum(mapping.categorized for mapping in mappings),
        recategorized=sum(mapping.recategorized for mapping in mappings),
    )


def _save_auto_rules(db: Database, ids: Sequence[str], answer: Answer) -> SavedAnswer:
    from moneybin.services.auto_rule_service import AutoRuleService

    accept = list(ids) if answer.word == "accept" else []
    result = AutoRuleService(db).decide(
        expected_pending_ids=list(ids),
        accept=accept,
        reject=[] if accept else list(ids),
        actor="cli",
        allow_broad_ids=set(accept) if answer.allow_broad else None,
    )
    problems = {
        **dict.fromkeys(result.impact.refused_broad, REFUSED_BROAD),
        **dict.fromkeys(result.impact.refused_unselective, REFUSED_SHORT),
    }
    return SavedAnswer(
        items=tuple(
            SavedItem(item_id, result.statuses[item_id], problems.get(item_id))
            for item_id in ids
        ),
        categorized=result.impact.newly_categorized if accept else None,
    )


def _require_waiting(ids: Sequence[str], known: Container[str]) -> None:
    missing = [item_id for item_id in ids if item_id not in known]
    if missing:
        raise UserError(
            f"Nothing was saved. Not found in this review: {', '.join(missing)}.",
            code=error_codes.MUTATION_NOT_FOUND,
        )


_SAVERS: dict[str, Callable[[Database, Sequence[str], Answer], SavedAnswer]] = {
    "matches": _save_matches,
    "investment-matches": _save_investment_matches,
    "categorize": _save_categorize,
    "account-names": _save_account_names,
    "rule-conflicts": _save_rule_conflicts,
    "source-categories": _save_source_categories,
    "auto-rules": _save_auto_rules,
}


def save_answer(
    db: Database,
    queue: str,
    ids: Sequence[str],
    answer: Answer,
    *,
    approved: IdentityDecisionPlan | None = None,
) -> SavedAnswer:
    """Save one answer to one or more items of one queue.

    ``approved`` is the merge a person confirmed; the write is refused when it
    no longer matches.
    """
    with explained_refusals():
        if queue.endswith("-links"):
            return _save_links(db, queue, ids, answer, approved)
        return _SAVERS[queue](db, ids, answer)
