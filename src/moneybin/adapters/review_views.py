"""The rows and paging of every review queue, for `reviews` and `moneybin review list`."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, cast

from moneybin import error_codes
from moneybin.adapters.matching_adapters import (
    match_history_row,
    match_pending_row,
    matches_display_currency,
)
from moneybin.database import Database
from moneybin.errors import (
    UserError,
)
from moneybin.privacy.payloads.accounts import LinkHistoryRow, LinkPendingGroup
from moneybin.privacy.payloads.categorize import (
    AutoReviewProposalRow,
    PendingTxnRow,
)
from moneybin.privacy.payloads.investments import (
    SecurityLinkHistoryRow,
)
from moneybin.privacy.payloads.merchants import (
    MerchantLinkHistoryRow,
)
from moneybin.privacy.payloads.reviews import (
    AccountLinkHistoryDetails,
    AccountLinkPendingDetails,
    AccountLinkReviewRow,
    AccountNameHistoryDetails,
    AccountNamePendingDetails,
    AccountNameReviewRow,
    AutoRuleHistoryDetails,
    AutoRulePendingDetails,
    AutoRuleReviewRow,
    CategorizationHistoryDetails,
    CategorizationPendingDetails,
    CategorizationReviewRow,
    MatchHistoryDetails,
    MatchPendingDetails,
    MatchReviewRow,
    MerchantLinkHistoryDetails,
    MerchantLinkPendingDetails,
    MerchantLinkReviewRow,
    ReviewQueueKind,
    ReviewsAccountLinksView,
    ReviewsAccountNamesView,
    ReviewsAutoRulesView,
    ReviewsCategorizationView,
    ReviewsCoarsePayload,
    ReviewsInvestmentMatchesView,
    ReviewsMatchesView,
    ReviewsMerchantLinksView,
    ReviewsRuleConflictsView,
    ReviewsSecurityLinksView,
    ReviewsSourceCategoriesView,
    ReviewsSummaryView,
    ReviewStatus,
    RuleConflictHistoryDetails,
    RuleConflictMatcher,
    RuleConflictPendingDetails,
    RuleConflictReviewRow,
    SecurityLinkHistoryDetails,
    SecurityLinkPendingDetails,
    SecurityLinkReviewRow,
    SourceCategoryHistoryDetails,
    SourceCategoryPendingDetails,
    SourceCategoryReviewRow,
)
from moneybin.protocol.envelope import UNSET
from moneybin.protocol.pagination import (
    InvalidKeysetCursorError,
    KeysetPosition,
    KeysetScalar,
    SortDirection,
    canonical_iso_date,
    canonical_iso_timestamp,
    canonicalize_keyset_element,
    paginate_keyset,
    read_cursor,
    reject_inverted_keyset,
    validate_keyset_shape,
)
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.account_name_reviews_service import AccountNameReviewsService
from moneybin.services.account_resolution_types import UNNAMED_ACCOUNT_LABEL
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import (
    CategorizationService,
)
from moneybin.services.matching_service import MatchingService
from moneybin.services.merchant_links_service import MerchantLinksService
from moneybin.services.security_links_service import SecurityLinksService
from moneybin.temporal import format_utc


def _text(value: object | None) -> str | None:
    """Return a stable textual timestamp/date without inventing one."""
    if isinstance(value, datetime):
        return format_utc(value)
    return str(value) if value is not None else None


def _review_scope(kind: ReviewQueueKind, status: ReviewStatus) -> dict[str, object]:
    """Version only queues whose leading key denotes an instant."""
    scope: dict[str, object] = {"kind": kind, "status": status}
    if _review_order(kind, status).leading == "instant":
        scope["temporal_contract"] = 2
    return scope


def _instant_text(value: object | None) -> str:
    """Canonicalize a declared instant key, retaining the missing-value sentinel."""
    text = _text(value)
    return canonical_iso_timestamp(text) if text else ""


def _review_position(
    cursor: str | None,
    *,
    kind: ReviewQueueKind,
    status: ReviewStatus,
) -> KeysetPosition | None:
    """Decode a keyset cursor and reject cross-queue or cross-status reuse."""
    order = _review_order(kind, status)

    def check(position: KeysetPosition) -> KeysetPosition:
        validate_keyset_shape(position, key_types=order.types)
        canonical = _canonical_review_position(position, order.leading)
        reject_inverted_keyset(canonical, order.directions)
        return canonical

    return read_cursor(
        cursor,
        namespace="reviews",
        scope=_review_scope(kind, status),
        invalid=UserError(
            "Invalid review pagination cursor. Restart pagination without a cursor.",
            code=error_codes.REVIEW_CURSOR_INVALID,
        ),
        check=check,
    )


def _canonical_review_position(
    position: KeysetPosition, leading: Literal["instant", "date"] | None
) -> KeysetPosition:
    """Normalize this queue's leading temporal key, if it has one.

    A history queue keys on the instant a decision was made; the pending
    categorization queue keys on a transaction *day*. Canonicalizing one as the
    other would rewrite the key into a spelling no row produces, so the page
    would match nothing at all rather than mis-order — which is why the shape
    is declared per queue rather than guessed from the value.
    """
    if leading is None:
        return position
    canonicalize = (
        canonical_iso_timestamp if leading == "instant" else canonical_iso_date
    )

    def normalize(value: str) -> str:
        # `_ReviewOrder.key` substitutes "" for a row carrying no timestamp, so
        # the empty key is one a page can mint and must survive normalization.
        return value if value == "" else canonicalize(value)

    return canonicalize_keyset_element(position, index=0, canonicalize=normalize)


def _pending_categorization_rows(
    service: CategorizationService,
) -> list[CategorizationReviewRow]:
    """Project the pending categorization list into normalized rows.

    A fact without ``is_categorizable`` (upgraded, not yet refreshed)
    propagates as ``INFRA_SCHEMA_DRIFT`` rather than degrading to an empty
    queue: the queue's contents are unknown, not zero — and the summary already
    reports one broken queue as ``unavailable`` instead of failing the
    aggregate.
    """
    raw_rows = service.list_pending_review_transactions(limit=None) or []
    ordered = sorted(
        raw_rows,
        key=lambda row: (
            _text(row.get("txn_date")) or "",
            str(row["transaction_id"]),
        ),
        reverse=True,
    )
    result: list[CategorizationReviewRow] = []
    for row in ordered:
        transaction = PendingTxnRow(
            transaction_id=str(row["transaction_id"]),
            transaction_date=_text(row.get("txn_date")),
            amount=(
                float(cast(Decimal, row["amount"]))
                if row.get("amount") is not None
                else None
            ),
            currency_code=cast(str | None, row.get("currency_code")),
            description=cast(str | None, row.get("description")),
            memo=cast(str | None, row.get("memo")),
            account_id=cast(str | None, row.get("account_id")),
            age_days=(
                int(cast(int, row["age_days"]))
                if row.get("age_days") is not None
                else None
            ),
            pending_transfer_match=bool(row.get("pending_transfer_match", False)),
        )
        summary = transaction.description or f"Transaction {transaction.transaction_id}"
        result.append(
            CategorizationReviewRow(
                decision_id=str(row["decision_id"]),
                status="pending",
                created_at=transaction.transaction_date,
                summary=summary,
                details=CategorizationPendingDetails(transaction=transaction),
            )
        )
    return result


def _categorization_history_rows(
    service: CategorizationService,
) -> list[CategorizationReviewRow]:
    """Project canonical categorization decisions into history rows."""
    result: list[CategorizationReviewRow] = []
    for decision in service.review_decisions.history():
        transaction_id = str(decision["transaction_id"])
        category = cast(str | None, decision.get("category"))
        subcategory = cast(str | None, decision.get("subcategory"))
        summary = (
            f"{category} / {subcategory}"
            if category is not None and subcategory
            else category
            or ("Superseded" if decision["status"] == "superseded" else "Rejected")
        )
        result.append(
            CategorizationReviewRow(
                decision_id=str(decision["decision_id"]),
                status=str(decision["status"]),
                created_at=_text(decision.get("decided_at")),
                summary=summary,
                details=CategorizationHistoryDetails(
                    transaction_id=transaction_id,
                    decision_status=cast(
                        Literal["accepted", "rejected", "superseded"],
                        decision["status"],
                    ),
                    category_id=cast(str | None, decision.get("category_id")),
                    category=category,
                    subcategory=subcategory,
                    categorized_by=str(
                        decision.get("categorized_by")
                        or decision.get("decided_by")
                        or "unknown"
                    ),
                    merchant_id=cast(str | None, decision.get("merchant_id")),
                    confidence=(
                        float(cast(Decimal, decision["confidence"]))
                        if decision.get("confidence") is not None
                        else None
                    ),
                    rule_id=cast(str | None, decision.get("rule_id")),
                    source_type=str(decision.get("source_type") or "internal"),
                    reversed_at=_text(decision.get("reversed_at")),
                    reversed_by=cast(str | None, decision.get("reversed_by")),
                ),
            )
        )
    return result


def _pending_auto_rule_rows(service: AutoRuleService) -> list[AutoRuleReviewRow]:
    """Project the complete auto-rule proposal queue with blast-radius fields."""
    result = service.review(limit=service.count_pending_proposals())
    return [
        AutoRuleReviewRow(
            decision_id=str(proposal["proposed_rule_id"]),
            status="pending",
            created_at=None,
            summary=(
                f"{proposal.get('merchant_pattern') or 'Unnamed pattern'} → "
                f"{proposal.get('category') or 'Uncategorized'}"
            ),
            details=AutoRulePendingDetails(
                proposal=AutoReviewProposalRow(
                    proposed_rule_id=str(proposal["proposed_rule_id"]),
                    merchant_pattern=cast(
                        str | None,
                        proposal.get("merchant_pattern"),
                    ),
                    match_type=cast(str | None, proposal.get("match_type")),
                    category=cast(str | None, proposal.get("category")),
                    subcategory=cast(str | None, proposal.get("subcategory")),
                    trigger_count=int(cast(int, proposal.get("trigger_count") or 0)),
                    sample_txn_ids=[
                        str(value)
                        for value in cast(
                            list[object],
                            proposal.get("sample_txn_ids") or [],
                        )
                    ],
                    estimated_match_count=int(
                        proposal.get("estimated_match_count") or 0
                    ),
                    is_broad=bool(proposal.get("is_broad", False)),
                )
            ),
        )
        for proposal in result.proposals
    ]


def _auto_rule_history_rows(service: AutoRuleService) -> list[AutoRuleReviewRow]:
    """Project terminal auto-rule proposal decisions."""
    rows: list[AutoRuleReviewRow] = []
    for proposal in service.list_proposal_history():
        status = cast(
            Literal["approved", "rejected", "superseded"],
            proposal["status"],
        )
        rows.append(
            AutoRuleReviewRow(
                decision_id=str(proposal["proposed_rule_id"]),
                status=status,
                created_at=_text(
                    proposal.get("decided_at") or proposal.get("proposed_at")
                ),
                summary=(
                    f"{proposal.get('merchant_pattern') or 'Unnamed pattern'} → "
                    f"{proposal.get('category') or 'Uncategorized'}"
                ),
                details=AutoRuleHistoryDetails(
                    merchant_pattern=str(proposal["merchant_pattern"]),
                    match_type=str(proposal["match_type"]),
                    category=str(proposal["category"]),
                    subcategory=cast(str | None, proposal.get("subcategory")),
                    trigger_count=int(cast(int, proposal.get("trigger_count") or 0)),
                    sample_txn_ids=[
                        str(value)
                        for value in cast(
                            list[object],
                            proposal.get("sample_txn_ids") or [],
                        )
                    ],
                    decision_status=status,
                    rule_id=cast(str | None, proposal.get("rule_id")),
                    decided_by=cast(str | None, proposal.get("decided_by")),
                ),
            )
        )
    return rows


def _match_summary(match_type: str, score: float | None) -> str:
    """One-line match summary, saying "unscored" rather than "0.00 confidence".

    An exact-id match records no score; printing 0.00 would tell the agent the
    engine compared the pair and found nothing in common.
    """
    if score is None:
        return f"{match_type} match, no confidence score recorded"
    return f"{match_type} match at {score:.2f} confidence"


def _pending_match_rows(service: MatchingService) -> list[MatchReviewRow]:
    """Project the complete pending match decision queue."""
    raw_rows = service.get_pending(limit=None)
    ordered = sorted(
        raw_rows,
        key=lambda row: (
            -float(row.get("confidence_score") or 0.0),
            str(row["match_id"]),
        ),
    )
    result: list[MatchReviewRow] = []
    for row in ordered:
        match = match_pending_row(row)
        result.append(
            MatchReviewRow(
                decision_id=match.match_id,
                status=match.match_status,
                created_at=_text(row.get("decided_at")),
                summary=_match_summary(match.match_type, match.confidence_score),
                details=MatchPendingDetails(match=match),
            )
        )
    return result


def _match_history_rows(service: MatchingService) -> list[MatchReviewRow]:
    """Project the actual match history path."""
    result: list[MatchReviewRow] = []
    for row in service.get_log(limit=None):
        match = match_history_row(row)
        result.append(
            MatchReviewRow(
                decision_id=match.match_id,
                status=match.match_status,
                created_at=match.decided_at,
                summary=f"{match.match_type} match {match.match_status}",
                details=MatchHistoryDetails(match=match),
            )
        )
    return result


def _conflict_matcher(row: Mapping[str, Any]) -> RuleConflictMatcher:
    """Project the matcher both rules in a conflict share."""
    return RuleConflictMatcher(
        merchant_pattern=str(row["proposed_merchant_pattern"]),
        match_type=str(row["proposed_match_type"]),
        min_amount=(
            float(row["proposed_min_amount"])
            if row["proposed_min_amount"] is not None
            else None
        ),
        max_amount=(
            float(row["proposed_max_amount"])
            if row["proposed_max_amount"] is not None
            else None
        ),
        account_id=(
            str(row["proposed_account_id"])
            if row["proposed_account_id"] is not None
            else None
        ),
    )


def _conflict_label(category: str, subcategory: object) -> str:
    """Render a category pair the way both surfaces show it."""
    return f"{category} / {subcategory}" if subcategory else category


def _pending_rule_conflict_rows(
    service: CategorizationService,
) -> list[RuleConflictReviewRow]:
    """Project rule conflicts still describing live rule state."""
    rows: list[RuleConflictReviewRow] = []
    for row in service.conflicts.list_pending():
        existing = _conflict_label(
            str(row["existing_category"]), row["existing_subcategory"]
        )
        proposed = _conflict_label(
            str(row["proposed_category"]), row["proposed_subcategory"]
        )
        rows.append(
            RuleConflictReviewRow(
                decision_id=str(row["conflict_id"]),
                status="pending",
                created_at=_text(row["detected_at"]),
                summary=(
                    f"{row['proposed_merchant_pattern']}: {existing} vs {proposed}"
                ),
                details=RuleConflictPendingDetails(
                    matcher=_conflict_matcher(row),
                    existing_rule_id=str(row["existing_rule_id"]),
                    existing_name=str(row["existing_name"]),
                    existing_category=str(row["existing_category"]),
                    existing_subcategory=row["existing_subcategory"],
                    existing_priority=int(row["existing_priority"]),
                    proposed_name=str(row["proposed_name"]),
                    proposed_category=str(row["proposed_category"]),
                    proposed_subcategory=row["proposed_subcategory"],
                    proposed_priority=int(row["proposed_priority"]),
                    winner_rule_id=str(row["existing_rule_id"]),
                    reason=(
                        f"Rule {row['existing_rule_id']} already matches this "
                        f"pattern and assigns {existing}; the proposal assigns "
                        f"{proposed}."
                    ),
                ),
            )
        )
    return rows


def _rule_conflict_history_rows(
    service: CategorizationService,
) -> list[RuleConflictReviewRow]:
    """Project settled rule conflicts."""
    rows: list[RuleConflictReviewRow] = []
    for row in service.conflicts.list_history():
        resolution = cast(
            Literal["replace", "reprioritize", "cancel"], row["resolution"]
        )
        rows.append(
            RuleConflictReviewRow(
                decision_id=str(row["conflict_id"]),
                status="resolved",
                created_at=_text(row["resolved_at"]),
                summary=(f"{row['proposed_merchant_pattern']}: {resolution}"),
                details=RuleConflictHistoryDetails(
                    matcher=_conflict_matcher(row),
                    existing_rule_id=str(row["existing_rule_id"]),
                    existing_category=str(row["existing_category"]),
                    existing_subcategory=row["existing_subcategory"],
                    proposed_name=str(row["proposed_name"]),
                    proposed_category=str(row["proposed_category"]),
                    proposed_subcategory=row["proposed_subcategory"],
                    resolution=resolution,
                    resolved_rule_id=(
                        str(row["resolved_rule_id"])
                        if row["resolved_rule_id"] is not None
                        else None
                    ),
                ),
            )
        )
    return rows


def _pending_account_link_rows(
    service: AccountLinksService,
) -> list[AccountLinkReviewRow]:
    """Project grouped pending account-link review units."""
    timestamp_by_id = {
        str(row["decision_id"]): _text(row.get("decided_at"))
        for row in service.history(limit=None)
    }
    result: list[AccountLinkReviewRow] = []
    for group in service.pending():
        payload = LinkPendingGroup.from_domain(group)
        if not payload.candidates:
            continue
        decision_id = payload.candidates[0].decision_id
        # Both, not either. The name is what an agent chooses by and the id is
        # what it acts on, so "name or id" left every row missing one of them.
        label = payload.provisional_account_name or UNNAMED_ACCOUNT_LABEL
        result.append(
            AccountLinkReviewRow(
                decision_id=decision_id,
                status="pending",
                created_at=timestamp_by_id.get(decision_id),
                summary=(
                    f"{label} [{payload.provisional_account_id}]: "
                    f"{len(payload.candidates)} account candidate(s)"
                ),
                details=AccountLinkPendingDetails(group=payload),
            )
        )
    return result


def _account_link_history_rows(
    service: AccountLinksService,
) -> list[AccountLinkReviewRow]:
    """Project the actual account-link history path."""
    result: list[AccountLinkReviewRow] = []
    for raw in service.history(limit=None):
        decision = LinkHistoryRow.from_decision_row(raw)
        result.append(
            AccountLinkReviewRow(
                decision_id=decision.decision_id,
                status=decision.status,
                created_at=decision.decided_at,
                summary=(
                    f"{decision.provisional_account_name or UNNAMED_ACCOUNT_LABEL} "
                    f"[{decision.provisional_account_id}] to "
                    f"{decision.candidate_account_name or UNNAMED_ACCOUNT_LABEL} "
                    f"[{decision.candidate_account_id}]: {decision.status}"
                ),
                details=AccountLinkHistoryDetails(decision=decision),
            )
        )
    return result


def _pending_merchant_link_rows(
    service: MerchantLinksService,
) -> list[MerchantLinkReviewRow]:
    """Project grouped pending merchant-link review units."""
    timestamp_by_id = {
        str(row["decision_id"]): _text(row.get("decided_at"))
        for row in service.history(limit=None)
    }
    result: list[MerchantLinkReviewRow] = []
    for payload in service.pending():
        if not payload.candidates:
            continue
        decision_id = payload.candidates[0].decision_id
        label = payload.provider_merchant_name or payload.ref_value
        result.append(
            MerchantLinkReviewRow(
                decision_id=decision_id,
                status="pending",
                created_at=timestamp_by_id.get(decision_id),
                summary=f"{label}: {len(payload.candidates)} merchant candidate(s)",
                details=MerchantLinkPendingDetails(group=payload),
            )
        )
    return result


def _merchant_link_history_rows(
    service: MerchantLinksService,
) -> list[MerchantLinkReviewRow]:
    """Project the actual merchant-link history path."""
    result: list[MerchantLinkReviewRow] = []
    for raw in service.history(limit=None):
        decision = MerchantLinkHistoryRow.from_decision_row(raw)
        label = decision.provider_merchant_name or decision.ref_value
        result.append(
            MerchantLinkReviewRow(
                decision_id=decision.decision_id,
                status=decision.status,
                created_at=decision.decided_at,
                summary=f"{label}: {decision.status}",
                details=MerchantLinkHistoryDetails(decision=decision),
            )
        )
    return result


def _pending_security_link_rows(
    service: SecurityLinksService,
) -> list[SecurityLinkReviewRow]:
    """Project grouped pending security-link review units."""
    timestamp_by_id = {
        str(row["decision_id"]): _text(row.get("decided_at"))
        for row in service.history(limit=None)
    }
    result: list[SecurityLinkReviewRow] = []
    for payload in service.pending():
        if not payload.candidates:
            continue
        decision_id = payload.candidates[0].decision_id
        label = payload.provider_ticker or payload.provider_name or payload.ref_value
        result.append(
            SecurityLinkReviewRow(
                decision_id=decision_id,
                status="pending",
                created_at=timestamp_by_id.get(decision_id),
                summary=f"{label}: {len(payload.candidates)} security candidate(s)",
                details=SecurityLinkPendingDetails(group=payload),
            )
        )
    return result


def _security_link_history_rows(
    service: SecurityLinksService,
) -> list[SecurityLinkReviewRow]:
    """Project the actual security-link history path."""
    result: list[SecurityLinkReviewRow] = []
    for raw in service.history(limit=None):
        decision = SecurityLinkHistoryRow.from_decision_row(raw)
        label = decision.provider_ticker or decision.provider_name or decision.ref_value
        result.append(
            SecurityLinkReviewRow(
                decision_id=decision.decision_id,
                status=decision.status,
                created_at=decision.decided_at,
                summary=f"{label}: {decision.status}",
                details=SecurityLinkHistoryDetails(decision=decision),
            )
        )
    return result


def _source_term_label(
    source_type: str, source_origin: str, category: str, subcategory: str | None
) -> str:
    """Name one imported term the way its source wrote it."""
    term = f"{category} / {subcategory}" if subcategory else category
    return f"{source_type}/{source_origin or '-'}: {term}"


def _pending_source_category_rows(
    service: CategorizationService,
) -> list[SourceCategoryReviewRow]:
    """Project the unmapped imported terms as one pending queue."""
    return [
        SourceCategoryReviewRow(
            decision_id=CategorySourceMapRepo.target_id(
                term.source_type,
                term.source_origin,
                term.category,
                term.subcategory or "",
            ),
            status="pending",
            created_at=None,
            summary=(
                f"{_source_term_label(term.source_type, term.source_origin, term.category, term.subcategory)}"
                f" ({term.transaction_count} uncategorized)"
            ),
            details=SourceCategoryPendingDetails(
                source_type=term.source_type,
                source_origin=term.source_origin,
                source_category_code=term.category,
                source_subcategory_code=term.subcategory,
                transaction_count=term.transaction_count,
                suggestions=term.suggestions,
            ),
        )
        for term in service.queries.list_unmapped_source_terms()
    ]


def _source_category_history_rows(
    service: CategorizationService,
) -> list[SourceCategoryReviewRow]:
    """Project the curated imported-term mappings, mapped and ignored."""
    rows: list[SourceCategoryReviewRow] = []
    for mapping in service.queries.list_source_term_mappings():
        label = _source_term_label(
            mapping.source_type,
            mapping.source_origin,
            mapping.category,
            mapping.subcategory,
        )
        target = (
            "ignored"
            if mapping.category_id is None
            else (
                f"{mapping.mapped_category} / {mapping.mapped_subcategory}"
                if mapping.mapped_subcategory
                else str(mapping.mapped_category or mapping.category_id)
            )
        )
        rows.append(
            SourceCategoryReviewRow(
                decision_id=CategorySourceMapRepo.target_id(
                    mapping.source_type,
                    mapping.source_origin,
                    mapping.category,
                    mapping.subcategory or "",
                ),
                status="history",
                created_at=_text(mapping.updated_at),
                summary=f"{label} -> {target}",
                details=SourceCategoryHistoryDetails(
                    source_type=mapping.source_type,
                    source_origin=mapping.source_origin,
                    source_category_code=mapping.category,
                    source_subcategory_code=mapping.subcategory,
                    target_state="ignored"
                    if mapping.category_id is None
                    else "present",
                    category_id=mapping.category_id,
                    category=mapping.mapped_category,
                    subcategory=mapping.mapped_subcategory,
                ),
            )
        )
    return rows


def _pending_account_name_rows(
    service: AccountNameReviewsService,
) -> list[AccountNameReviewRow]:
    """Project the accounts whose suggested names nobody has settled."""
    return [
        AccountNameReviewRow(
            decision_id=item.account_id,
            status="pending",
            created_at=_text(item.opened_at),
            summary=f"{item.account_name}: keep this name or give another",
            details=AccountNamePendingDetails.from_domain(item),
        )
        for item in service.pending()
    ]


def _account_name_history_rows(
    service: AccountNameReviewsService,
) -> list[AccountNameReviewRow]:
    """Project the settled account names."""
    return [
        AccountNameReviewRow(
            decision_id=item.account_id,
            status=item.status,
            created_at=_text(item.decided_at),
            summary=(
                f"{item.account_name}: {item.status}"
                if item.account_name
                else item.status
            ),
            details=AccountNameHistoryDetails(
                account_id=item.account_id,
                account_name=item.account_name,
                decided_by=item.decided_by,
            ),
        )
        for item in service.history()
    ]


def _investment_match_view(
    db: Database, status: ReviewStatus
) -> ReviewsInvestmentMatchesView:
    from moneybin.adapters.investment_matching_adapters import investment_review_view

    return investment_review_view(db, status)


def _categorization_view(
    db: Database, status: ReviewStatus
) -> ReviewsCategorizationView:
    rows = _by_status(
        status, _pending_categorization_rows, _categorization_history_rows
    )
    return ReviewsCategorizationView(
        status=status, rows=rows(CategorizationService(db))
    )


def _auto_rules_view(db: Database, status: ReviewStatus) -> ReviewsAutoRulesView:
    rows = _by_status(status, _pending_auto_rule_rows, _auto_rule_history_rows)
    return ReviewsAutoRulesView(status=status, rows=rows(AutoRuleService(db)))


def _matches_view(db: Database, status: ReviewStatus) -> ReviewsMatchesView:
    rows = _by_status(status, _pending_match_rows, _match_history_rows)
    return ReviewsMatchesView(status=status, rows=rows(MatchingService(db)))


def _rule_conflicts_view(
    db: Database, status: ReviewStatus
) -> ReviewsRuleConflictsView:
    rows = _by_status(status, _pending_rule_conflict_rows, _rule_conflict_history_rows)
    return ReviewsRuleConflictsView(status=status, rows=rows(CategorizationService(db)))


def _account_links_view(db: Database, status: ReviewStatus) -> ReviewsAccountLinksView:
    rows = _by_status(status, _pending_account_link_rows, _account_link_history_rows)
    return ReviewsAccountLinksView(
        status=status, rows=rows(AccountLinksService(db, actor="system"))
    )


def _merchant_links_view(
    db: Database, status: ReviewStatus
) -> ReviewsMerchantLinksView:
    rows = _by_status(status, _pending_merchant_link_rows, _merchant_link_history_rows)
    return ReviewsMerchantLinksView(
        status=status, rows=rows(MerchantLinksService(db, actor="system"))
    )


def _security_links_view(
    db: Database, status: ReviewStatus
) -> ReviewsSecurityLinksView:
    rows = _by_status(status, _pending_security_link_rows, _security_link_history_rows)
    return ReviewsSecurityLinksView(
        status=status, rows=rows(SecurityLinksService(db, actor="system"))
    )


def _source_categories_view(
    db: Database, status: ReviewStatus
) -> ReviewsSourceCategoriesView:
    rows = _by_status(
        status, _pending_source_category_rows, _source_category_history_rows
    )
    return ReviewsSourceCategoriesView(
        status=status, rows=rows(CategorizationService(db))
    )


def _account_names_view(db: Database, status: ReviewStatus) -> ReviewsAccountNamesView:
    rows = _by_status(status, _pending_account_name_rows, _account_name_history_rows)
    return ReviewsAccountNamesView(
        status=status, rows=rows(AccountNameReviewsService(db))
    )


def _by_status[T](status: ReviewStatus, pending: T, history: T) -> T:
    return pending if status == "pending" else history


@dataclass(frozen=True, slots=True)
class _ReviewOrder:
    """The immutable paging key of one collection, in display order."""

    types: tuple[type[object], ...]
    directions: tuple[SortDirection, ...]
    key: Callable[[Any], tuple[KeysetScalar, ...]]
    leading: Literal["instant", "date"] | None = None
    """What the first key element denotes, when it is a time."""


_NEWEST_FIRST = _ReviewOrder(
    types=(str, str),
    directions=("desc", "asc"),
    key=lambda row: (_instant_text(row.created_at), str(row.decision_id)),
    leading="instant",
)


_BY_ID = _ReviewOrder(
    types=(str,), directions=("asc",), key=lambda row: (str(row.decision_id),)
)


# The term itself, in both statuses: the pending count is mutable.
_BY_TERM = _ReviewOrder(
    types=(str, str, str, str),
    directions=("asc", "asc", "asc", "asc"),
    key=lambda row: (
        str(row.details.source_type),
        str(row.details.source_origin),
        str(row.details.source_category_code),
        str(row.details.source_subcategory_code or ""),
    ),
)


@dataclass(frozen=True, slots=True)
class _QueueView:
    """How one queue is read and in what order."""

    load: Callable[[Database, ReviewStatus], ReviewsCoarsePayload]
    pending_order: _ReviewOrder
    history_order: _ReviewOrder = _NEWEST_FIRST


# One entry per declared queue; a test holds this to ``REVIEW_QUEUES``.
_QUEUE_VIEWS: dict[ReviewQueueKind, _QueueView] = {
    "categorization": _QueueView(
        load=_categorization_view,
        pending_order=_ReviewOrder(
            types=(str, str),
            directions=("desc", "desc"),
            key=lambda row: (_text(row.created_at) or "", str(row.decision_id)),
            leading="date",
        ),
    ),
    "auto_rules": _QueueView(
        load=_auto_rules_view,
        # trigger_count can change while a proposal is pending; the stable id
        # is the only immutable ordering key currently projected by this queue.
        pending_order=_BY_ID,
    ),
    "matches": _QueueView(
        load=_matches_view,
        pending_order=_ReviewOrder(
            types=(float, str),
            directions=("desc", "asc"),
            # 0.0 for an unscored (exact-id) match: a cursor key has to be a
            # total order. It sorts, it is not reported — `data` carries the
            # null.
            key=lambda row: (
                float(row.details.match.confidence_score or 0.0),
                str(row.decision_id),
            ),
        ),
    ),
    "investment_matches": _QueueView(
        load=_investment_match_view,
        pending_order=_NEWEST_FIRST,
    ),
    "rule_conflicts": _QueueView(
        load=_rule_conflicts_view,
        pending_order=_ReviewOrder(
            types=(str, str),
            directions=("asc", "asc"),
            key=lambda row: (_instant_text(row.created_at), str(row.decision_id)),
            leading="instant",
        ),
    ),
    "account_links": _QueueView(
        load=_account_links_view,
        pending_order=_ReviewOrder(
            types=(str, str),
            directions=("asc", "asc"),
            key=lambda row: (
                str(row.details.group.provisional_account_id),
                str(row.decision_id),
            ),
        ),
    ),
    "merchant_links": _QueueView(
        load=_merchant_links_view,
        pending_order=_ReviewOrder(
            types=(str, str, str),
            directions=("asc", "asc", "asc"),
            key=lambda row: (
                str(row.details.group.source_type),
                str(row.details.group.ref_value),
                str(row.decision_id),
            ),
        ),
    ),
    "security_links": _QueueView(
        load=_security_links_view,
        pending_order=_ReviewOrder(
            types=(str, str, str),
            directions=("asc", "asc", "asc"),
            key=lambda row: (
                str(row.details.group.ref_kind),
                str(row.details.group.ref_value),
                str(row.decision_id),
            ),
        ),
    ),
    "source_categories": _QueueView(
        load=_source_categories_view,
        pending_order=_BY_TERM,
        history_order=_BY_TERM,
    ),
    "account_names": _QueueView(
        load=_account_names_view,
        pending_order=_BY_ID,
    ),
}


def _review_order(kind: ReviewQueueKind, status: ReviewStatus) -> _ReviewOrder:
    read = _QUEUE_VIEWS[kind]
    return read.pending_order if status == "pending" else read.history_order


def review_rows(
    view: ReviewsCoarsePayload,
) -> list[Any]:
    """Return rows from a non-summary review view."""
    if isinstance(view, ReviewsSummaryView):
        raise TypeError("Summary view has counts, not review rows")
    return list(view.rows)


def _review_page(
    rows: list[Any],
    *,
    kind: ReviewQueueKind,
    status: ReviewStatus,
    limit: int,
    position: KeysetPosition | None,
) -> tuple[list[Any], str | None]:
    """Page one evolving queue without depending on live-list offsets."""
    order = _review_order(kind, status)
    try:
        page, next_cursor, _ = paginate_keyset(
            rows,
            limit=limit,
            key_of=order.key,
            directions=order.directions,
            namespace="reviews",
            scope=_review_scope(kind, status),
            position=position,
        )
    except InvalidKeysetCursorError as exc:
        raise UserError(
            "Invalid review pagination cursor. Restart pagination without a cursor.",
            code=error_codes.REVIEW_CURSOR_INVALID,
        ) from exc
    return page, next_cursor


@dataclass(frozen=True, slots=True)
class ReviewPage:
    """One page of a queue, with what an envelope says about the rest."""

    view: ReviewsCoarsePayload
    total_count: int
    next_cursor: str | None
    display_currency: Any


def read_review_page(
    db: Database,
    kind: ReviewQueueKind,
    status: ReviewStatus,
    *,
    limit: int,
    cursor: str | None = None,
) -> ReviewPage:
    """Read one page of one queue's pending or decided rows."""
    position = _review_position(cursor, kind=kind, status=status)
    view = _QUEUE_VIEWS[kind].load(db, status)
    rows = review_rows(view)
    page, next_cursor = _review_page(
        rows, kind=kind, status=status, limit=limit, position=position
    )
    return ReviewPage(
        view=view.model_copy(update={"rows": page}),
        total_count=position.total if position is not None else len(rows),
        next_cursor=next_cursor,
        display_currency=matches_display_currency(
            row.details.match
            for row in page
            if isinstance(row, MatchReviewRow)
            and isinstance(row.details, MatchPendingDetails)
        )
        if kind == "matches"
        else UNSET,
    )
