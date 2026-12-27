"""Normalized boundaries across MoneyBin's review queues."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, replace
from typing import Annotated, Any, Literal, cast

from fastmcp import FastMCP
from pydantic import Field, JsonValue

from moneybin import error_codes
from moneybin.adapters.rematch_report import (
    rematch_actions,
    rematch_count,
    rematch_recovery_actions,
)
from moneybin.adapters.review_views import read_review_page, review_rows
from moneybin.config import get_settings
from moneybin.database import Database, get_database
from moneybin.errors import (
    ErrorDetail,
    UserError,
    classify_user_error,
    exception_origin,
)
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import require_no_pending_input
from moneybin.privacy.payloads.categorize import (
    AutoAcceptPayload,
)
from moneybin.privacy.payloads.reviews import (
    IdentityDecisionOutcome,
    IdentityLinksDecidePayload,
    InvestmentMatchDetails,
    QueueUnavailable,
    ReviewCount,
    ReviewDecisionOutcome,
    ReviewQueueKind,
    ReviewsCoarsePayload,
    ReviewsDecidePayload,
    ReviewsSummaryView,
    ReviewStatus,
    RuleConflictImpact,
)
from moneybin.privacy.redaction import redact_typed
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.privacy.taxonomy import Tier
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.write_contracts import (
    AutoRuleDecisionRequest,
    IdentityDecisionRequest,
    InvestmentMatchDecisionRequest,
    OrdinaryReviewDecisionRequest,
    ReviewDecisionRequest,
    RuleConflictDecisionRequest,
)
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import (
    CategorizationService,
    ConflictDecision,
)
from moneybin.services.identity_confirmation import (
    AccountMergeFacts,
    identity_confirm_message,
)
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.review_decisions_service import (
    IdentityDecisionPlan,
    OrdinaryDecisionPlanItem,
    ReviewDecisionsService,
    ordinary_confirmation_state,
)
from moneybin.services.review_queues import REVIEW_QUEUES, ReviewQueue

logger = logging.getLogger(__name__)


def _unavailable_queue(kind: ReviewQueueKind, exc: Exception) -> QueueUnavailable:
    """Mark one review queue uncountable instead of failing the whole summary."""
    classified = classify_user_error(exc)
    if classified is not None:
        return QueueUnavailable(
            kind=kind,
            code=classified.code,
            reason=classified.message,
            hint=classified.hint,
        )
    logger.error(
        f"reviews summary queue {kind} raised {type(exc).__name__} "
        f"at {exception_origin(exc)}"
    )
    return QueueUnavailable(
        kind=kind,
        code=error_codes.INFRA_UNCLASSIFIED_ERROR,
        reason=f"Queue count failed with an unhandled {type(exc).__name__}",
    )


_REVIEWS_DECIDE = "Use reviews_decide to decide a row from this queue"
_IDENTITY_LINKS_DECIDE = "Use identity_links_decide to decide a row from this queue"


@dataclass(frozen=True, slots=True)
class _QueueDecision:
    """What this tool tells the agent to do with one queue's rows."""

    decide: str
    history_is_editable: bool = False


# One entry per declared queue; a test holds this to ``REVIEW_QUEUES``.
_QUEUE_DECISIONS: dict[ReviewQueueKind, _QueueDecision] = {
    "categorization": _QueueDecision(
        decide=_REVIEWS_DECIDE,
    ),
    "auto_rules": _QueueDecision(
        decide=_REVIEWS_DECIDE,
    ),
    "matches": _QueueDecision(
        decide=_REVIEWS_DECIDE,
    ),
    "investment_matches": _QueueDecision(
        decide=(
            "Use reviews_decide with kind='investment_match' to decide one "
            "Proposal; an accept names one field_choices entry for each of the "
            "row's field_choices, and every decision needs the person's "
            "confirmation"
        ),
    ),
    "rule_conflicts": _QueueDecision(
        decide=_REVIEWS_DECIDE,
    ),
    "account_links": _QueueDecision(
        decide=_IDENTITY_LINKS_DECIDE,
    ),
    "merchant_links": _QueueDecision(
        decide=_IDENTITY_LINKS_DECIDE,
    ),
    "security_links": _QueueDecision(
        decide=_IDENTITY_LINKS_DECIDE,
    ),
    "source_categories": _QueueDecision(
        decide=(
            "Map, ignore, or remove a term with taxonomy_set(items=[{'kind': "
            "'source_category', 'state': 'present' | 'ignored' | 'absent', ...}]), "
            "passing the row's source_type, source_origin, source_category_code, "
            "and source_subcategory_code"
        ),
        # A curated term stays editable, so its history offers the same write.
        history_is_editable=True,
    ),
    "account_names": _QueueDecision(
        decide=(
            "Ask the user what to call each account, then accounts_set(account="
            "<account_id>, account_name=<name>): a new name renames it, the "
            "current name keeps it, and either closes the review"
        ),
    ),
}


def _review_count(db: Database, queue: ReviewQueue, status: ReviewStatus) -> int:
    """Count one queue without materializing expensive row enrichments."""
    return queue.count_pending(db) if status == "pending" else queue.count_history(db)


def _review_actions(
    *,
    kind: ReviewQueueKind,
    status: ReviewStatus,
    limit: int,
    next_cursor: str | None,
) -> list[str]:
    """Return queue-native decision and continuation actions."""
    actions: list[str] = []
    if status == "history":
        actions.append(
            f"Open the active queue with reviews(kind={kind!r}, status='pending')"
        )
    read = _QUEUE_DECISIONS[kind]
    if status == "pending" or read.history_is_editable:
        actions.append(read.decide)
    if next_cursor is not None:
        actions.append(
            f"Continue with reviews(kind={kind!r}, status={status!r}, "
            f"limit={limit}, cursor='{next_cursor}')"
        )
    return actions


def _pending_total(counts: list[ReviewCount], *, suggestions: bool) -> int:
    """Sum the pending counts of the needed or the optional queues."""
    kinds = {
        queue.kind for queue in REVIEW_QUEUES if queue.is_suggestion is suggestions
    }
    return sum(
        count.count
        for count in counts
        if count.status == "pending" and count.kind in kinds
    )


def _summary_actions() -> list[str]:
    """Return executable drill-down calls for every normalized collection."""
    return [
        f"Open reviews(kind={queue.kind!r}, status={status!r}, limit=100)"
        for queue in REVIEW_QUEUES
        for status in ("pending", "history")
    ]


# CRITICAL, not HIGH: the `investment_matches` kind's InvestmentLegRecord
# carries `account_id` as ACCOUNT_IDENTIFIER (Tier.CRITICAL), so a call
# returning investment-match rows legitimately derives a critical summary
# sensitivity. Every other kind this tool serves tops out at HIGH; the ceiling
# is a declared contract for documentation and admission review, so it has to
# name the worst case this tool can actually return, not the common one.
@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.CRITICAL)
def reviews(
    kind: Literal["summary", ReviewQueueKind] = "summary",
    status: ReviewStatus = "pending",
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[ReviewsCoarsePayload]:
    """Summarize or read one normalized review collection."""
    if kind == "summary":
        if limit != 100 or cursor is not None:
            raise UserError(
                "Review summary does not accept pagination overrides.",
                code=error_codes.REVIEW_PAGINATION_NOT_ALLOWED,
            )
        if status != "pending":
            raise UserError(
                "status is not valid for review summary.",
                code=error_codes.REVIEW_STATUS_NOT_ALLOWED,
            )
        counts: list[ReviewCount] = []
        unavailable: list[QueueUnavailable] = []
        with get_database(read_only=True) as db:
            for queue in REVIEW_QUEUES:
                # Count each queue independently: one unreadable queue must not
                # fail the whole summary.
                try:
                    queue_counts = [
                        ReviewCount(
                            kind=queue.kind,
                            status=queue_status,
                            count=_review_count(db, queue, queue_status),
                        )
                        for queue_status in cast(
                            tuple[ReviewStatus, ...], ("pending", "history")
                        )
                    ]
                except Exception as exc:  # degrade this queue only
                    unavailable.append(_unavailable_queue(queue.kind, exc))
                    continue
                counts.extend(queue_counts)
        payload = ReviewsSummaryView(
            counts=counts,
            total=sum(count.count for count in counts),
            pending_review=_pending_total(counts, suggestions=False),
            suggestions=_pending_total(counts, suggestions=True),
            unavailable=unavailable,
        )
        degraded_reason = (
            " ".join(f"{entry.kind}: {entry.reason}" for entry in unavailable) or None
        )
        return build_envelope(
            data=payload,
            total_count=len(payload.counts),
            returned_count=len(payload.counts),
            actions=_summary_actions(),
            degraded=bool(unavailable),
            degraded_reason=degraded_reason,
        )

    with get_database(read_only=True) as db:
        page = read_review_page(db, kind, status, limit=limit, cursor=cursor)
    return build_envelope(
        data=page.view,
        total_count=page.total_count,
        returned_count=len(review_rows(page.view)),
        next_cursor=page.next_cursor,
        has_more=page.next_cursor is not None,
        actions=_review_actions(
            kind=kind,
            status=status,
            limit=limit,
            next_cursor=page.next_cursor,
        ),
        display_currency=page.display_currency,
    )


# The two guards `AutoRuleService.approve` refuses on; under `decide` they are
# the only way an accept stays pending, since every other skip raises. Authored
# here because the service leaves wording to each surface (the CLI names
# --allow-broad), and never quotes the proposal's pattern.
_REFUSED_BROAD_REASON = (
    "broad: matches far more transactions than the evidence behind it; "
    "set allow_broad=true on this decision to accept it anyway, or reject it"
)
_REFUSED_UNSELECTIVE_REASON = (
    "short pattern: its 'contains' pattern is too short to match one merchant; "
    "set allow_broad=true on this decision to accept it anyway, or reject it"
)


def _apply_review_decisions(
    decisions: list[ReviewDecisionRequest],
    *,
    grant: ConfirmationGrant | None = None,
) -> ResponseEnvelope[ReviewsDecidePayload]:
    """Accept or reject one atomic ordinary, auto-rule, or conflict batch."""
    operation_id = current_operation_id()
    auto_rule_impact: AutoAcceptPayload | None = None
    rule_conflict_impact: RuleConflictImpact | None = None
    # Stays None on the auto-rule branch, which folds no match edge and so
    # runs no reconciliation — distinct from a pass that reversed nothing.
    transfers_retired: int | None = None
    refused_details: dict[str, list[str]] | None = None
    with get_database(read_only=False) as db:
        auto_rule_decisions = [
            decision
            for decision in decisions
            if isinstance(decision, AutoRuleDecisionRequest)
        ]
        conflict_decisions = [
            decision
            for decision in decisions
            if isinstance(decision, RuleConflictDecisionRequest)
        ]
        if conflict_decisions:
            if len(conflict_decisions) != len(decisions):
                raise UserError(
                    "Rule-conflict and other decisions require separate "
                    "atomic batches.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            resolutions = CategorizationService(db).conflicts.decide(
                [
                    ConflictDecision(
                        conflict_id=decision.decision_id,
                        resolution=decision.decision,
                        priority=decision.priority,
                    )
                    for decision in conflict_decisions
                ],
                actor="mcp",
            )
            rule_conflict_impact = RuleConflictImpact(
                resolved=len(resolutions),
                activated_rule_ids=[
                    item.rule_id for item in resolutions if item.rule_id is not None
                ],
                superseded_rule_ids=[
                    rule_id
                    for item in resolutions
                    for rule_id in item.superseded_rule_ids
                ],
            )
            outcomes = [
                ReviewDecisionOutcome(
                    kind="rule_conflict",
                    decision_id=item.conflict_id,
                    decision=item.resolution,
                    status="resolved",
                    changed=True,
                    operation_id=operation_id,
                )
                for item in resolutions
            ]
        elif auto_rule_decisions:
            if len(auto_rule_decisions) != len(decisions):
                raise UserError(
                    "Auto-rule and ordinary decisions require separate atomic batches.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            service = AutoRuleService(db)
            ids = [decision.decision_id for decision in auto_rule_decisions]
            result = service.decide(
                expected_pending_ids=ids,
                accept=[
                    decision.decision_id
                    for decision in auto_rule_decisions
                    if decision.decision == "accept"
                ],
                reject=[
                    decision.decision_id
                    for decision in auto_rule_decisions
                    if decision.decision == "reject"
                ],
                actor="mcp",
                allow_broad_ids={
                    decision.decision_id
                    for decision in auto_rule_decisions
                    if decision.decision == "accept" and decision.allow_broad
                },
            )
            after = result.statuses
            refusals = {
                **dict.fromkeys(result.impact.refused_broad, _REFUSED_BROAD_REASON),
                **dict.fromkeys(
                    result.impact.refused_unselective, _REFUSED_UNSELECTIVE_REASON
                ),
            }
            if result.impact.approved == 0 and result.impact.rejected == 0:
                refused = {
                    "refused_broad": list(result.impact.refused_broad),
                    "refused_unselective": list(result.impact.refused_unselective),
                }
                refused_details = {k: v for k, v in refused.items() if v} or None
            auto_rule_impact = AutoAcceptPayload(
                approved=result.impact.approved,
                rejected=result.impact.rejected,
                skipped=result.impact.skipped,
                newly_categorized=result.impact.newly_categorized,
                rule_ids=result.impact.rule_ids,
            )
            outcomes = [
                ReviewDecisionOutcome(
                    kind=decision.kind,
                    decision_id=decision.decision_id,
                    decision=decision.decision,
                    status=after.get(decision.decision_id, "pending"),
                    changed=after.get(decision.decision_id) in {"approved", "rejected"},
                    operation_id=operation_id,
                    reason=refusals.get(decision.decision_id),
                )
                for decision in auto_rule_decisions
            ]
        else:
            ordinary_decisions = cast(
                list[OrdinaryReviewDecisionRequest],
                decisions,
            )
            applied = ReviewDecisionsService(db, actor="mcp").apply_ordinary(
                ordinary_decisions,
                verify=(lambda plan: grant.verify(_review_binding(plan)))
                if grant is not None
                else None,
            )
            transfers_retired = applied.transfers_retired
            outcomes = [
                ReviewDecisionOutcome(
                    kind=item.request.kind,
                    decision_id=item.request.decision_id,
                    decision=item.request.decision,
                    status=item.status,
                    changed=item.changed,
                    operation_id=operation_id,
                )
                for item in applied.items
            ]
    actions = [
        "Use reviews(status='pending') to continue review",
        "Use system_audit_undo(operation_id=...) to reverse this batch",
    ]
    if transfers_retired:
        # First, and ahead of the batch undo: that one reverses the decisions
        # in this call, which does not restore the *other* transfer the fold
        # retired — the one the user is about to find missing.
        actions.insert(
            0,
            f"This batch retired {transfers_retired} previously accepted "
            "transfer(s) — inspect with system_audit(), restore with "
            "system_audit_undo() if that was wrong, then "
            "refresh_run(steps=['match']) to re-propose over the legs the "
            "reversal freed",
        )
    envelope = build_envelope(
        data=ReviewsDecidePayload(
            results=outcomes,
            applied_count=sum(item.changed for item in outcomes),
            operation_id=operation_id,
            auto_rule_impact=auto_rule_impact,
            rule_conflict_impact=rule_conflict_impact,
            transfers_retired=transfers_retired,
        ),
        actions=actions,
    )
    if refused_details is None:
        return envelope
    # Nothing applied and a guard refused: a requested mutation that did not
    # happen is an error, but data keeps every per-item outcome and reason.
    return envelope.with_error(
        ErrorDetail(
            message=(
                "Every decision in this batch was refused by a guard and "
                "nothing was applied; see data.results[].reason, and set "
                "allow_broad=true on a decision to accept it anyway."
            ),
            code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
            details=cast(dict[str, Any], refused_details),
        )
    )


def _review_binding(plan: tuple[OrdinaryDecisionPlanItem, ...]) -> ConfirmationBinding:
    """Bind the complete ordered batch and all revalidated Proposal evidence."""
    return ConfirmationBinding(
        arguments={
            "plan": ordinary_confirmation_state(plan),
        },
        resolved_ids=tuple(item.request.decision_id for item in plan),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="reviews_decide",
        blast_radius={"decisions": len(plan)},
    )


def _preview_investment_batch(
    decisions: list[ReviewDecisionRequest],
) -> tuple[OrdinaryDecisionPlanItem, ...]:
    if any(
        isinstance(item, (AutoRuleDecisionRequest, RuleConflictDecisionRequest))
        for item in decisions
    ):
        raise UserError(
            "Auto-rule and rule-conflict decisions require separate atomic batches.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    with get_database(read_only=True) as db:
        return ReviewDecisionsService(db, actor="mcp").plan_ordinary(
            cast(list[OrdinaryReviewDecisionRequest], decisions)
        )


def _investment_batch_message(plan: tuple[OrdinaryDecisionPlanItem, ...]) -> str:
    evidence: list[dict[str, Any]] = []
    for item in plan:
        if isinstance(item.request, InvestmentMatchDecisionRequest):
            details = InvestmentMatchDetails.model_validate(item.before_state)
            masked = redact_typed(details, None)
            evidence.append({
                "decision_id": item.request.decision_id,
                "evidence": masked.model_dump(mode="json"),
            })
    effects: list[str] = []
    investment_items = [
        item
        for item in plan
        if isinstance(item.request, InvestmentMatchDecisionRequest)
    ]
    if any(item.request.decision == "accept" for item in investment_items):
        effects.append(
            "Acceptance consolidates exact reviewed evidence into Golden membership, applies the selected values, and preserves or remaps complete lot selections. Undo reconstructs current successors."
        )
    if any(item.request.decision == "reject" for item in investment_items):
        effects.append(
            "Rejection excludes the whole investment Proposal and every superset with the same exact relationship evidence; rejection changes no Golden ledger values."
        )
    return (
        "Confirm this complete atomic review batch. "
        + " ".join(effects)
        + "\n"
        + json.dumps(
            {
                "decisions": [item.request.model_dump(mode="json") for item in plan],
                "investment_proposals": evidence,
            },
            sort_keys=True,
        )
    )


@mcp_tool(read_only=False, idempotent=True, timeout_seconds=180.0, discloses=Tier.HIGH)
async def reviews_decide(
    decisions: list[ReviewDecisionRequest],
) -> ResponseEnvelope[ReviewsDecidePayload]:
    """Decide an atomic batch; investment decisions require a human prompt."""
    grant: ConfirmationGrant | None = None
    if any(isinstance(item, InvestmentMatchDecisionRequest) for item in decisions):
        plan = await asyncio.to_thread(_preview_investment_batch, decisions)
        grant = await grant_confirmation_or_raise(
            binding=_review_binding(plan),
            message=_investment_batch_message(plan),
            confirmation_token=None,
            elicitation_only=True,
            cli_equivalent=(
                "moneybin review decide <review-id> "
                + (
                    "accept"
                    if any(
                        isinstance(item, InvestmentMatchDecisionRequest)
                        and item.decision == "accept"
                        for item in decisions
                    )
                    else "reject"
                )
                + " --type investment-matches"
            ),
            cli_note="The CLI command decides one Proposal; review every remaining batch item separately.",
        )
    return await asyncio.to_thread(_apply_review_decisions, decisions, grant=grant)


def _identity_binding(
    decisions: list[IdentityDecisionRequest],
    plan: IdentityDecisionPlan,
) -> ConfirmationBinding:
    """Bind one approval to the exact ordered batch and complete live state."""
    arguments: dict[str, JsonValue] = {
        "decisions": [
            cast(JsonValue, decision.model_dump(mode="json")) for decision in decisions
        ],
        "before_state": [item.before_state for item in plan.items],
    }
    resolved_ids: list[str] = []
    for item in plan.items:
        for value in (item.request.decision_id, item.source_id, item.target_id):
            if value not in resolved_ids:
                resolved_ids.append(value)
    return ConfirmationBinding(
        arguments=arguments,
        resolved_ids=tuple(resolved_ids),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="identity_links_decide",
        blast_radius=plan.blast_radius,
    )


@dataclass(frozen=True)
class _IdentityPreview:
    """A planned identity batch plus everything its prompt needs to describe it.

    The facts are gathered here, on the preview's own read-only connection,
    rather than on the plan: ``plan_identity`` also runs inside the write
    transaction to re-verify the grant, and the prompt is long gone by then.
    """

    plan: IdentityDecisionPlan
    merges: tuple[AccountMergeFacts, ...]
    kinds: tuple[str, ...]


def _preview_identity_decisions(
    decisions: list[IdentityDecisionRequest],
) -> _IdentityPreview:
    """Resolve one identity batch on a read-only connection."""
    with get_database(read_only=True) as db:
        plan = ReviewDecisionsService(db, actor="mcp").plan_identity(decisions)
        accepts = [
            item
            for item in plan.items
            if item.changed and item.request.decision == "accept"
        ]
        links = AccountLinksService(db, actor="mcp")
        merges: list[AccountMergeFacts] = []
        # Two merges can share a survivor, so each starts from the name the one
        # before it leaves behind.
        names: dict[str, str] = {}
        for item in accepts:
            if item.request.kind != "account_link":
                continue
            merge = replace(
                links.merge_facts(
                    absorbed_account_id=item.source_id,
                    survivor_account_id=item.target_id,
                    keep_name=item.request.keep_name,
                ),
                # The plan, not a fresh read: it sequenced settings already.
                settings_moved=item.settings_moved,
                settings_kept=item.settings_kept,
                survivor_name=names.get(item.target_id),
            )
            names[item.target_id] = merge.names[0]
            merges.append(merge)
        kinds = tuple(sorted({item.request.kind for item in accepts}))
    return _IdentityPreview(plan=plan, merges=tuple(merges), kinds=kinds)


def _identity_remainder_note(plan: IdentityDecisionPlan) -> str | None:
    """Name what the CLI merge command will not have finished for this batch.

    Counted over the planned items rather than the batch's kinds, because the
    kind set answers a different question. It is deduplicated and accept-only,
    so a second merge collapses into the first and a reject never appears at
    all — both then read as nothing left over, when in fact the batch was
    refused whole and every one of them still has to be sent again.
    """
    pending = [item for item in plan.items if item.changed]
    handled = next(
        (
            item
            for item in pending
            if item.request.kind == "account_link" and item.request.decision == "accept"
        ),
        None,
    )
    remainder = [item for item in pending if item is not handled]
    if not remainder:
        return None
    kinds = ", ".join(sorted({item.request.kind for item in remainder}))
    noun = "decision" if len(remainder) == 1 else "decisions"
    return (
        "The whole batch was refused and nothing was written. That command "
        f"decides one account link; the other {len(remainder)} {noun} "
        f"({kinds}) must be sent here again once the merge is confirmed."
    )


def _apply_identity_decisions(
    decisions: list[IdentityDecisionRequest],
    *,
    grant: ConfirmationGrant | None,
    expected_binding: ConfirmationBinding,
) -> IdentityDecisionPlan:
    """Apply a revalidated identity batch through the shared decision service."""
    with get_database(read_only=False) as db:
        service = ReviewDecisionsService(db, actor="mcp")

        def verify(plan: IdentityDecisionPlan) -> None:
            binding = _identity_binding(decisions, plan)
            if grant is not None:
                grant.verify(binding)
            elif binding.canonical_bytes() != expected_binding.canonical_bytes():
                raise UserError(
                    "Identity-link state changed after preflight.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        return service.apply_identity(decisions, verify=verify)


@mcp_tool(
    read_only=False,
    destructive=True,
    idempotent=True,
    timeout_seconds=180.0,
    # The response carries record ids and counts; the elicitation carries each
    # ledger's first and last transaction dates and the user's own account
    # labels. Only the payload is walked, so without this the audit event would
    # record `low` for a call that put MEDIUM data in front of the caller.
    #
    # MEDIUM, not CRITICAL, and reviewers have asked twice, so: the one
    # genuinely CRITICAL value this prompt could once render was
    # `raw.tabular_accounts.account_name` -- a file-supplied free-text label
    # that can be a bare account number. `fetch_account_names` no longer
    # returns it on any path, so every label the prompt can now show is either
    # `core.dim_accounts.account_name` or the resolver's constructed
    # institution + masked last four.
    #
    # What remains is the last-four evidence line, from
    # `dim_accounts.last_four` (INSTITUTION_ACCOUNT_NUMBER, CRITICAL). It stays,
    # and MEDIUM stays with it. `identifiers.md` forbids narrowing a mask by
    # arguing a *particular* value is safe; this is the per-field, worst-case
    # claim it asks for instead. That class masks PARTIAL (`redaction.py`:
    # `"****" + value[-4:]`), so for every value the column can hold, masking
    # leaves the same four digits the prompt prints as `…4521`. Tier and mask
    # strength are independent here by design, and disclosing a field's own
    # masked form does not raise the disclosure floor.
    discloses=Tier.MEDIUM,
)
async def identity_links_decide(
    decisions: list[IdentityDecisionRequest],
    confirmation_token: str | None = None,
) -> ResponseEnvelope[IdentityLinksDecidePayload]:
    """Atomically accept or reject account, merchant, and security identity links.

    An accepted account link also re-runs matching, because the merge is what
    makes the two sources' rows comparable at all. That pass auto-merges
    duplicates it is confident about and queues the rest; `rematch_auto_merged`,
    `rematch_pending_review`, and `rematch_pending_transfers` report it, and are
    null when the batch held no accept (no pass ran).
    `rematch_transfers_retired` counts transfers the user had already accepted
    that the merge reversed — their two sides turned out to be one transaction,
    or their two accounts one account — check it before reporting the batch as
    clean.

    Mutation surface: writes app.account_link_decisions + app.account_links,
    app.merchant_links, app.security_links, and on an account accept also
    app.match_decisions (the re-key onto the surviving account, the re-match
    pass, and reversing any transfer it invalidates) plus a rebuild of core.*
    via SQLMesh. Reverse with system_audit_undo(operation_id).
    """
    preview = await asyncio.to_thread(_preview_identity_decisions, decisions)
    plan = preview.plan
    binding = _identity_binding(decisions, plan)
    if confirmation_token is not None and not plan.destructive:
        raise UserError(
            "confirmation_token is only valid for a batch with a pending accept.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if plan.changed_count == 0:
        raise UserError(
            "Every identity decision is already satisfied.",
            code=error_codes.MUTATION_NOTHING_TO_DO,
        )
    grant: ConfirmationGrant | None = None
    if plan.destructive:
        grant = await grant_confirmation_or_raise(
            binding=binding if confirmation_token is None else None,
            message=identity_confirm_message(
                binding.blast_radius,
                surface="mcp",
                merges=preview.merges,
                kinds=preview.kinds,
            ),
            confirmation_token=confirmation_token,
            # An account merge moves a whole ledger history onto another
            # account and is the case `design-principles.md` names at the top
            # of the confirmation bar. The opaque-token fallback hands that
            # confirmation to the calling agent, so this batch forgoes it and
            # takes the prompt or nothing. Merchant- and security-only batches
            # keep the fallback: neither re-keys a transaction.
            elicitation_only="account_link" in preview.kinds,
            cli_equivalent=(
                "moneybin review decide <decision-id> accept --into <account-id> "
                "--type account-links"
            ),
            cli_note=_identity_remainder_note(preview.plan),
        )
    require_no_pending_input()
    live = await asyncio.to_thread(
        _apply_identity_decisions,
        decisions,
        grant=grant,
        expected_binding=binding,
    )
    operation_id = current_operation_id()
    # An accepted merge re-runs matching, and that pass can auto-merge rows
    # without asking.
    rematch = live.rematch
    actions = [
        *rematch_actions(rematch),
        "Use reviews(status='pending') to continue identity review",
        "Use system_audit_undo(operation_id=...) to reverse this batch",
    ]
    return build_envelope(
        data=IdentityLinksDecidePayload(
            results=[
                IdentityDecisionOutcome(
                    kind=item.request.kind,
                    decision_id=item.request.decision_id,
                    decision=item.request.decision,
                    status=item.status,
                    changed=item.changed,
                    operation_id=operation_id,
                )
                for item in live.items
            ],
            applied_count=live.changed_count,
            operation_id=operation_id,
            rematch_auto_merged=rematch_count(rematch, "auto_merged"),
            rematch_pending_review=rematch_count(rematch, "pending_review"),
            rematch_pending_transfers=rematch_count(rematch, "pending_transfers"),
            rematch_transfers_retired=(
                None if rematch is None else rematch.transfers_retired
            ),
        ),
        actions=actions,
        recovery_actions=rematch_recovery_actions(rematch) or None,
    )


def register_review_tools(mcp: FastMCP) -> None:
    """Register the standard normalized review boundaries."""
    register(
        mcp,
        reviews,
        "reviews",
        "Return exact review counts or one normalized pending/history queue "
        "with deterministic cursor pagination. kind='matches' pending rows hold "
        "both transactions (account, date, amount, description; negative = "
        "expense). kind='rule_conflicts' holds "
        "categorization rules refused because an active rule already matches "
        "the same transactions under a different category; each row names the "
        "rule deciding today and the category the refused rule wanted. "
        "kind='source_categories' holds category terms imported files carry: "
        "pending terms have no mapping yet, history holds mapped and ignored "
        "terms; resolve either with taxonomy_set kind='source_category'. "
        "kind='account_names' holds accounts MoneyBin named itself; settle one "
        "with accounts_set account_name, new or unchanged.",
    )
    register(
        mcp,
        reviews_decide,
        "reviews_decide",
        "Accept or reject an atomic batch of transaction, match, or investment_match "
        "review decisions. Investment decisions require human Elicitation for the "
        "complete batch; acceptance preserves exact evidence and complete lot "
        "selections under stable Golden IDs. Auto-rule decisions use kind='auto_rule'; "
        "inspect estimated_match_count before allow_broad. Rule conflicts use "
        "kind='rule_conflict' with replace, reprioritize or cancel. Keep auto-rule and "
        "rule-conflict decisions in separate calls. Audits write app.categorization_rules "
        "and app.rule_conflicts; undo with system_audit_undo. Accepting a match can reverse "
        "an accepted transfer when one component holds both legs: transfers_retired counts "
        "those; each status reports what committed, including 'reversed' when an accept "
        "loses that tiebreak.",
    )
    register(
        mcp,
        identity_links_decide,
        "identity_links_decide",
        "Atomically accept or reject account, merchant, and security identity "
        "link decisions. Accepting a security decision either merges two "
        "instruments' tax lots, manual events, and price marks, or only binds a "
        "price-feed symbol to a security, which deletes nothing and moves no "
        "row; the confirmation prompt names which one and counts every category "
        "it moves. Accepting an account decision re-runs matching over the "
        "merged account, which can reverse a transfer the user already "
        "accepted: `rematch_transfers_retired` counts those, and "
        "system_audit_undo(operation_id=...) restores them. Any accepted merge or "
        "bind confirms "
        "the exact normalized full batch and complete live before-state; "
        "reject-only batches do not prompt. An accepted account link takes the "
        "prompt only — it refuses confirmation_token, and refuses a client that "
        "cannot prompt rather than issue one.",
    )
