"""Transactions categorize namespace tools — rules, categorization, auto-rules."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from typing import Literal, NoReturn

from fastmcp import FastMCP

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import RecoveryAction, UserError
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import require_no_pending_input
from moneybin.privacy.payloads.categorize import (
    AutoStatsPayload,
    CategorizationRulesCoarsePayload,
    CategorizationRulesCurrentView,
    CategorizationRulesHistoryView,
    CategorizationRulesSetPayload,
    CategorizationRuleStateResult,
    CategorizeCommitPayload,
    CategorizeRunPayload,
    CategorizeStatsPayload,
    CategorizeStatsWithAutoPayload,
    ImproveAiPayload,
)
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.write_contracts import CategorizationRuleTarget
from moneybin.services.account_service import AccountService
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import (
    CategorizationResult,
    CategorizationService,
    record_conflicts,
    validate_items,
)
from moneybin.services.categorization.applier import (
    RuleStateTarget,
    RuleTargetPlan,
)
from moneybin.services.mutation_context import current_operation_id

logger = logging.getLogger(__name__)

# How to fix a refused rule, for both refusal sites. The queue read is fully
# determined; the decision is not — which conflict, and which of the three
# resolutions, is the user's call — so it stays `suggested` with its missing
# arguments named, per RecoveryAction's contract.
_RULE_CONFLICT_RECOVERY = [
    RecoveryAction(
        tool="reviews",
        arguments={"kind": "rule_conflicts"},
        rationale=(
            "Read both rules, the matcher they share, and the category each assigns."
        ),
        confidence="certain",
        idempotent=True,
    ),
    RecoveryAction(
        tool="reviews_decide",
        arguments={},
        rationale=(
            "Settle the conflict with one decisions entry per refusal — "
            "kind='rule_conflict', the decision_id the queue names, and one of "
            "replace, reprioritize, or cancel — once the user picks."
        ),
        confidence="suggested",
        idempotent=False,
    ),
]


def _to_rule_state_target(
    target: CategorizationRuleTarget, accounts: AccountService
) -> RuleStateTarget:
    """Translate the strict MCP target contract into the service-owned type."""
    matcher = target.matcher
    account = matcher.account if matcher is not None else None
    return RuleStateTarget(
        rule_id=target.rule_id,
        state=target.state,
        merchant_pattern=matcher.value if matcher is not None else None,
        match_type=matcher.type if matcher is not None else None,
        min_amount=matcher.min_amount if matcher is not None else None,
        max_amount=matcher.max_amount if matcher is not None else None,
        account_id=accounts.resolve_account(account) if account is not None else None,
        category=target.category,
        subcategory=target.subcategory,
        priority=target.priority,
    )


def _rule_targets_binding(
    rules: list[CategorizationRuleTarget], plan: RuleTargetPlan
) -> ConfirmationBinding:
    """Bind a destructive batch to validated targets and resolved rule IDs."""
    return ConfirmationBinding(
        arguments={
            "rules": [rule.model_dump(mode="json") for rule in rules],
            "live_states": [
                {
                    "rule_id": item.rule_id,
                    "action": item.action,
                    "before_digest": item.before_digest,
                }
                for item in plan.items
            ],
        },
        resolved_ids=plan.resolved_ids,
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="transactions_categorize_rules_set",
        blast_radius={
            "rules": len(rules),
            "changed_rules": len(plan.changed),
            "deleted_rules": sum(item.action == "delete" for item in plan.items),
        },
    )


def _preview_rule_targets(rules: list[CategorizationRuleTarget]) -> RuleTargetPlan:
    """Validate target-state resolution without opening a mutation transaction."""
    with get_database(read_only=True) as db:
        accounts = AccountService(db)
        return CategorizationService(db).applier.plan_rule_targets([
            _to_rule_state_target(rule, accounts) for rule in rules
        ])


def _apply_rule_targets(
    rules: list[CategorizationRuleTarget],
    plan: RuleTargetPlan,
    *,
    grant: ConfirmationGrant | None,
    expected_binding: ConfirmationBinding,
) -> list[CategorizationRuleStateResult]:
    """Re-preflight and write every changed rule within one audited transaction."""
    with get_database(read_only=False) as db:
        service = CategorizationService(db)

        def verify(live_plan: RuleTargetPlan) -> None:
            binding = _rule_targets_binding(rules, live_plan)
            if grant is not None:
                grant.verify(binding)
            elif binding.canonical_bytes() != expected_binding.canonical_bytes():
                raise UserError(
                    "Categorization rule state changed after preflight.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        result = service.applier.apply_rule_targets(plan, actor="mcp", verify=verify)
    return [
        CategorizationRuleStateResult(
            rule_id=item.rule_id,
            state=item.state,
            changed=item.changed,
        )
        for item in result
    ]


def _refuse_rule_conflicts(plan: RuleTargetPlan) -> NoReturn:
    """Queue the refused targets for review, then refuse the batch.

    The write lands before the raise — and outside it, so the committed
    conflict rows survive — because the refusal is only actionable if
    ``reviews(kind='rule_conflicts')`` can name what was refused.
    """
    with get_database(read_only=False) as db:
        record_conflicts(db, plan.conflicts, actor="mcp", surface="rule_targets")
    raise UserError(
        "A rule in this batch matches the same transactions as an "
        "active rule and assigns a different category.",
        code=error_codes.TAXONOMY_RULE_CONFLICT,
        details={"conflict_ids": [c.conflict_id for c in plan.conflicts]},
        recovery_actions=_RULE_CONFLICT_RECOVERY,
    )


@mcp_tool(domain="categorize", read_only=False, destructive=True, idempotent=True)
async def transactions_categorize_rules_set_coarse(
    rules: list[CategorizationRuleTarget],
    confirmation_token: str | None = None,
) -> ResponseEnvelope[CategorizationRulesSetPayload]:
    """Atomically declare complete categorization-rule target states."""
    if not rules:
        raise UserError(
            "rules must contain at least one target.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    plan = await asyncio.to_thread(_preview_rule_targets, rules)
    if plan.conflicts:
        # Refuse the batch whole and record the conflicts for review. Dropping
        # only the conflicting member would report a target state that was
        # never applied, and this tool's contract is atomic.
        require_no_pending_input()
        await asyncio.to_thread(_refuse_rule_conflicts, plan)
    expected_binding = _rule_targets_binding(rules, plan)
    if confirmation_token is not None and not plan.destructive:
        raise UserError(
            "confirmation_token is only valid when removing a present rule.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    grant: ConfirmationGrant | None = None
    if plan.destructive or confirmation_token is not None:
        grant = await grant_confirmation_or_raise(
            binding=expected_binding if confirmation_token is None else None,
            message=(
                "Remove the selected categorization rule(s)? Their full prior "
                "state is retained in the audit log and can be restored with "
                "system_audit_undo(operation_id)."
            ),
            confirmation_token=confirmation_token,
        )
    require_no_pending_input()
    results = await asyncio.to_thread(
        _apply_rule_targets,
        rules,
        plan,
        grant=grant,
        expected_binding=expected_binding,
    )
    operation_id = current_operation_id()
    return build_envelope(
        data=CategorizationRulesSetPayload(
            results=results,
            operation_id=operation_id,
        ),
        recovery_actions=[
            RecoveryAction(
                tool="system_audit_undo",
                arguments={"operation_id": operation_id},
                rationale="Restore the audited rule-state mutation.",
                confidence="certain",
                idempotent=False,
            )
        ],
    )


@mcp_tool(domain="categorize")
def transactions_categorize_rules_coarse(
    view: Literal["active", "inactive", "history"] = "active",
) -> ResponseEnvelope[CategorizationRulesCoarsePayload]:
    """Read active, inactive, or complete historical categorization-rule states."""
    with get_database(read_only=True) as db:
        service = CategorizationService(db)
        if view == "history":
            payload: CategorizationRulesCoarsePayload = CategorizationRulesHistoryView(
                kind="history",
                events=service.list_rule_history(),
            )
        else:
            payload = CategorizationRulesCurrentView(
                kind=view,
                rules=service.queries.list_rule_snapshots(active=view == "active"),
            )
    return build_envelope(data=payload)


def register_categorization_coarse_reads(mcp: FastMCP) -> None:
    """Register the standard categorization-rule read projection."""
    register(
        mcp,
        transactions_categorize_rules_coarse,
        "transactions_categorize_rules",
        "Read active, inactive, or audit-backed historical categorization rules. "
        "Use view='history' to include prior and deleted states; statistics "
        "are available from system_status(sections=['categorization']).",
        privacy_actor="transactions_categorize_rules",
    )


def register_categorization_coarse_writes(mcp: FastMCP) -> None:
    """Register the standard declarative categorization-rule write."""
    register(
        mcp,
        transactions_categorize_rules_set_coarse,
        "transactions_categorize_rules_set",
        "Atomically declare categorization rules present, inactive, or absent. "
        "Present requires matcher, category, and priority; inactive and absent "
        "require rule_id and forbid replacement fields. The tool advertises its "
        "maximum destructive risk, but asks for exact payload-bound confirmation "
        "only before a present rule is hard-deleted. Rule removal is recoverable "
        "with system_audit_undo(operation_id=...). A target matching the same "
        "transactions as an active rule under a different category fails the "
        "whole batch with taxonomy_rule_conflict: nothing is written, and "
        "error.details.conflict_ids names each refusal for "
        "reviews(kind='rule_conflicts').",
        privacy_actor="transactions_categorize_rules_set",
    )


def transactions_categorize_stats(
    include_auto: bool = False,
) -> ResponseEnvelope[CategorizeStatsPayload | CategorizeStatsWithAutoPayload]:
    """Get categorization coverage statistics.

    Returns total transactions, categorized count, uncategorized count,
    percentage categorized, breakdown by categorization source, and
    plaid_unmapped — the count of Plaid transactions whose PFC code has no
    category-source-bridge mapping yet (omitted when no Plaid data is
    present).

    The coverage figures — everything except ``plaid_unmapped`` — cover the
    transactions that need categorizing, not the whole ledger: confirmed
    transfer legs, archived accounts, and transactions whose account never
    resolved are excluded, matching is_categorizable. So
    ``total_transactions`` is the size of that population rather than a count
    of all transactions, ``uncategorized`` equals what reviews(kind=
    'categorization') will hand back, and the three reconcile
    (total = categorized + uncategorized).

    ``plaid_unmapped`` is deliberately ledger-wide and sits outside that
    reconciliation. It measures the category bridge, not this user's backlog —
    whether a PFC code has a mapping does not depend on the transaction being
    archived or a transfer leg — so it may legitimately exceed
    ``total_transactions``. Do not subtract or compare it against the coverage
    figures.

    The source breakdown carries one bucket per persisted ``categorized_by``
    value (``user``, ``rule``, ``auto_rule``, ``migration``, ``ml``,
    ``provider_native``, ``ai``) plus one reporting-only bucket, and sums to
    ``categorized``. Rows written via merchant-pattern matching are split out
    of ``rule`` into ``merchant_map`` so the count reconciles with
    transactions_categorize_rules' rule list, though the persisted
    ``categorized_by`` value on those rows is still ``rule``. Category text a
    source file supplied counts only once a mapping translates it, and then
    falls in ``provider_native``.

    Args:
        include_auto: When True, also return auto-rule health metrics
            (active auto-rules, pending proposals, transactions categorized
            by auto-rules). The response ``data`` becomes a
            ``CategorizeStatsWithAutoPayload`` (``{overall: {...}, auto: {...}}``)
            instead of the flat ``CategorizeStatsPayload`` shape. Default
            False returns the flat overall shape.
    """
    with get_database(read_only=True) as db:
        overall = CategorizationService(db).queries.stats()
        if not include_auto:
            return build_envelope(
                data=overall.to_payload(),
                actions=[
                    "Use reviews(kind='categorization') for uncategorized transactions"
                ],
            )
        auto_data = AutoRuleService(db).stats()
    # include_auto=True: composite of overall coverage + auto-rule health, as a
    # typed payload so the annotation matches the runtime shape and the privacy
    # middleware derives the tier from real fields.
    return build_envelope(
        data=CategorizeStatsWithAutoPayload(
            overall=overall.to_payload(),
            auto=AutoStatsPayload(
                active_auto_rules=auto_data.active_auto_rules,
                pending_proposals=auto_data.pending_proposals,
                transactions_categorized=auto_data.transactions_categorized,
            ),
        ),
        actions=[
            "Use reviews(kind='categorization') for uncategorized transactions",
            "Use transactions_categorize_rules(view='history') to inspect "
            "persisted rule state changes",
        ],
    )


@mcp_tool(domain="categorize", read_only=False)
def transactions_categorize_commit(
    items: Sequence[Mapping[str, str | None]],
) -> ResponseEnvelope[CategorizeCommitPayload]:
    """Commit externally-decided categorizations for a batch of transactions.

    Each item should have ``transaction_id``, ``category``, and optionally
    ``subcategory`` and ``canonical_merchant_name``. Transactions that
    already have a category are overwritten (subject to source-precedence
    rules).

    Also auto-creates exemplar-only merchant mappings from each row's
    normalized match_text so future rows with the same match_text are
    categorized automatically via the merchant matcher. When
    ``canonical_merchant_name`` is provided, multiple rows with different
    match_text values are merged under one merchant identity by appending
    exemplars rather than spawning per-row merchants.

    Typical caller: an LLM that received redacted rows from
    transactions_categorize_assist, proposed categorizations, the user
    reviewed, and the LLM now persists the accepted decisions.

    Args:
        items: List of dicts with transaction_id, category, optional
            subcategory, and optional canonical_merchant_name.
    """
    if not items:
        empty = CategorizationResult(applied=0, skipped=0, errors=0, error_details=[])
        return build_envelope(
            data=empty.to_payload(),
            actions=[
                "Use transactions_categorize_rules to review auto-created rules",
                "Use reviews(kind='categorization') to fetch the next batch",
            ],
        )

    validated, parse_errors = validate_items(items)
    with get_database(read_only=False) as db:
        result = CategorizationService(db).orchestrator.categorize_items(validated)
    result.merge_parse_errors(parse_errors)
    return build_envelope(
        data=result.to_payload(),
        actions=[
            "Use transactions_categorize_rules to review auto-created rules",
            "Use reviews(kind='categorization') to fetch the next batch",
        ],
    )


@mcp_tool(domain="categorize", read_only=False)
def transactions_categorize_run(
    methods: list[Literal["rules", "merchants"]] | None = None,
    operation: Literal["categorize", "improve_ai"] = "categorize",
) -> ResponseEnvelope[CategorizeRunPayload | ImproveAiPayload]:
    """Run categorization or upgrade AI guesses to provider-native categories.

    ``operation="categorize"`` runs deterministic engines over uncategorized
    transactions. ``rules`` applies active user-authored pattern rules and
    ``merchants`` applies the stored merchant catalog. Engines run in the
    order given; the canonical order takes an optimized shared-scan path.

    ``operation="improve_ai"`` revisits only transactions currently labeled
    by AI and upgrades those with a confident provider-native category. It
    forbids ``methods`` because rules/merchant engines target a different
    transaction population. Amounts use the accounting convention: negative
    = expense, positive = income; transfers exempt.

    Args:
        operation: ``categorize`` (default) or ``improve_ai``.
        methods: Engines to run in the listed order. Defaults to
            ["rules", "merchants"]. Valid only for ``categorize``.
    """
    if operation == "improve_ai":
        if methods is not None:
            raise UserError(
                "methods is valid only when operation='categorize'.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        with get_database(read_only=False) as db:
            count = CategorizationService(db).orchestrator.improve_ai_categories()
        return build_envelope(
            data=ImproveAiPayload(upgraded_count=count),
            sensitivity="low",
            actions=[
                "Use system_status(sections=['categorization']) to check coverage",
            ],
        )

    with get_database(read_only=False) as db:
        data = CategorizationService(db).categorize_run(methods=methods)
    payload = CategorizeRunPayload(
        applied_by_method=data["applied_by_method"], total_applied=data["total_applied"]
    )
    return build_envelope(
        data=payload,
        actions=[
            "Use system_status(sections=['categorization']) to check coverage",
            "Use reviews(kind='categorization') for remaining rows",
        ],
    )


def register_transactions_categorize_tools(mcp: FastMCP) -> None:
    """Register the standard categorization read and write boundaries."""
    register_categorization_coarse_reads(mcp)
    register(
        mcp,
        transactions_categorize_commit,
        "transactions_categorize_commit",
        "Commit a caller-reviewed categorization batch to "
        "app.transaction_categories and app.user_merchants. Re-categorize a "
        "transaction to replace a prior decision.",
    )
    register(
        mcp,
        transactions_categorize_run,
        "transactions_categorize_run",
        "Run deterministic categorization engines or upgrade confident AI "
        "guesses to provider-native categories. operation='categorize' accepts "
        "methods; operation='improve_ai' forbids it. Amounts use the accounting "
        "convention: negative = expense, positive = income; transfers exempt.",
    )
    register_categorization_coarse_writes(mcp)
