"""Transaction categorization service.

Handles merchant normalization, rule-based categorization, merchant matching,
and taxonomy management. Designed for deterministic operations — LLM-based
auto-categorization lives in the MCP layer (auto_categorize tool).

The public API is the ``CategorizationService`` class. The companion
``AutoRuleService`` (``auto_rule_service.py``) handles the auto-rule
proposal/approval/deactivation lifecycle and depends on this module's
``find_matching_rule``. Pure text helpers (``normalize_description``,
``build_match_inputs``, ``redact_for_llm``) live in
``moneybin.services._text`` so both packages can import from there
without a circular dependency.
"""

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from decimal import Decimal
from typing import Any, Literal, cast

from moneybin import error_codes
from moneybin.config import get_settings as get_settings
from moneybin.database import Database
from moneybin.errors import UserError as UserError
from moneybin.limits import to_amount_grain
from moneybin.privacy.payloads.categories import (
    CategoriesPayload as CategoriesPayload,
)
from moneybin.privacy.payloads.categories import (
    MerchantsPayload as MerchantsPayload,
)
from moneybin.privacy.payloads.categorize import (
    CategorizationRuleHistoryEvent,
    CategorizationRuleSnapshot,
    CategorizationRuleStateResult,
)
from moneybin.privacy.payloads.categorize import (
    CatPendingPayload as CatPendingPayload,
)
from moneybin.protocol.envelope import ResponseEnvelope as ResponseEnvelope
from moneybin.protocol.envelope import build_envelope as build_envelope
from moneybin.repositories.categorization_decisions_repo import (
    CategorizationDecisionsRepo,
)
from moneybin.services._text import (
    build_match_inputs as build_match_inputs,
)
from moneybin.services._text import (
    redact_for_llm as redact_for_llm,
)
from moneybin.services.audit_service import AuditService
from moneybin.services.categorization._shared import (
    SOURCE_PRIORITY as SOURCE_PRIORITY,
)
from moneybin.services.categorization._shared import (
    CategorizationItem as CategorizationItem,
)
from moneybin.services.categorization._shared import (
    CategorizationRuleInput,
    InternalMatchType,
    RuleAuthor,
)
from moneybin.services.categorization._shared import (
    CategorizedBy as CategorizedBy,
)
from moneybin.services.categorization._shared import (
    MatchType as MatchType,
)
from moneybin.services.categorization._shared import (
    Merchant as Merchant,
)
from moneybin.services.categorization._shared import (
    did_you_mean as did_you_mean,
)
from moneybin.services.categorization._shared import (
    is_unselective_contains as is_unselective_contains,
)
from moneybin.services.categorization._shared import (
    match_shape_case_sql as match_shape_case_sql,
)
from moneybin.services.categorization._shared import (
    matches_pattern as matches_pattern,
)
from moneybin.services.categorization._shared import (
    priority_case_sql as priority_case_sql,
)
from moneybin.services.categorization._shared import (
    validate_items as validate_items,
)
from moneybin.services.categorization._shared import (
    validate_rule_items as validate_rule_items,
)
from moneybin.services.categorization.applier import (
    CategoryStateTarget as CategoryStateTarget,
)
from moneybin.services.categorization.applier import (
    MatchApplier,
    RuleCreationResult,
    SourceTermMapping,
    TaxonomyStateTarget,
    TaxonomyTargetPlan,
    TaxonomyTargetResult,
)
from moneybin.services.categorization.applier import (
    MerchantStateTarget as MerchantStateTarget,
)
from moneybin.services.categorization.applier import RuleStateChange as RuleStateChange
from moneybin.services.categorization.applier import RuleStateTarget as RuleStateTarget
from moneybin.services.categorization.applier import RuleTargetPlan as RuleTargetPlan
from moneybin.services.categorization.applier import (
    SourceCategoryStateTarget as SourceCategoryStateTarget,
)
from moneybin.services.categorization.applier import WriteOutcome as WriteOutcome
from moneybin.services.categorization.assist import AssistBridge
from moneybin.services.categorization.assist import (
    RedactedTransaction as RedactedTransaction,
)
from moneybin.services.categorization.conflicts import (
    ConflictDecision as ConflictDecision,
)
from moneybin.services.categorization.conflicts import (
    ConflictDecisionResult as ConflictDecisionResult,
)
from moneybin.services.categorization.conflicts import (
    RuleConflict as RuleConflict,
)
from moneybin.services.categorization.conflicts import (
    RuleConflictsService as RuleConflictsService,
)
from moneybin.services.categorization.conflicts import (
    record_conflicts as record_conflicts,
)
from moneybin.services.categorization.matcher import CategorizationMatcher
from moneybin.services.categorization.matcher import (
    UncategorizedRow as UncategorizedRow,
)
from moneybin.services.categorization.orchestrator import CategorizationOrchestrator
from moneybin.services.categorization.orchestrator import (
    CategorizationResult as CategorizationResult,
)
from moneybin.services.categorization.queries import (
    CategorizationCoverage as CategorizationCoverage,
)
from moneybin.services.categorization.queries import CategorizationQueries
from moneybin.services.categorization.queries import (
    CategorizationStats as CategorizationStats,
)
from moneybin.services.categorization.queries import (
    SourceTermMappingRow as SourceTermMappingRow,
)
from moneybin.services.entity_reference import (
    AmbiguousEntity,
    EntityCandidate,
    MissingEntity,
    resolve_entity_reference,
)
from moneybin.tables import (
    CATEGORIES as CATEGORIES,
)
from moneybin.tables import (
    CATEGORIZATION_RULES as CATEGORIZATION_RULES,
)
from moneybin.tables import (
    CATEGORY_OVERRIDES as CATEGORY_OVERRIDES,
)
from moneybin.tables import (
    FCT_TRANSACTIONS as FCT_TRANSACTIONS,
)
from moneybin.tables import (
    MERCHANTS as MERCHANTS,
)
from moneybin.tables import (
    TRANSACTION_CATEGORIES as TRANSACTION_CATEGORIES,
)
from moneybin.tables import (
    USER_CATEGORIES as USER_CATEGORIES,
)
from moneybin.tables import (
    USER_MERCHANTS as USER_MERCHANTS,
)

logger = logging.getLogger(__name__)


class CategorizationService:
    """Canonical categorization surface — merchants, rules, taxonomy, auto-rules.

    The MCP tools, CLI commands, and import service all start here. Reach a
    single-part operation through its part (``service.queries.stats()``,
    ``service.applier.create_category(...)``). Methods on this class are the
    operations that combine parts, such as a write followed by the categorize
    sweep; the applier's ``*_core`` methods are their write halves and run no
    sweep.
    """

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Bind the service to a database connection.

        ``audit`` is keyword-only so existing positional callers continue
        unchanged. Pass one to share its audit chain with the caller's own
        mutations.
        """
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self.matcher = CategorizationMatcher(db)
        self.review_decisions = CategorizationDecisionsRepo(db)
        self.applier = MatchApplier(db, audit=self._audit)
        self.assist = AssistBridge(db)
        self.queries = CategorizationQueries(db)
        self.orchestrator = CategorizationOrchestrator(
            db, matcher=self.matcher, applier=self.applier
        )
        self.conflicts = RuleConflictsService(db)

    # -- Per-transaction category writes (audit emission via applier) --

    def apply_review_categorization_in_active_txn(
        self,
        transaction_id: str,
        *,
        category_id: str,
        canonical_merchant_name: str | None,
        match_text: str | None,
        existing_merchant_id: str | None,
        category_changed: bool,
        merchant_changed: bool,
        actor: str,
    ) -> str | None:
        """Apply one preflighted review categorization inside the caller's transaction."""
        if category_changed:
            self.applier.set_category_in_active_txn(
                transaction_id,
                category_id=category_id,
                actor=actor,
            )
        if not merchant_changed or canonical_merchant_name is None or not match_text:
            return existing_merchant_id
        if existing_merchant_id is not None:
            self.applier.append_exemplar(
                existing_merchant_id,
                match_text,
                actor=actor,
                in_outer_txn=True,
            )
            return existing_merchant_id
        return self.applier.create_merchant_core(
            None,
            canonical_merchant_name,
            match_type="oneOf",
            category_id=category_id,
            created_by="ai",
            exemplars=[match_text],
            actor=actor,
            in_outer_txn=True,
        )

    # -- Merchant lookup / management --

    def create_merchant(
        self,
        raw_pattern: str | None,
        canonical_name: str,
        *,
        match_type: InternalMatchType = "oneOf",
        category: str | None = None,
        subcategory: str | None = None,
        created_by: str = "ai",
        exemplars: list[str] | None = None,
        reapply: bool = False,
        actor: str = "system",
    ) -> str:
        """Create a merchant mapping; optionally fan out to uncategorized rows.

        Delegates to ``MatchApplier.create_merchant_core``, which routes the
        INSERT through ``UserMerchantsRepo`` (paired audit, Invariant 10). When
        ``reapply=True``, ``categorize_pending`` runs after the insert so the
        new merchant fans out to uncategorized rows immediately. Callers
        inside a batch flow (e.g., ``categorize_items``) skip this and let the
        enclosing snowball pass do the work instead. ``actor`` is threaded to
        the audit row (CLI/MCP pass their surface; default ``"system"``).
        """
        merchant_id = self.applier.create_merchant_core(
            raw_pattern,
            canonical_name,
            match_type=match_type,
            category=category,
            subcategory=subcategory,
            created_by=created_by,
            exemplars=exemplars,
            actor=actor,
        )
        if reapply:
            self.orchestrator.categorize_pending()
        return merchant_id

    # -- Rule management --

    def create_rules(
        self,
        items: Sequence[CategorizationRuleInput],
        *,
        created_by: RuleAuthor,
        reapply: bool = False,
        actor: str = "system",
        allow_broad: bool = False,
        problems: Sequence[Mapping[str, str]] = (),
    ) -> RuleCreationResult:
        """Save a batch of categorization rules, all or none.

        Any problem refuses the whole batch, and the result lists every one.
        ``problems`` carries rows the caller could not parse, so they refuse the
        batch too. A rule that already exists takes the batch's name and priority.

        ``reapply`` runs ``categorize_pending`` after a save that changed a rule.
        ``recategorized`` then counts the rows its *rule* pass wrote, for every
        active rule; the merchant and provider passes are left out, since a
        merchant match would make a new rule look effective.

        ``created_by`` is who authored the rules. It has no default, so a new
        caller cannot inherit the wrong author. ``allow_broad`` accepts
        ``contains`` patterns too short to tell merchants apart.
        """
        plan = self.applier.plan_rule_targets(
            [
                RuleStateTarget(
                    rule_id=None,
                    state="present",
                    name=item.name,
                    merchant_pattern=item.merchant_pattern,
                    match_type=item.match_type,
                    min_amount=to_amount_grain(item.min_amount),
                    max_amount=to_amount_grain(item.max_amount),
                    account=item.account,
                    category=item.category,
                    subcategory=item.subcategory,
                    priority=item.priority,
                )
                for item in items
            ],
            created_by=created_by,
            allow_broad=allow_broad,
        )
        if problems or plan.refused:
            record_conflicts(self._db, plan.conflicts, actor=actor)
            return RuleCreationResult(
                problems=[dict(problem) for problem in problems]
                + [
                    {
                        "name": items[refusal.position].name,
                        "reason": refusal.error.message,
                    }
                    for refusal in plan.refusals
                ],
                conflicts=list(plan.conflicts),
            )
        actions = [item.action for item in plan.items]
        result = RuleCreationResult(
            created=actions.count("create"),
            updated=actions.count("set"),
            existing=actions.count("noop"),
            rule_ids=[item.rule_id for item in plan.items if item.rule_id is not None],
        )
        if plan.changed:
            saved = self.applier.apply_rule_targets(plan, actor=actor)
            result.rule_ids = [rule.rule_id for rule in saved if rule.rule_id]
            if reapply:
                counts = self.orchestrator.categorize_pending()
                result.recategorized = counts["rule"]
        return result

    def find_rule(self, reference: str) -> CategorizationRuleSnapshot:
        """Return the active or switched-off rule with this id or name."""
        rules = {
            rule.rule_id: rule for rule in self.queries.list_rule_snapshots(active=None)
        }
        resolved = resolve_entity_reference(
            reference,
            [
                EntityCandidate(entity_id=rule.rule_id, display_name=rule.name or "")
                for rule in rules.values()
            ],
        )
        if isinstance(resolved, AmbiguousEntity):
            raise UserError(
                "More than one rule has that name. Use the rule ID.",
                code=error_codes.MUTATION_AMBIGUOUS,
                details={"candidate_ids": list(resolved.candidate_ids)},
            )
        if isinstance(resolved, MissingEntity):
            raise UserError(
                f"Rule {reference} not found",
                code=error_codes.TAXONOMY_RULE_NOT_FOUND,
            )
        return rules[resolved.entity_id]

    def set_rule_state(
        self,
        rule_id: str,
        state: Literal["present", "inactive", "absent"],
        *,
        reapply: bool = False,
        actor: str = "system",
    ) -> RuleStateChange:
        """Switch one stored rule on or off, or delete it for good.

        Plans and applies the same target states as the MCP rule tool. A rule
        already in the requested state is reported unchanged, not refused.

        A conflict names the active rule and is not queued: the queue's
        ``replace`` saves a new rule, which would leave this one beside its copy.

        ``reapply`` re-runs the categorize sweep. For a rule that is switched off
        or deleted it first strips what the rule wrote (``categorized_by IN
        ('rule', 'auto_rule')``); writes from higher-priority sources that carry
        this rule_id stay.
        """
        rule = self.find_rule(rule_id)
        target = RuleStateTarget(rule_id=rule.rule_id, state=state)
        if state == "present":
            target = replace(
                target,
                name=rule.name,
                merchant_pattern=rule.merchant_pattern,
                match_type=rule.match_type,
                min_amount=rule.min_amount,
                max_amount=rule.max_amount,
                account_id=rule.account_id,
                category=rule.category,
                subcategory=rule.subcategory,
                priority=rule.priority,
            )
        plan = self.applier.plan_rule_targets(
            [target],
            created_by=cast(RuleAuthor, rule.created_by),
            # Its author accepted the pattern when the rule was saved.
            allow_broad=True,
        )
        if plan.conflicts:
            other = plan.conflicts[0].existing_rule_id
            raise UserError(
                f"{plan.conflicts[0].why()} Only one of them can be on.",
                code=error_codes.TAXONOMY_RULE_CONFLICT,
                details={"existing_rule_id": other},
                hint=(
                    "Switch the other rule off first: 'moneybin transactions "
                    f"categorize rules set {other} --inactive'"
                ),
            )
        if plan.refused:
            raise plan.refusal_error()
        if plan.changed:
            result = self.applier.apply_rule_targets(plan, actor=actor)[0]
        else:
            result = CategorizationRuleStateResult(
                rule_id=rule.rule_id, state=state, changed=False
            )
        written = 0
        if reapply:
            if state != "present":
                written = self.applier.delete_rule_categorizations(
                    rule.rule_id, actor=actor
                )
            written += self.orchestrator.categorize_pending()["total"]
        return RuleStateChange(result, recategorized=written > 0)

    # -- Imported category-source-map curation --

    def resolve_source_term(
        self,
        *,
        source_type: str | None = None,
        source_origin: str,
        category: str,
        subcategory: str | None,
        category_id: str | None = None,
        new_category: str | None = None,
        ignore: bool = False,
        actor: str = "system",
    ) -> SourceTermMapping:
        """Map one imported vocabulary term to a MoneyBin category, or ignore it.

        See :meth:`MatchApplier.resolve_source_term_core` for the write contract
        (exactly one of ``category_id`` / ``new_category`` / ``ignore``,
        atomic commit, ``source_type`` derived when omitted).

        The mapping always follows through: once the write commits,
        ``categorize_pending`` runs, so a new mapping categorizes its rows at
        once and the rows a changed mapping withdrew are re-evaluated. The
        result's ``categorized`` counts transactions this term newly
        categorized; ``recategorized`` counts those whose earlier
        categorization from it was withdrawn, whatever they hold now.
        """
        mapping = self.applier.resolve_source_term_core(
            source_type=source_type,
            source_origin=source_origin,
            category=category,
            subcategory=subcategory,
            category_id=category_id,
            new_category=new_category,
            ignore=ignore,
            actor=actor,
        )
        return self._follow_through([mapping])[0]

    def remove_source_term(
        self,
        *,
        source_type: str | None = None,
        source_origin: str,
        category: str,
        subcategory: str | None,
        actor: str = "system",
    ) -> SourceTermMapping:
        """Delete one imported term's mapping so the term returns to pending.

        See :meth:`MatchApplier.remove_source_term_core`. The categorizations the
        mapping produced are withdrawn and re-evaluated by the sweep that
        follows, as a changed mapping's are.
        """
        mapping = self.applier.remove_source_term_core(
            source_type=source_type,
            source_origin=source_origin,
            category=category,
            subcategory=subcategory,
            actor=actor,
        )
        return self._follow_through([mapping])[0]

    def _follow_through(
        self, mappings: Sequence[SourceTermMapping]
    ) -> list[SourceTermMapping]:
        """Run the sweep after committed mapping writes and count what each gained."""
        held = [self.applier.source_term_categorized_ids(m) for m in mappings]
        try:
            self.orchestrator.categorize_pending()
        except Exception as exc:
            # The mappings and their withdrawals are already committed.
            logger.error(
                f"Categorize sweep failed after a mapping commit: {type(exc).__name__}"
            )
            withdrawn = sum(m.recategorized for m in mappings)
            raise UserError(
                "The mapping is stored, but the categorize sweep that follows "
                f"it failed. {withdrawn} earlier categorization(s) from the "
                "changed term(s) were withdrawn, and the sweep may have "
                "re-categorized only some of them before it stopped; running "
                "it again finishes the change.",
                code=error_codes.REFRESH_CATEGORIZE_FAILED,
                hint="💡 Run 'moneybin refresh --step categorize' to finish it.",
            ) from exc
        return [
            replace(
                mapping,
                categorized=len(
                    self.applier.source_term_categorized_ids(mapping)
                    - before
                    - mapping.withdrawn_ids
                ),
            )
            for mapping, before in zip(mappings, held, strict=True)
        ]

    def apply_taxonomy_targets(
        self,
        targets: Sequence[TaxonomyStateTarget],
        *,
        actor: str,
        verify: Callable[[TaxonomyTargetPlan], None] | None = None,
    ) -> list[TaxonomyTargetResult]:
        """Apply a taxonomy target-state batch atomically.

        A changed source-category target follows through as
        :meth:`resolve_source_term` does: one sweep runs after the commit,
        and each such result's ``source_mapping`` carries its counts.
        """
        results = self.applier.apply_taxonomy_targets_core(
            targets,
            actor=actor,
            verify=verify,
        )
        changed = [r.source_mapping for r in results if r.source_mapping is not None]
        if not changed:
            return results
        swept = iter(self._follow_through(changed))
        return [
            replace(result, source_mapping=next(swept))
            if result.source_mapping is not None
            else result
            for result in results
        ]

    # -- Batch orchestration --

    def categorize_run(
        self,
        methods: list[Literal["rules", "merchants"]] | None = None,
    ) -> dict[str, Any]:
        """Run the engine cascade. Returns per-method counts in a unified shape.

        Args:
            methods: Engines to run in order. Defaults to ["rules", "merchants"]
                (the existing categorize_pending cascade).

        Returns:
            Dict with applied_by_method (per-engine counts) and total_applied.
        """
        effective = methods or ["rules", "merchants"]
        result: dict[str, Any] = {
            "applied_by_method": {},
            "total_applied": 0,
        }
        # Canonical order → use the shared-scan optimization. Other orders
        # (e.g. ["merchants", "rules"]) fall through to the per-method path
        # below, which runs engines in the requested order — necessary to
        # honor the order contract documented on the MCP tool.
        # categorize_pending() shares one uncategorized-rows fetch across both
        # engines and enforces rule-priority-wins on conflicts.
        # include_provider_native=False keeps this fast path scoped to
        # exactly the two requested engines — categorize_pending's default
        # also runs two provider_native passes (plaid, source_category_map),
        # which `methods: list[Literal["rules", "merchants"]]` has no way to
        # request and this breakdown has no key to report them under.
        if effective == ["rules", "merchants"]:
            breakdown = self.orchestrator.categorize_pending(
                include_provider_native=False
            )
            # categorize_pending returns {"rule": N, "merchant": N, "plaid": N,
            # "source_category_map": N, "total": N} — keys are singular; the
            # public API exposes plural for symmetry with the methods=[...]
            # parameter.
            result["applied_by_method"] = {
                "rules": breakdown.get("rule", 0),
                "merchants": breakdown.get("merchant", 0),
            }
            result["total_applied"] = sum(result["applied_by_method"].values())
            return result
        # Otherwise run methods individually in the requested order.
        for method in effective:
            if method == "rules":
                count = len(self.orchestrator.apply_rules())
            elif method == "merchants":
                count = self.orchestrator.apply_merchant_categories()
            else:  # pragma: no cover — type system blocks other values
                raise ValueError(f"Unknown method: {method}")
            result["applied_by_method"][method] = count
            result["total_applied"] += count
        return result

    # -- Taxonomy / catalog reads --

    def list_rule_history(self) -> list[CategorizationRuleHistoryEvent]:
        """Project complete categorization-rule audit transitions."""
        events = self._audit.list_events(
            target_table="categorization_rules",
            limit=None,
        )
        events.sort(key=lambda event: event.audit_id, reverse=True)
        events.sort(key=lambda event: event.target_id or "")
        events.sort(key=lambda event: event.occurred_at, reverse=True)
        return [
            CategorizationRuleHistoryEvent(
                event_id=event.audit_id,
                occurred_at=event.occurred_at,
                operation_id=event.operation_id,
                rule_id=event.target_id or "",
                action=event.action,
                prior=self._rule_history_snapshot(event.before_value, event.target_id),
                current=self._rule_history_snapshot(event.after_value, event.target_id),
            )
            for event in events
        ]

    @staticmethod
    def _rule_history_snapshot(
        value: dict[str, Any] | None,
        target_id: str | None,
    ) -> CategorizationRuleSnapshot | None:
        """Convert one lossless audit row image into a typed rule state."""
        if value is None:
            return None

        def amount(name: str) -> Decimal | None:
            raw = value.get(name)
            return Decimal(str(raw)) if raw is not None else None

        return CategorizationRuleSnapshot(
            rule_id=str(value.get("rule_id") or target_id or ""),
            name=value.get("name"),
            merchant_pattern=value.get("merchant_pattern"),
            match_type=value.get("match_type"),
            min_amount=amount("min_amount"),
            max_amount=amount("max_amount"),
            account_id=value.get("account_id"),
            category=value.get("category"),
            subcategory=value.get("subcategory"),
            category_id=value.get("category_id"),
            priority=(
                int(value["priority"]) if value.get("priority") is not None else None
            ),
            is_active=(
                bool(value["is_active"]) if value.get("is_active") is not None else None
            ),
            created_by=value.get("created_by"),
            created_at=value.get("created_at"),
            updated_at=value.get("updated_at"),
        )

    def list_pending_review_transactions(
        self,
        *,
        limit: int | None,
        sort: Literal["date", "impact"] = "date",
        min_amount: Decimal | None = None,
        max_amount: Decimal | None = None,
        account_id: str | None = None,
        transaction_id: str | None = None,
    ) -> list[dict[str, Any]] | None:
        """Filter eligible attempts before ordering/limiting, then project only those IDs."""
        rows = self.queries.list_uncategorized_transactions(
            limit=limit,
            sort=sort,
            min_amount=min_amount,
            max_amount=max_amount,
            account_id=account_id,
            pending_only=True,
            transaction_id=transaction_id,
        )
        if rows is None:
            return None
        attempts = self.review_decisions.project_pending_attempts([
            str(row["transaction_id"]) for row in rows
        ])
        return [
            {
                **row,
                "decision_id": str(attempts[str(row["transaction_id"])]["decision_id"]),
            }
            for row in rows
            if str(row["transaction_id"]) in attempts
        ]
