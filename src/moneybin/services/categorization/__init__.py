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
from collections.abc import Callable, Sequence
from dataclasses import replace
from decimal import Decimal
from typing import Any, Literal

from moneybin import error_codes
from moneybin.config import get_settings as get_settings
from moneybin.database import Database
from moneybin.errors import UserError as UserError
from moneybin.metrics.registry import (
    CATEGORIZE_APPLY_POST_COMMIT_DURATION_SECONDS as CATEGORIZE_APPLY_POST_COMMIT_DURATION_SECONDS,
)
from moneybin.metrics.registry import (
    CATEGORIZE_APPLY_POST_COMMIT_ROWS_AFFECTED as CATEGORIZE_APPLY_POST_COMMIT_ROWS_AFFECTED,
)
from moneybin.metrics.registry import (
    CATEGORIZE_DURATION_SECONDS as CATEGORIZE_DURATION_SECONDS,
)
from moneybin.metrics.registry import (
    CATEGORIZE_ERRORS_TOTAL as CATEGORIZE_ERRORS_TOTAL,
)
from moneybin.metrics.registry import (
    CATEGORIZE_ITEMS_TOTAL as CATEGORIZE_ITEMS_TOTAL,
)
from moneybin.metrics.registry import (
    CATEGORIZE_MATCH_OUTCOME_TOTAL as CATEGORIZE_MATCH_OUTCOME_TOTAL,
)
from moneybin.metrics.registry import (
    CATEGORIZE_WRITE_SKIPPED_PRECEDENCE_TOTAL as CATEGORIZE_WRITE_SKIPPED_PRECEDENCE_TOTAL,
)
from moneybin.metrics.registry import (
    MERCHANT_EXEMPLAR_COUNT as MERCHANT_EXEMPLAR_COUNT,
)
from moneybin.privacy.payloads.categories import (
    CategoriesPayload as CategoriesPayload,
)
from moneybin.privacy.payloads.categories import (
    MerchantsPayload as MerchantsPayload,
)
from moneybin.privacy.payloads.categorize import (
    CategorizationRuleHistoryEvent,
    CategorizationRuleSnapshot,
)
from moneybin.privacy.payloads.categorize import (
    CategorizeRulesPayload as CategorizeRulesPayload,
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
    CategorizationItem,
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
    match_shape_case_sql as match_shape_case_sql,
)
from moneybin.services.categorization._shared import (
    matches_pattern as matches_pattern,
)
from moneybin.services.categorization._shared import (
    priority_case_sql as priority_case_sql,
)
from moneybin.services.categorization._shared import (
    score_match_shape as score_match_shape,
)
from moneybin.services.categorization._shared import (
    validate_items as validate_items,
)
from moneybin.services.categorization._shared import (
    validate_match_type as validate_match_type,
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
    RuleStateTarget,
    RuleTargetPlan,
    RuleTargetResult,
    SourceTermMapping,
    TaxonomyStateTarget,
    TaxonomyTargetPlan,
    TaxonomyTargetResult,
    WriteOutcome,
)
from moneybin.services.categorization.applier import (
    MerchantStateTarget as MerchantStateTarget,
)
from moneybin.services.categorization.applier import (
    SourceCategoryStateTarget as SourceCategoryStateTarget,
)
from moneybin.services.categorization.assist import (
    AssistBridge,
    RedactedTransaction,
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
from moneybin.services.categorization.matcher import (
    CategorizationMatcher,
    UncategorizedRow,
)
from moneybin.services.categorization.orchestrator import (
    CategorizationOrchestrator,
    CategorizationResult,
)
from moneybin.services.categorization.queries import (
    CategorizationCoverage,
    CategorizationQueries,
    CategorizationStats,
    SourceTermMappingRow,
    UnmappedSourceTerm,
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

    All categorization operations route through this class. The MCP tools, CLI
    commands, and import service share this single entry point so caller-visible
    behavior is consistent across surfaces.
    """

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Bind the service to a database connection.

        ``audit`` is keyword-only so existing positional callers continue
        unchanged. Used by ``set_category`` / ``clear_category`` to emit
        ``category.set`` / ``category.clear`` audit events alongside the
        ``app.transaction_categories`` mutation.
        """
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._matcher = CategorizationMatcher(db)
        self._review_decisions = CategorizationDecisionsRepo(db)
        self._applier = MatchApplier(db, audit=self._audit)
        self._assist = AssistBridge(db)
        self._queries = CategorizationQueries(db)
        self._orchestrator = CategorizationOrchestrator(
            db, matcher=self._matcher, applier=self._applier
        )

    # -- Per-transaction category writes (audit emission via applier) --

    def set_category(
        self,
        transaction_id: str,
        *,
        category: str,
        subcategory: str | None = None,
        categorized_by: Literal["user"] = "user",
        actor: str,
    ) -> None:
        """Upsert a transaction's user category and emit ``category.set`` audit."""
        self._applier.set_category(
            transaction_id,
            category=category,
            subcategory=subcategory,
            categorized_by=categorized_by,
            actor=actor,
        )

    def set_category_in_active_txn(
        self,
        transaction_id: str,
        *,
        category: str,
        subcategory: str | None,
        categorized_by: Literal["user"] = "user",
        actor: str,
        resolve_transaction_id: bool = True,
        category_id: str | None = None,
    ) -> None:
        """``set_category`` body without txn boundaries (caller owns the transaction)."""
        self._applier.set_category_in_active_txn(
            transaction_id,
            category=category,
            subcategory=subcategory,
            categorized_by=categorized_by,
            actor=actor,
            resolve_transaction_id=resolve_transaction_id,
            category_id=category_id,
        )

    def apply_review_categorization_in_active_txn(
        self,
        transaction_id: str,
        *,
        category: str,
        subcategory: str | None,
        canonical_merchant_name: str | None,
        match_text: str | None,
        existing_merchant_id: str | None,
        category_changed: bool,
        merchant_changed: bool,
        actor: str,
    ) -> str | None:
        """Apply one preflighted review categorization inside the caller's transaction."""
        if category_changed:
            self.set_category_in_active_txn(
                transaction_id,
                category=category,
                subcategory=subcategory,
                actor=actor,
            )
        if not merchant_changed or canonical_merchant_name is None or not match_text:
            return existing_merchant_id
        if existing_merchant_id is not None:
            self._applier.append_exemplar(
                existing_merchant_id,
                match_text,
                actor=actor,
                in_outer_txn=True,
            )
            return existing_merchant_id
        return self._applier.create_merchant_core(
            None,
            canonical_merchant_name,
            match_type="oneOf",
            category=category,
            subcategory=subcategory,
            created_by="ai",
            exemplars=[match_text],
            actor=actor,
            in_outer_txn=True,
        )

    def find_review_merchant(
        self,
        canonical_name: str,
        *,
        category: str,
        subcategory: str | None,
    ) -> str | None:
        """Resolve an existing exemplar merchant for review-decision preflight."""
        return self._applier.find_merchant_by_canonical_name(
            canonical_name,
            category=category,
            subcategory=subcategory,
        )

    def record_committed_review_merchants(
        self,
        *,
        created_merchant_ids: tuple[str, ...],
        touched_merchant_ids: tuple[str, ...],
    ) -> None:
        """Publish deferred review-merchant observability after commit."""
        self._applier.record_committed_review_merchants(
            created_merchant_ids=created_merchant_ids,
            touched_merchant_ids=touched_merchant_ids,
        )

    def review_decision_for_transaction(
        self,
        transaction_id: str,
    ) -> dict[str, Any] | None:
        """Return the canonical review decision for one transaction."""
        return self._review_decisions.fetch_by_transaction_id(transaction_id)

    def project_pending_review_attempts(
        self,
        transaction_ids: list[str],
    ) -> dict[str, dict[str, Any]]:
        """Project versioned pending attempts for a transaction batch."""
        return self._review_decisions.project_pending_attempts(transaction_ids)

    def list_review_decision_history(self) -> list[dict[str, Any]]:
        """Return preserved categorization proposal-attempt history."""
        return self._review_decisions.history()

    def clear_category(self, transaction_id: str, *, actor: str) -> None:
        """Delete a transaction's category row and emit ``category.clear`` audit."""
        self._applier.clear_category(transaction_id, actor=actor)

    # -- Merchant lookup / management --

    def match_merchant(
        self, description: str, memo: str | None = None
    ) -> dict[str, str | None] | None:
        """Look up a merchant by raw description (and optional memo)."""
        return self._matcher.match_merchant(description, memo)

    def fetch_active_rules(self) -> list[tuple[Any, ...]]:
        """Return all active rules in priority order (priority ASC, created_at ASC)."""
        return self._matcher.fetch_active_rules()

    @staticmethod
    def match_first_rule(
        rules: list[tuple[Any, ...]],
        description: str,
        amount: float | None,
        account_id: str | None,
        memo: str | None = None,
    ) -> tuple[str, str, str | None, str] | None:
        """Return ``(rule_id, category, subcategory, created_by)`` for the first rule that matches."""
        return CategorizationMatcher.match_first_rule(
            rules, description, amount, account_id, memo
        )

    def find_matching_rule(
        self,
        transaction_id: str,
        *,
        rules_override: list[tuple[Any, ...]] | None = None,
        txn_row_override: tuple[str, float | None, str | None, str | None]
        | None = None,
    ) -> tuple[str, str, str | None, str] | None:
        """Return the first active rule matching this transaction, or ``None``."""
        return self._matcher.find_matching_rule(
            transaction_id,
            rules_override=rules_override,
            txn_row_override=txn_row_override,
        )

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
        merchant_id = self._applier.create_merchant_core(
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
            self.categorize_pending()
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
    ) -> RuleCreationResult:
        """Create multiple categorization rules in one call (idempotent).

        Delegates to ``MatchApplier.create_rules_core``, which routes each
        INSERT through ``CategorizationRulesRepo`` (paired audit, Invariant 10).
        When ``reapply=True`` and at least one rule was newly created,
        ``categorize_pending`` runs so the new rules fan out to uncategorized
        rows immediately, and the result's ``recategorized`` carries the rows
        that sweep's *rule* pass categorized (every active rule, not only the
        ones just created) — ``None`` when no sweep ran. The same sweep also
        runs the merchant and provider passes; their rows are not counted,
        because the CLI and MCP present this figure as what rules did, and a
        merchant match would otherwise make a new rule look effective.
        ``actor`` is threaded to the audit rows
        (CLI/MCP pass their surface; default ``"system"``).

        ``created_by`` is who authored the rules. It has no default, so a new
        caller cannot inherit the wrong author.

        ``allow_broad`` overrides the unselective-``contains`` refusal (a
        pattern too short to discriminate) — see ``create_rules_core`` for
        why this differs from the auto-rule "broad" test.
        """
        result = self._applier.create_rules_core(
            items, created_by=created_by, actor=actor, allow_broad=allow_broad
        )
        if reapply and result.created > 0:
            counts = self.categorize_pending()
            result.recategorized = counts["rule"]
        return result

    def deactivate_rule(
        self, rule_id: str, *, reapply: bool = False, actor: str = "system"
    ) -> bool:
        """Soft-delete a rule by setting ``is_active=false``.

        Returns ``True`` if the rule existed (and is now inactive),
        ``False`` if no rule with that ID was found.

        When ``reapply=True`` and the rule was deactivated, strips any
        categorizations the now-deactivated rule had written
        (``categorized_by IN ('rule', 'auto_rule')`` with this rule_id) so
        those rows become pending again, then runs ``categorize_pending`` to
        re-evaluate them against the remaining active matchers. Writes from
        higher-priority sources (user/migration/ml/provider_native) that happen
        to share this rule_id reference are left intact.
        """
        deactivated = self._applier.deactivate_rule_core(rule_id, actor=actor)
        if reapply and deactivated:
            self._applier.delete_rule_categorizations(rule_id, actor=actor)
            self.categorize_pending()
        return deactivated

    # -- Rule conflicts --

    def list_rule_conflicts(self) -> list[dict[str, Any]]:
        """Return rule conflicts awaiting a decision, oldest first."""
        return RuleConflictsService(self._db).list_pending()

    def list_rule_conflict_history(self) -> list[dict[str, Any]]:
        """Return settled rule conflicts, newest decision first."""
        return RuleConflictsService(self._db).list_history()

    def count_rule_conflicts(self) -> int:
        """Return the exact number of rule conflicts awaiting a decision."""
        return RuleConflictsService(self._db).count_pending()

    def count_rule_conflict_history(self) -> int:
        """Return the exact number of settled rule conflicts."""
        return RuleConflictsService(self._db).count_history()

    def resolve_rule_conflicts(
        self,
        decisions: Sequence[ConflictDecision],
        *,
        actor: str = "system",
    ) -> list[ConflictDecisionResult]:
        """Apply an atomic batch of rule-conflict resolutions."""
        return RuleConflictsService(self._db).decide(decisions, actor=actor)

    def record_rule_conflicts(
        self,
        conflicts: Sequence[RuleConflict],
        *,
        actor: str = "system",
        surface: str = "rule_targets",
    ) -> None:
        """Persist conflicts a preflight found so review can offer a decision."""
        record_conflicts(self._db, conflicts, actor=actor, surface=surface)

    def plan_rule_targets(self, targets: Sequence[RuleStateTarget]) -> RuleTargetPlan:
        """Preflight a complete categorization-rule target-state batch."""
        return self._applier.plan_rule_targets(targets)

    def apply_rule_targets(
        self,
        plan: RuleTargetPlan,
        *,
        actor: str,
        verify: Callable[[RuleTargetPlan], None] | None = None,
    ) -> list[RuleTargetResult]:
        """Apply a preflighted rule batch atomically through audited repositories."""
        return self._applier.apply_rule_targets(plan, actor=actor, verify=verify)

    # -- Category management --

    def create_category(
        self,
        category: str,
        *,
        subcategory: str | None = None,
        description: str | None = None,
        actor: str = "system",
        in_outer_txn: bool = False,
    ) -> str:
        """Create a custom user category (active by default)."""
        return self._applier.create_category(
            category,
            subcategory=subcategory,
            description=description,
            actor=actor,
            in_outer_txn=in_outer_txn,
        )

    # -- Imported category-source-map curation --

    def list_unmapped_source_terms(
        self, *, namespace: str | None = None
    ) -> list[UnmappedSourceTerm]:
        """List distinct imported vocabulary terms with no bridge mapping.

        ``namespace`` optionally filters to one ``source_origin`` (an
        exporter slug). See
        :meth:`CategorizationQueries.list_unmapped_source_terms`.
        """
        return self._queries.list_unmapped_source_terms(namespace=namespace)

    def list_source_term_mappings(self) -> list[SourceTermMappingRow]:
        """List curated imported-term mappings, mapped and ignored."""
        return self._queries.list_source_term_mappings()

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

        See :meth:`MatchApplier.resolve_source_term` for the write contract
        (exactly one of ``category_id`` / ``new_category`` / ``ignore``,
        atomic commit, ``source_type`` derived when omitted).

        The mapping always follows through: once the write commits,
        ``categorize_pending`` runs, so a new mapping categorizes its rows at
        once and the rows a changed mapping withdrew are re-evaluated. The
        result's ``categorized`` counts transactions this term newly
        categorized; ``recategorized`` counts those whose earlier
        categorization from it was withdrawn, whatever they hold now.
        """
        mapping = self._applier.resolve_source_term(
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

        See :meth:`MatchApplier.remove_source_term`. The categorizations the
        mapping produced are withdrawn and re-evaluated by the sweep that
        follows, as a changed mapping's are.
        """
        mapping = self._applier.remove_source_term(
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
        held = [self._applier.source_term_categorized_ids(m) for m in mappings]
        try:
            self.categorize_pending()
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
                    self._applier.source_term_categorized_ids(mapping)
                    - before
                    - mapping.withdrawn_ids
                ),
            )
            for mapping, before in zip(mappings, held, strict=True)
        ]

    def plan_taxonomy_targets(
        self, targets: Sequence[TaxonomyStateTarget]
    ) -> TaxonomyTargetPlan:
        """Preflight category, merchant, and source-category target states."""
        return self._applier.plan_taxonomy_targets(targets)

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
        results = self._applier.apply_taxonomy_targets(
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

    def toggle_category(
        self,
        category_id: str,
        *,
        is_active: bool,
        actor: str = "system",
        in_outer_txn: bool = False,
    ) -> None:
        """Enable or disable a category. Existing categorizations are preserved."""
        self._applier.toggle_category(
            category_id, is_active=is_active, actor=actor, in_outer_txn=in_outer_txn
        )

    def delete_category(
        self, category_id: str, *, force: bool = False, actor: str = "system"
    ) -> None:
        """Hard-delete a user-created category. See applier for full semantics."""
        self._applier.delete_category(category_id, force=force, actor=actor)

    # -- Categorization core --

    def write_categorization(
        self,
        *,
        transaction_id: str,
        category: str,
        subcategory: str | None,
        categorized_by: str,
        merchant_id: str | None = None,
        rule_id: str | None = None,
        confidence: float | None = None,
        in_outer_txn: bool = False,
        resolve_transaction_id: bool = True,
    ) -> WriteOutcome:
        """Insert or replace a categorization, respecting source precedence.

        Pass ``in_outer_txn=True`` when the caller already owns a transaction
        (e.g. the auto-rule approve cascade); the repo then joins it instead of
        opening a nested one (DuckDB has no nested transactions).

        ``resolve_transaction_id`` forwards to :meth:`MatchApplier.write_categorization`
        — see its docstring. A loop caller that bulk-resolved its ids up front
        via ``resolve_curation_transaction_ids`` passes ``False``.
        """
        return self._applier.write_categorization(
            transaction_id=transaction_id,
            category=category,
            subcategory=subcategory,
            categorized_by=categorized_by,
            merchant_id=merchant_id,
            rule_id=rule_id,
            confidence=confidence,
            in_outer_txn=in_outer_txn,
            resolve_transaction_id=resolve_transaction_id,
        )

    # -- Batch orchestration --

    def categorize_items(
        self, items: Sequence[CategorizationItem]
    ) -> CategorizationResult:
        """Assign categories to multiple transactions with merchant auto-creation."""
        return self._orchestrator.categorize_items(items)

    def apply_rules(
        self, *, uncategorized: list[UncategorizedRow] | None = None
    ) -> set[str]:
        """Apply active categorization rules to uncategorized transactions."""
        return self._orchestrator.apply_rules(uncategorized=uncategorized)

    def apply_merchant_categories(
        self,
        *,
        uncategorized: list[UncategorizedRow] | None = None,
        skip_txn_ids: set[str] | None = None,
    ) -> int:
        """Apply merchant-based categories to uncategorized transactions."""
        return self._orchestrator.apply_merchant_categories(
            uncategorized=uncategorized, skip_txn_ids=skip_txn_ids
        )

    def apply_plaid_categories(self) -> int:
        """Apply Plaid PFC categories (via the category-source bridge) to still-uncategorized Plaid transactions."""
        return self._orchestrator.apply_plaid_categories()

    def apply_source_category_map(self) -> int:
        """Apply imported category text (via the category-source bridge) to still-uncategorized rows."""
        return self._orchestrator.apply_source_category_map()

    def improve_ai_categories(self) -> int:
        """Upgrade AI-guessed categorizations to confident Plaid provider_native."""
        return self._orchestrator.improve_ai_categories()

    def categorize_pending(self) -> dict[str, int]:
        """Categorize all pending (uncategorized) transactions."""
        return self._orchestrator.categorize_pending()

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
            breakdown = self._orchestrator.categorize_pending(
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
                count = len(self._orchestrator.apply_rules())
            elif method == "merchants":
                count = self._orchestrator.apply_merchant_categories()
            else:  # pragma: no cover — type system blocks other values
                raise ValueError(f"Unknown method: {method}")
            result["applied_by_method"][method] = count
            result["total_applied"] += count
        return result

    # -- Taxonomy / catalog reads --

    def get_active_categories(self) -> list[dict[str, str | bool | None]]:
        """Get all active categories."""
        return self._queries.get_active_categories()

    def get_all_categories(self, *, include_inactive: bool) -> CategoriesPayload:
        """Get categories with consistent field shape including is_active."""
        return self._queries.get_all_categories(include_inactive=include_inactive)

    def list_rules(self) -> CategorizeRulesPayload:
        """List all categorization rules (active and inactive) ordered by priority."""
        return self._queries.list_rules()

    def list_rule_snapshots(self, *, active: bool) -> list[CategorizationRuleSnapshot]:
        """List exact current rule states in deterministic order."""
        return self._queries.list_rule_snapshots(active=active)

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

    def list_merchants(self) -> MerchantsPayload:
        """List all merchant name mappings ordered by canonical name."""
        return self._queries.list_merchants()

    def list_uncategorized_transactions(
        self,
        *,
        limit: int | None,
        sort: Literal["date", "impact"] = "date",
        min_amount: Decimal = Decimal("0"),
        account_id: str | None = None,
    ) -> list[dict[str, Any]] | None:
        """List uncategorized transactions from the curator-impact view.

        ``sort`` is ``'date'`` (most recent first) or ``'impact'`` (ABS(amount)
        * age_days, largest first). ``min_amount`` and ``account_id`` filter the
        results before sorting.
        """
        return self._queries.list_uncategorized_transactions(
            limit=limit,
            sort=sort,
            min_amount=min_amount,
            account_id=account_id,
        )

    def list_pending_review_transactions(
        self,
        *,
        limit: int | None,
        sort: Literal["date", "impact"] = "date",
        min_amount: Decimal = Decimal("0"),
        account_id: str | None = None,
        transaction_id: str | None = None,
    ) -> list[dict[str, Any]] | None:
        """Filter eligible attempts before ordering/limiting, then project only those IDs."""
        rows = self._queries.list_uncategorized_transactions(
            limit=limit,
            sort=sort,
            min_amount=min_amount,
            account_id=account_id,
            pending_only=True,
            transaction_id=transaction_id,
        )
        if rows is None:
            return None
        attempts = self.project_pending_review_attempts([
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

    def count_pending_review(self) -> int:
        """Count current pending attempts, distinct from uncategorized inventory."""
        return self._queries.count_pending_review()

    def list_categorization_history(self) -> list[dict[str, Any]]:
        """Return persisted transaction-category decisions newest first."""
        return self._queries.list_categorization_history()

    def count_uncategorized(self) -> int:
        """Return how many transactions need a category."""
        return self._queries.count_uncategorized()

    def coverage(self) -> CategorizationCoverage:
        """Count what needs categorizing, and how much of it already is."""
        return self._queries.coverage()

    def categorization_stats(self) -> dict[str, int | float]:
        """Get summary statistics about categorization coverage."""
        return self._queries.categorization_stats()

    def stats(self) -> CategorizationStats:
        """Get categorization stats as a typed result."""
        return self._queries.stats()

    def categorize_assist(
        self,
        limit: int = 100,
        account_filter: list[str] | None = None,
        date_range: tuple[str, str] | None = None,
    ) -> list[RedactedTransaction]:
        """Return uncategorized transactions as redacted records for LLM review."""
        return self._assist.categorize_assist(
            limit=limit,
            account_filter=account_filter,
            date_range=date_range,
        )
