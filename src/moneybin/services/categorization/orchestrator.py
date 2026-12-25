"""Batch categorization: coordinates matcher reads and applier writes.

The orchestrator owns every multi-row "drive transactions through matching
to produce category writes" flow. It composes :class:`CategorizationMatcher`
(read-only) and :class:`MatchApplier` (writes); the facade constructs all
three, and callers reach this one as ``service.orchestrator``.

Flow inventory:

- :meth:`categorize_items` — apply an LLM-validated batch of
  (transaction_id, category) decisions; resolves merchants, writes
  categorizations, accumulates exemplars, runs a post-commit snowball.
- :meth:`apply_rules` — sweep uncategorized rows against active
  categorization rules.
- :meth:`apply_merchant_categories` — sweep uncategorized rows against the
  merchant catalog.
- :meth:`apply_plaid_categories` — sweep still-uncategorized Plaid rows
  against the two-tier category-source bridge, confidence-gated.
- :meth:`improve_ai_categories` — opt-in upgrade pass: re-run the same
  bridge lookup against ``categorized_by='ai'`` rows so a confident
  provider-native match replaces an earlier AI guess.
- :meth:`apply_source_category_map` — sweep still-uncategorized imported
  (tabular/manual) rows against the same category-source bridge, keyed by
  each row's own ``source_origin`` instead of a provider code; no
  confidence gate (a curated mapping is a deterministic assertion, not an
  ML classifier's guess).
- :meth:`categorize_pending` — combined snowball: scan uncategorized once,
  run rules pass, then merchants pass (rule wins on overlap), then the two
  provider_native passes (plaid, source category map) last to fill the long
  tail.

The dense entry point is :meth:`_categorize_items_inner`. It pulls from
several layers: taxonomy validation, batch transaction read, cached
merchants + rules from the matcher, the auto-rule observation hook
(lazy-imported to keep the module dependency one-way), and the applier's
write + exemplar accumulator. Source-precedence enforcement lives in
``MatchApplier.write_categorization`` — lower-priority sources cannot
overwrite higher-priority writes, so a rejected LLM suggestion never
poisons future matching or auto-rule training.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from time import perf_counter
from typing import TYPE_CHECKING, Any, Literal

import duckdb

from moneybin.database import Database
from moneybin.errors import exception_origin
from moneybin.matching.aliasing import resolve_curation_transaction_ids
from moneybin.metrics.registry import (
    CATEGORIZE_APPLY_POST_COMMIT_DURATION_SECONDS,
    CATEGORIZE_APPLY_POST_COMMIT_ROWS_AFFECTED,
    CATEGORIZE_DURATION_SECONDS,
    CATEGORIZE_ERRORS_TOTAL,
    CATEGORIZE_ITEMS_TOTAL,
    CATEGORIZE_MATCH_OUTCOME_TOTAL,
    CATEGORIZE_PROVIDER_NATIVE_TOTAL,
    CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL,
    MERCHANT_RESOLUTION_OUTCOME_TOTAL,
)
from moneybin.privacy.payloads.categorize import CategorizeCommitPayload
from moneybin.services._text import build_match_inputs
from moneybin.services.categorization._shared import (
    PLAID_MIN_CONFIDENCE,
    CategorizationItem,
    CategorizedBy,
    CategoryIdCache,
    Merchant,
    did_you_mean,
    plaid_bridge_match_predicate,
    plaid_confidence_to_numeric,
    source_category_bridge_match_predicate,
)
from moneybin.services.categorization.applier import MatchApplier
from moneybin.services.categorization.matcher import (
    CategorizationMatcher,
    UncategorizedRow,
    match_merchant_with_name,
)
from moneybin.tables import (
    BRIDGE_CATEGORY_SOURCE_MAP,
    CATEGORIES,
    INT_TRANSACTIONS_MATCHED,
    INT_TRANSACTIONS_MERGED,
    SEED_SOURCE_PRIORITY,
    TRANSACTION_CATEGORIES,
)

if TYPE_CHECKING:
    from moneybin.services.merchant_resolver import MerchantResolver

logger = logging.getLogger(__name__)

# Per-engine counts. `categorize_pending()` restates them in its run summary,
# so they are duplicates on the console — but `categorize_run(methods=[...])`
# calls these engines directly with no summary of its own, and neither the MCP
# tool nor `--output json` logs the result. INFO on a child logger the console
# denylist covers keeps the file's record on every path; `logger.debug` would
# emit nothing at all, since the root logger sits at INFO.
_engine_counts_logger = logger.getChild("engine_counts")


@dataclass(slots=True)
class CategorizationResult:
    """Typed result for categorization operations."""

    applied: int
    skipped: int
    errors: int
    error_details: list[dict[str, Any]]
    merchants_created: int = 0

    def to_payload(self) -> CategorizeCommitPayload:
        """Return a typed payload for the MCP/CLI envelope boundary."""
        return CategorizeCommitPayload(
            applied=self.applied,
            skipped=self.skipped,
            errors=self.errors,
            merchants_created=self.merchants_created,
            error_details=list(self.error_details),
        )

    def merge_parse_errors(self, parse_errors: list[dict[str, Any]]) -> None:
        """Prepend boundary-validation errors and reflect them in the error count."""
        if not parse_errors:
            return
        self.error_details = parse_errors + self.error_details
        self.errors += len(parse_errors)


class CategorizationOrchestrator:
    """Drives transactions through matching to produce category writes.

    Composes a :class:`CategorizationMatcher` (read-only) and a
    :class:`MatchApplier` (writes). Holds no state of its own beyond the
    injected collaborators; every method is a self-contained flow.
    """

    def __init__(
        self,
        db: Database,
        *,
        matcher: CategorizationMatcher,
        applier: MatchApplier,
    ) -> None:
        """Bind the orchestrator to its collaborators."""
        self._db = db
        self._matcher = matcher
        self._applier = applier

    def categorize_items(
        self, items: Sequence[CategorizationItem]
    ) -> CategorizationResult:
        """Assign categories to multiple transactions with merchant auto-creation.

        For each item, looks up the transaction description, resolves or creates
        a merchant mapping, then inserts/replaces the category assignment.
        Merchant resolution is best-effort — failures do not prevent categorization.

        Descriptions, merchants, and rules are fetched once per batch, and each
        distinct category is looked up once. Proposals, merchants to reuse, and
        the writes themselves still cost queries for every item.

        Auto-applies ``categorize_pending`` after writes commit so newly-created
        merchants and exemplars immediately fan out to remaining uncategorized
        rows (the "snowball" — categorization-matching-mechanics.md §Apply
        order, bug 4). Source-priority enforcement from
        ``MatchApplier.write_categorization`` keeps user manual edits safe.

        Args:
            items: Validated list of CategorizationItem (transaction_id, category,
                optional subcategory). Validation is the caller's responsibility —
                use ``validate_items`` at the CLI/MCP boundary before calling this.

        Returns:
            CategorizationResult with applied/skipped/error counts.
        """
        _start = perf_counter()
        try:
            result = self._categorize_items_inner(items)
            # Refresh the review-queue gauge once per batch, not once per
            # proposal (moved off MerchantResolver._propose's per-call site,
            # mirrors the apply_merchant_categories tail call). Runs
            # unconditionally — even a precedence-skipped row's rung-3
            # proposal must not leave the gauge stale until the next batch op.
            # deferred: module-scope import would cycle
            from moneybin.services.merchant_resolver import (
                refresh_merchant_link_pending_gauge,
            )

            refresh_merchant_link_pending_gauge(self._db)
            # Snowball: fan newly-created merchants/exemplars out to remaining
            # uncategorized rows. Skipped on no-op batches so we don't churn a
            # pending sweep when nothing committed.
            if result.applied > 0 or result.merchants_created > 0:
                snowball_start = perf_counter()
                try:
                    counts = self.categorize_pending()
                    CATEGORIZE_APPLY_POST_COMMIT_ROWS_AFFECTED.observe(counts["total"])
                finally:
                    CATEGORIZE_APPLY_POST_COMMIT_DURATION_SECONDS.observe(
                        perf_counter() - snowball_start
                    )
            return result
        except Exception:
            CATEGORIZE_ERRORS_TOTAL.inc()
            raise
        finally:
            CATEGORIZE_DURATION_SECONDS.observe(perf_counter() - _start)

    def _categorize_items_inner(
        self, items: Sequence[CategorizationItem]
    ) -> CategorizationResult:
        applied = 0
        skipped = 0
        errors = 0
        merchants_created = 0
        error_details: list[dict[str, Any]] = []

        if not items:
            return CategorizationResult(
                applied=applied,
                skipped=skipped,
                errors=errors,
                error_details=error_details,
                merchants_created=merchants_created,
            )

        # Phase 1 — validate categories against the active taxonomy.
        # Fetch once for the whole batch so cost is O(1) in batch size.
        try:
            valid_category_set = {
                row[0]
                for row in self._db.execute(
                    f"SELECT DISTINCT category FROM {CATEGORIES.full_name} WHERE is_active"  # CATEGORIES is a TableRef constant
                ).fetchall()
            }
        except duckdb.CatalogException:
            # View not yet materialized (e.g., seed categories not loaded); skip validation.
            valid_category_set = None

        if valid_category_set:
            valid_sorted = sorted(valid_category_set)
            validated_items: list[CategorizationItem] = []
            for item in items:
                if item.category not in valid_category_set:
                    errors += 1
                    suggestions = did_you_mean(item.category, valid_sorted)
                    reason = (
                        f"Invalid category {item.category!r}; "
                        f"did you mean: {', '.join(suggestions)}"
                        if suggestions
                        else f"Invalid category {item.category!r}"
                    )
                    error_details.append({
                        "transaction_id": item.transaction_id,
                        "reason": reason,
                        "error": "invalid_category",
                        "invalid_value": item.category,
                        "valid_categories": valid_sorted,
                        "did_you_mean": suggestions,
                    })
                else:
                    validated_items.append(item)
            items = validated_items

            if not items:
                CATEGORIZE_ITEMS_TOTAL.labels(outcome="error").inc(errors)
                return CategorizationResult(
                    applied=applied,
                    skipped=skipped,
                    errors=errors,
                    error_details=error_details,
                    merchants_created=merchants_created,
                )

        # Phase 2 — batch-fetch txn rows (description + amount + account_id)
        txn_ids = [item.transaction_id for item in items]
        # Bulk-resolved once for the whole batch (issue #538 perf follow-up):
        # this is the categorize-commit workflow's caller-supplied ids, so
        # Phase 4 below must route through the curation resolution seam, but
        # a per-item resolve_curation_transaction_id() call inside that loop
        # would turn a batch write into O(n) query round trips. An id absent
        # here (bulk check found it not live, and the single-id alias walk
        # still couldn't resolve it) is reported as a per-item error in
        # Phase 4 rather than aborting the batch.
        resolved_txn_ids = resolve_curation_transaction_ids(self._db, txn_ids)
        # Which DISTINCT raw ids resolve to each live transaction — a batch
        # built from a stale preview can carry both a superseded id and its
        # canonical id (or two different superseded ids that forward to one
        # live row). Keyed by distinct source id, not raw occurrence count: a
        # literal duplicate transaction_id submitted twice (e.g. an LLM
        # correcting itself within one batch) is not this collision — that
        # shape is already handled by write_categorization's source-priority
        # guard (first applies, second is skipped as lower_priority_source)
        # and must keep working exactly as before. Checked per-item in Phase 4
        # below, mirroring transaction_service._reject_composed_annotations's
        # overlap guard.
        resolved_id_sources: dict[str, set[str]] = {}
        for item in items:
            resolved = resolved_txn_ids.get(item.transaction_id)
            if resolved is not None:
                resolved_id_sources.setdefault(resolved, set()).add(item.transaction_id)
        # Lazy import keeps the module-level dependency one-way
        # (auto_rule_service → categorization).
        from moneybin.services.auto_rule_service import (
            AutoRuleService,
            RecordingContext,
            TxnRow,
        )

        txn_rows: dict[str, TxnRow] = {}
        # Fetch by the RESOLVED ids, not the caller's original txn_ids: a
        # superseded id has no row under itself in core.fct_transactions, so
        # fetching by the original id silently starves Phase 4's context
        # lookups (description/memo/merchant fields) for exactly the
        # superseded-id case this module resolves ids to support. An id
        # resolve_curation_transaction_ids couldn't resolve is simply absent
        # from resolved_txn_ids.values() and reported as a Phase 4 error below.
        fetch_ids = list(dict.fromkeys(resolved_txn_ids.values()))
        # merchant_entity_id lives on core.bridge_merchant_entities;
        # fetch_rows_for_ids LEFT JOINs it on the gold transaction_id (falling
        # back to a NULL entity id when the bridge or its entity columns are
        # absent) so rung-0 entity resolution can run before name matching.
        try:
            rows = self._matcher.fetch_rows_for_ids(fetch_ids)
            txn_rows = {
                row.transaction_id: TxnRow(
                    description=row.description,
                    amount=float(row.amount) if row.amount is not None else None,
                    account_id=str(row.account_id)
                    if row.account_id is not None
                    else None,
                    memo=row.memo,
                    source_type=str(row.source_type)
                    if row.source_type is not None
                    else None,
                    merchant_name=str(row.merchant_name)
                    if row.merchant_name is not None
                    else None,
                    merchant_entity_id=str(row.merchant_entity_id)
                    if row.merchant_entity_id is not None
                    else None,
                    merchant_entity_source_type=str(row.merchant_entity_source_type)
                    if row.merchant_entity_source_type is not None
                    else None,
                )
                for row in (rows or [])
            }
        except Exception as e:  # best-effort; degrades to no merchant resolution
            logger.warning(
                f"Could not batch-fetch transaction rows: {type(e).__name__} "
                f"at {exception_origin(e.__cause__ or e)}"
            )

        # Phase 3 — fetch merchants and active rules once for the whole batch.
        # Guard against any non-CatalogException (schema drift, binder errors, etc.)
        # so a merchant-table or rules-table failure doesn't block all category
        # writes for the batch.
        try:
            raw_merchants = self._matcher.fetch_merchants()
            cached_merchants: list[Merchant] = (
                list(raw_merchants) if raw_merchants is not None else []
            )
        except Exception as e:  # best-effort; degrades to no merchant resolution
            logger.warning(
                f"Could not batch-fetch merchants: {type(e).__name__} "
                f"at {exception_origin(e.__cause__ or e)}"
            )
            cached_merchants = []
        try:
            cached_rules = self._matcher.fetch_active_rules()
        except Exception as e:  # best-effort; degrades to no rule cover checks
            logger.warning(
                f"Could not batch-fetch active rules: {type(e).__name__} "
                f"at {exception_origin(e.__cause__ or e)}"
            )
            cached_rules = []

        category_ids = CategoryIdCache(self._db)
        ctx = RecordingContext(
            txn_rows=txn_rows,
            active_rules=cached_rules,
            merchant_mappings=cached_merchants,
            category_ids=category_ids,
        )
        auto_rule_svc = AutoRuleService(self._db)

        # Rung-0 merchant resolution (M1T): resolve a transaction's merchant by
        # Plaid's merchant_entity_id before name matching. Bindings, rejected, and
        # pending are loaded once for the batch; the resolver mutates the cache in
        # place as it mints/binds so later items in the same batch adopt earlier
        # mints. Lazy import mirrors auto_rule_service above — MerchantResolver
        # imports back into this package (applier), so a module-level import cycles.
        resolver, bindings, rejected, pending = self._build_merchant_resolver()

        # Phase 4 — per-item categorization (writes only)
        for item in items:
            txn_id = item.transaction_id
            category = item.category
            subcategory = item.subcategory
            if txn_id not in resolved_txn_ids:
                # Neither txn_id nor anything it forwards to names a live
                # transaction (issue #538) — reported per-item, same as any
                # other Phase 4 failure, rather than aborting the batch.
                errors += 1
                error_details.append({
                    "transaction_id": txn_id,
                    # Named specifically rather than reusing the generic
                    # "check logs" reason below: the remedy differs. A stale
                    # id is fixed by re-reading the preview that produced it,
                    # not by retrying this call, and the caller can only tell
                    # those apart if the reason says so.
                    "reason": (
                        "The transaction reference did not match a "
                        "transaction; re-run the preview to get current ids."
                    ),
                })
                continue
            resolved_txn_id = resolved_txn_ids[txn_id]
            if len(resolved_id_sources.get(resolved_txn_id, ())) > 1:
                # Two or more DIFFERENT raw ids resolve to the same live
                # transaction (e.g. a superseded id and its canonical id).
                # Applying them independently would let same-priority writes
                # race (the second silently wins) and double-run merchant
                # resolution, auto-rule recording, and exemplar accumulation
                # for what is really one transaction — reject every
                # colliding item rather than let iteration order decide. A
                # literal duplicate transaction_id is NOT this case (see the
                # resolved_id_sources comment above) and falls through to
                # write_categorization's existing source-priority guard.
                errors += 1
                error_details.append({
                    "transaction_id": txn_id,
                    "reason": (
                        "Skipped: another item in this batch resolves to "
                        "the same live transaction; submit one "
                        "categorization per live transaction."
                    ),
                    "error": "resolved_id_collision",
                })
                continue
            try:
                # Resolve pre-existing merchant first (read-only) so the
                # precedence-guarded write below can attach the matched
                # merchant_id when one already exists. Side-effects
                # (auto-rule recording + exemplar accumulation) are deferred
                # until after a successful write so a rejected suggestion
                # (lower-priority source) cannot poison merchant matching or
                # auto-rule training.
                merchant_id: str | None = None
                existing: dict[str, Any] | None = None
                # ctx is keyed by the RESOLVED id (Phase 2 fetches by
                # resolved_txn_ids.values()), so every lookup below uses
                # resolved_txn_id, not the caller's original txn_id.
                description = ctx.description_for(resolved_txn_id)
                memo = ctx.memo_for(resolved_txn_id)
                match_text, _norm_desc, _norm_memo = build_match_inputs(
                    description, memo
                )
                # Guard changed from `if match_text` to `if ctx.merchant_mappings`:
                # match_merchant_with_name can now match on merchant_name even
                # when description/memo is blank (spec Decision 3 rung 2).
                if ctx.merchant_mappings:
                    try:
                        existing = match_merchant_with_name(
                            ctx.merchant_mappings,
                            description=description,
                            memo=memo,
                            merchant_name=ctx.merchant_name_for(resolved_txn_id),
                        )
                        if existing:
                            merchant_id = existing["merchant_id"]
                    except Exception as e:  # merchant lookup is best-effort
                        logger.debug(
                            f"Could not resolve merchant for {txn_id}: "
                            f"{type(e).__name__} at "
                            f"{exception_origin(e.__cause__ or e)}"
                        )

                # Rung-0 (M1T): resolve by Plaid merchant_entity_id. Runs for
                # every item (a Plaid row may carry an entity id with no name
                # match) and after name matching so the resolver can adopt/
                # auto-bind/propose against the name match `existing`. A rung-4
                # mint sets merchant_id, which correctly gates the exemplar
                # accumulator off for id-bearing rows below.
                # INVARIANT: the entity mint/bind is a Plaid-asserted identity
                # fact, committed regardless of whether THIS row's
                # categorization write lands below (spec Decision 7). Unlike
                # the exemplar accumulator (which LEARNS from a write and so
                # gates on outcome.written), identity is precedence-independent.
                # Guarded by
                # test_novel_entity_mints_merchant_even_when_write_precedence_skipped.
                merchant_id, entity_created = self._resolve_entity_merchant(
                    resolver,
                    bindings,
                    self._applier,
                    rejected=rejected,
                    pending=pending,
                    merchant_entity_id=ctx.merchant_entity_id_for(resolved_txn_id),
                    source_type=ctx.merchant_entity_source_type_for(resolved_txn_id),
                    provider_merchant_name=ctx.merchant_name_for(resolved_txn_id),
                    name_match=existing,
                    current_merchant_id=merchant_id,
                )
                if entity_created:
                    # A rung-4 entity mint created a new merchant — count it alongside the
                    # exemplar-path mints below so CategorizationResult.merchants_created
                    # reflects Plaid entity mints, not just AI-named merchants.
                    merchants_created += 1

                outcome = self._applier.write_categorization(
                    transaction_id=resolved_txn_id,
                    category=category,
                    subcategory=subcategory,
                    categorized_by="ai",
                    merchant_id=merchant_id,
                    resolve_transaction_id=False,
                    category_ids=category_ids,
                )
                if not outcome.written:
                    # Higher-priority source already categorized this row;
                    # leave it alone and surface as a skip. Skip auto-rule
                    # learning and exemplar accumulation entirely — the
                    # suggestion was rejected, so mutating downstream state
                    # based on it would poison future matching.
                    skipped += 1
                    error_details.append({
                        "transaction_id": txn_id,
                        "reason": (
                            "Skipped: a higher-priority categorization "
                            "(user, rule, or other) already covers this transaction."
                        ),
                        "error": "lower_priority_source",
                    })
                    continue

                applied += 1

                # Side-effects gated on outcome.written — only fire when the
                # categorization actually landed.
                try:
                    auto_rule_svc.record_categorization(
                        resolved_txn_id,
                        category,
                        subcategory=subcategory,
                        merchant_id=merchant_id,
                        context=ctx,
                    )
                except Exception as e:  # auto-rule learning is best-effort
                    logger.warning(
                        f"auto-rule recording failed: {type(e).__name__} "
                        f"at {exception_origin(e.__cause__ or e)}"
                    )

                # Exemplar accumulator (categorization-matching-mechanics.md
                # §Schema changes). When no merchant matched this row, either
                # grow the exemplar set of an existing oneOf merchant with
                # the same LLM-proposed canonical_merchant_name, or create a
                # new exemplar-only merchant. System-generated merchants
                # never invent a contains pattern from the full description —
                # that over-generalized aggregator strings (bug 3).
                if merchant_id is None and match_text:
                    try:
                        canonical_name = item.canonical_merchant_name or match_text
                        existing_id = self._applier.find_merchant_by_canonical_name(
                            canonical_name,
                            category=category,
                            subcategory=subcategory,
                        )
                        if existing_id is not None:
                            self._applier.append_exemplar(existing_id, match_text)
                        else:
                            new_merchant_id = self._applier.create_merchant_core(
                                None,
                                canonical_name,
                                match_type="oneOf",
                                category=category,
                                subcategory=subcategory,
                                created_by="ai",
                                exemplars=[match_text],
                                category_ids=category_ids,
                            )
                            merchants_created += 1
                            # Register into context so subsequent items in this
                            # batch see the new exemplar-only merchant at the
                            # head of the merchant list (oneOf is first per
                            # CategorizationMatcher.fetch_merchants ordering).
                            new_row = Merchant(
                                merchant_id=new_merchant_id,
                                raw_pattern=None,
                                match_type="oneOf",
                                canonical_name=canonical_name,
                                category=category,
                                subcategory=subcategory,
                                exemplars=[match_text],
                            )
                            ctx.register_new_merchant(new_row)
                    except Exception as e:  # exemplar accumulation is best-effort; categorization proceeds without it
                        logger.debug(
                            f"Could not accumulate exemplar for {txn_id}: "
                            f"{type(e).__name__} at "
                            f"{exception_origin(e.__cause__ or e)}"
                        )
            except Exception as e:  # DuckDB constraint errors are untyped
                errors += 1
                logger.error(
                    f"categorize_items failed for transaction {txn_id!r}: "
                    f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
                )
                error_details.append({
                    "transaction_id": txn_id,
                    "reason": "Failed to apply category — check logs for details.",
                })

        # Best-effort override check: deactivates auto-rules whose categories
        # have been corrected past the configured threshold. Runs once per
        # batch so cost is independent of batch size.
        if applied:
            try:
                auto_rule_svc.check_overrides()
            except Exception as e:  # override check is best-effort
                logger.debug(
                    f"auto-rule override check failed: {type(e).__name__} "
                    f"at {exception_origin(e.__cause__ or e)}"
                )

        CATEGORIZE_ITEMS_TOTAL.labels(outcome="applied").inc(applied)
        CATEGORIZE_ITEMS_TOTAL.labels(outcome="skipped").inc(skipped)
        CATEGORIZE_ITEMS_TOTAL.labels(outcome="error").inc(errors)
        return CategorizationResult(
            applied=applied,
            skipped=skipped,
            errors=errors,
            error_details=error_details,
            merchants_created=merchants_created,
        )

    def _build_merchant_resolver(
        self,
    ) -> tuple[
        MerchantResolver | None,
        dict[tuple[str, str], str],
        set[tuple[str, str, str]],
        set[tuple[str, str]],
    ]:
        """Construct the rung-0 MerchantResolver and load its caches once.

        Loads the accepted bindings cache (rung 1 adopt), the rejected decisions
        set (rung 2/3 guard), and the pending decisions set (rung 2/4 guard) so
        the resolver skips auto-binding or minting for entities currently under
        user review (spec "magic stays visible" — mirrors the guard in harvest()).

        Best-effort: if the merchant-link tables are missing (pre-migration DB),
        returns ``(None, {}, set(), set())`` so categorization degrades to name
        matching only. Lazy import keeps the module dependency one-way —
        MerchantResolver imports back into this package's applier, so a
        top-level import cycles.
        """
        from moneybin.services.merchant_resolver import (
            MerchantResolver,
        )

        try:
            resolver = MerchantResolver(self._db, actor="system")
            bindings = resolver.load_bindings()
            rejected = resolver.load_rejected()
            pending = resolver.load_pending()
        except Exception as e:  # best-effort; degrades to no entity resolution
            logger.warning(
                f"Could not initialize merchant resolver: {type(e).__name__} "
                f"at {exception_origin(e.__cause__ or e)}"
            )
            return None, {}, set(), set()
        return resolver, bindings, rejected, pending

    @staticmethod
    def _resolve_entity_merchant(
        resolver: MerchantResolver | None,
        bindings: dict[tuple[str, str], str],
        applier: MatchApplier,
        *,
        rejected: set[tuple[str, str, str]],
        pending: set[tuple[str, str]],
        merchant_entity_id: str | None,
        source_type: str | None,
        provider_merchant_name: str | None,
        name_match: dict[str, Any] | None,
        current_merchant_id: str | None,
    ) -> tuple[str | None, bool]:
        """Run rung-0 entity resolution; return ``(merchant_id, created)``.

        Returns ``(current_merchant_id, False)`` when the resolver is absent or
        produces no id (no entity id, empty source_type, or degraded). On an
        adopt/auto-bind/mint outcome, records the entity-id match metric and
        returns the resolved id. ``created`` is ``True`` only for a rung-4 mint
        (``MerchantResolution.created``); adopt/auto-bind/proposed are ``False``.
        """
        if resolver is None or not merchant_entity_id or not source_type:
            return current_merchant_id, False
        try:
            res = resolver.resolve(
                merchant_entity_id=merchant_entity_id,
                source_type=source_type,
                provider_merchant_name=provider_merchant_name,
                name_match=name_match,
                bindings=bindings,
                rejected=rejected,
                pending=pending,
                applier=applier,
            )
        except Exception as e:  # entity resolution is best-effort
            logger.debug(
                f"merchant entity resolution failed: {type(e).__name__} "
                f"at {exception_origin(e.__cause__ or e)}"
            )
            return current_merchant_id, False
        if res.merchant_id is None:
            return current_merchant_id, False
        # Spec-mandated ladder-outcome counter (one per resolved transaction).
        MERCHANT_RESOLUTION_OUTCOME_TOTAL.labels(outcome=res.outcome).inc()
        if res.outcome in ("adopted", "auto_bound", "minted"):
            CATEGORIZE_MATCH_OUTCOME_TOTAL.labels(
                outcome="entity_id", shape="both"
            ).inc()
        return res.merchant_id, res.created

    def apply_rules(
        self, *, uncategorized: list[UncategorizedRow] | None = None
    ) -> set[str]:
        """Apply active categorization rules to uncategorized transactions.

        Runs before merchant mapping in :meth:`categorize_pending` so that
        explicit rules take priority. Rules are evaluated in priority order
        (lower number = higher priority); the first matching rule wins. Rules
        can filter by merchant pattern, amount range, and account ID.

        Provenance: when the matched rule was created by the auto-rule
        pipeline (``created_by='auto_rule'``), the resulting categorization
        is written with ``categorized_by='auto_rule'`` so downstream stats
        can identify auto-rule-driven assignments without joining through
        ``rule_id``. All other rules write ``categorized_by='rule'``.

        ``uncategorized`` lets :meth:`categorize_pending` share a single scan
        with :meth:`apply_merchant_categories`. Rows come from
        :meth:`CategorizationMatcher.fetch_uncategorized_rows`; this method uses
        only ``transaction_id``, ``description``, ``amount``, ``account_id``,
        and ``memo`` and ignores the trailing entity-resolution fields. When
        omitted, the rows are fetched.

        Returns:
            Set of ``transaction_id``s that landed a successful write. Count
            via ``len(...)``. :meth:`categorize_pending` passes the set to
            :meth:`apply_merchant_categories` as ``skip_txn_ids`` so the
            merchant pass doesn't overwrite rule writes at the same priority.
        """
        rules = self._matcher.fetch_active_rules()
        if not rules:
            return set()

        if uncategorized is None:
            rows = self._matcher.fetch_uncategorized_rows()
            if rows is None:
                return set()
            uncategorized = rows

        if not uncategorized:
            return set()

        categorizations: list[dict[str, object]] = []
        for row in uncategorized:
            match = CategorizationMatcher.match_first_rule(
                rules,
                str(row.description) if row.description else "",
                float(row.amount) if row.amount is not None else None,
                str(row.account_id) if row.account_id is not None else None,
                str(row.memo) if row.memo else None,
            )
            if match is None:
                continue
            rule_id, category, subcategory, created_by = match
            categorized_by: CategorizedBy = (
                "auto_rule" if created_by == "auto_rule" else "rule"
            )
            categorizations.append({
                "transaction_id": row.transaction_id,
                "category": category,
                "subcategory": subcategory,
                "categorized_by": categorized_by,
                "merchant_id": None,
                "rule_id": rule_id,
                "confidence": 1.0,
                "source_type": "internal",
            })

        applied = self._applier.write_categorizations(categorizations)

        if applied:
            _engine_counts_logger.info(
                f"Rule engine categorized {len(applied)} transactions"
            )
        return applied

    def apply_merchant_categories(
        self,
        *,
        uncategorized: list[UncategorizedRow] | None = None,
        skip_txn_ids: set[str] | None = None,
    ) -> int:
        """Apply merchant-based categories to uncategorized transactions.

        Fetches all merchants once, then matches each uncategorized transaction
        in Python — avoids a per-transaction DB query. An empty merchant catalog
        (``[]``) still runs entity resolution so rung-4 minting fires for novel
        provider entity ids before any merchant is authored; only a ``None``
        return from ``fetch_merchants`` (catalog table absent) exits early.

        ``uncategorized`` lets :meth:`categorize_pending` share a single scan
        across :meth:`apply_rules` and this method. Rows come from
        :meth:`CategorizationMatcher.fetch_uncategorized_rows`: uses
        ``description`` and ``memo`` for name matching plus ``merchant_entity_id``,
        ``merchant_name``, and ``merchant_entity_source_type`` for rung-0 entity
        resolution. ``amount``, ``account_id``, and the merge-winner
        ``source_type`` are ignored here — the resolver keys on
        ``merchant_entity_source_type`` (the member that issued the entity id).
        When omitted, the rows are fetched.

        ``skip_txn_ids`` filters rows by transaction_id. :meth:`categorize_pending`
        passes the rule pass's applied set; without that filter the merchant
        write would overwrite the rule write at the same ``'rule'`` priority
        under the ``<=`` precedence guard.

        Entity resolution runs unconditionally for every row — an entity-bound
        transaction (spec Decision 3 rung-1) adopts its bound merchant even
        when the description text matches no merchant pattern. When the resolver
        returns a ``merchant_id`` with no name match, the category is sourced
        from that merchant's catalog default. Rung-4 minting can fire for a
        novel entity id with no existing binding and no name match; subsequent
        re-runs hit rung 1 (idempotent binding cache), so re-runs adopt rather
        than re-mint.

        Returns:
            Number of transactions categorized.
        """
        merchants = self._matcher.fetch_merchants()
        if merchants is None:
            return 0  # merchant catalog table absent — nothing to do
        # An EMPTY catalog ([]) still proceeds: entity resolution (rung-4) can mint
        # the first merchant from a provider entity id even before any merchant is
        # authored. An empty list is valid input for match_merchants (returns None).

        if uncategorized is None:
            rows = self._matcher.fetch_uncategorized_rows()
            if rows is None:
                return 0
            uncategorized = rows

        if not uncategorized:
            return 0

        # Rung-0 (M1T): consult the entity resolver before the merchant_id is
        # written so an existing entity binding wins / auto-binds. Built once
        # for the sweep; degrades to (None, {}, set(), set()) when the link
        # tables are absent.
        resolver, bindings, rejected, pending = self._build_merchant_resolver()

        # Category lookup for the entity-adoption path (no name match): when the
        # resolver returns a merchant_id without a name-matched category, read the
        # merchant's default category from this map. Built once from the
        # already-fetched merchant list — no additional query.
        merchant_cat: dict[str, tuple[str | None, str | None]] = {
            m.merchant_id: (m.category, m.subcategory) for m in merchants
        }

        categorizations: list[dict[str, object]] = []
        for row in uncategorized:
            txn_id = row.transaction_id
            # Spec Decision 3 rung 2: match the provider merchant_name too, not just
            # description/memo — otherwise a clean merchant_name with a blank/noisy
            # description mints a duplicate (rung 4) instead of auto-binding (rung 2).
            merchant = match_merchant_with_name(
                merchants,
                description=str(row.description)
                if row.description is not None
                else None,
                memo=str(row.memo) if row.memo is not None else None,
                merchant_name=str(row.merchant_name)
                if row.merchant_name is not None
                else None,
            )
            # INVARIANT: the entity mint/bind is a Plaid-asserted identity fact,
            # committed regardless of whether THIS row's categorization write
            # lands (spec Decision 7) — resolved for EVERY row, BEFORE the skip
            # guard below. Unlike the exemplar accumulator (which LEARNS from a
            # write and so gates on outcome.written), identity is
            # precedence-independent. Guarded by
            # test_novel_entity_mints_merchant_even_when_write_precedence_skipped.
            # apply_merchant_categories returns a categorized-row count, not a
            # merchants_created tally; a rung-4 mint here is still observable via
            # the MERCHANT_RESOLUTION_OUTCOME_TOTAL{outcome="minted"} counter.
            merchant_id, _entity_created = self._resolve_entity_merchant(
                resolver,
                bindings,
                self._applier,
                rejected=rejected,
                pending=pending,
                merchant_entity_id=str(row.merchant_entity_id)
                if row.merchant_entity_id is not None
                else None,
                source_type=str(row.merchant_entity_source_type)
                if row.merchant_entity_source_type is not None
                else None,
                provider_merchant_name=str(row.merchant_name)
                if row.merchant_name is not None
                else None,
                name_match=merchant,
                current_merchant_id=merchant["merchant_id"] if merchant else None,
            )
            # Skip the categorization WRITE for rows a higher-priority rule already
            # categorized — the entity binding above already committed.
            if skip_txn_ids is not None and txn_id in skip_txn_ids:
                continue
            # Merchant matches are a machine-applied engine write, stamped with the
            # 'rule' method (priority 2) like the rule engine — NOT the merchant's
            # authoring provenance. Stamping provenance ('ai'/'user') would leak
            # machine writes into the auto-rule override-detection query (which
            # counts 'user'/'ai' as human corrections) and misreport the method.
            categorized_by: CategorizedBy = "rule"
            # Choose the category to write.
            # Rung-1 "skip name matching": the adopted/bound merchant's own
            # category wins over a disagreeing name match — the entity binding
            # is the identity source of truth.  Fall back to the name match's
            # category only when the resolved merchant has no default category
            # (e.g. a Plaid-minted merchant) or no entity resolution occurred.
            category: str | None = None
            subcategory: str | None = None
            if merchant_id is not None:
                # Rung-1 "skip name matching": the adopted/bound merchant's own category wins
                # over a disagreeing name match — the entity binding is the identity source of truth.
                cat, subcat = merchant_cat.get(merchant_id, (None, None))
                if cat is not None:
                    category, subcategory = cat, subcat
            if category is None and merchant and merchant.get("category"):
                # Resolved merchant has no default category (fresh plaid mint) or no entity
                # resolution occurred → fall back to the name match's category.
                category, subcategory = (
                    str(merchant["category"]),
                    merchant["subcategory"],
                )
            # app.transaction_categories.category is NOT NULL — skip the write
            # when category is None (identity captured by binding; category
            # deferred to rules / LLM / Tier-2b).
            if category is None:
                continue
            categorizations.append({
                "transaction_id": txn_id,
                "category": category,
                "subcategory": subcategory,
                "categorized_by": categorized_by,
                "merchant_id": merchant_id,
                "rule_id": None,
                "confidence": 1.0,
                "source_type": "internal",
            })

        categorized_count = len(self._applier.write_categorizations(categorizations))

        if categorized_count:
            _engine_counts_logger.info(
                f"Merchant matching categorized {categorized_count} transactions"
            )
        # Refresh the review-queue gauge once per batch, not once per proposal
        # (moved off MerchantResolver._propose's per-call site). Cheap even
        # when nothing changed — a single COUNT(*) that degrades to 0 when the
        # decisions table is absent.
        if resolver is not None:
            # deferred: module-scope import would cycle
            from moneybin.services.merchant_resolver import (
                refresh_merchant_link_pending_gauge,
            )

            refresh_merchant_link_pending_gauge(self._db)
        return categorized_count

    def apply_plaid_categories(self) -> int:
        """Assign categories from Plaid's Personal Finance Category via the bridge.

        Reverse-looks-up each still-uncategorized Plaid transaction's PFC codes
        against core.bridge_category_source_map — the two-tier, deterministic
        provider-code mapping (docs/specs/category-source-map.md). A transaction
        carries both a detailed code (category_detailed) and a primary code
        (plaid_category); either may resolve in the bridge, so the QUALIFY
        picks exactly one row per transaction, detailed preferred, primary
        fallback — except that an ignored detailed code (a user row with no
        category) ends the lookup: the transaction is not categorized through
        its primary code. Gated at >= MEDIUM confidence. Writes
        categorized_by='provider_native', source_type='plaid' at priority 6 —
        below every deliberate signal, above ai. Runs last of the deterministic
        categorizers so it only touches the long tail.

        Reads from prep.int_transactions__merged (the gold-keyed layer), NOT
        prep.stg_plaid__transactions (the pre-merge, native-Plaid-id layer).
        app.transaction_categories — and every join onto it, including
        core.fct_transactions's own categorization join — is keyed by the
        gold transaction_id that int_transactions__matched mints; reading the
        native id here would write categorizations that never join back to
        the fact table (see tests/moneybin/test_categorize_plaid_e2e.py).

        Degrades to a no-op when prep.int_transactions__merged isn't
        materialized yet (no Plaid data ever loaded, or ``transform apply``
        hasn't run) — mirrors the ``duckdb.CatalogException`` guard on
        :meth:`CategorizationMatcher.fetch_merchants` /
        :meth:`CategorizationMatcher.fetch_active_rules`. Required now that
        :meth:`categorize_pending` calls this unconditionally on every run.
        Also catches ``duckdb.BinderException`` — a DB whose
        ``int_transactions__merged`` predates this PFC carry-through (schema
        drift on an un-retransformed DB, or a test's narrower physical stub)
        has the view/table but not the three PFC columns; mirrors the same
        two-exception fallback in
        :meth:`CategorizationMatcher.fetch_uncategorized_rows`.

        Returns:
            Number of transactions categorized.
        """
        rows = self._plaid_bridge_candidates("uncategorized")
        return self._write_plaid_rows(rows, trigger="sweep")

    def improve_ai_categories(self) -> int:
        """Re-categorize AI-guessed rows to confident Plaid provider_native.

        Opt-in upgrade pass: reverse-looks-up every ``categorized_by='ai'``
        row against the bridge, same >=MEDIUM confidence gate as
        :meth:`apply_plaid_categories`. The write-time precedence guard
        permits ``provider_native``(6) to overwrite ``ai``(7) and blocks
        every other source (<=6), so only ai rows ever change here.

        Returns:
            Number of transactions upgraded.
        """
        rows = self._plaid_bridge_candidates("ai")
        count = self._write_plaid_rows(rows, trigger="backfill")
        if count:
            logger.info(f"improve-ai upgraded {count} transactions to provider_native")
        return count

    def _plaid_bridge_candidates(
        self, selector: Literal["uncategorized", "ai"]
    ) -> list[tuple[str, str, str | None, str | None, str | None]]:
        """Bridge reverse-lookup rows: (transaction_id, category, subcategory, confidence_level, merchant_id).

        Reverse-looks-up Plaid transactions in prep.int_transactions__merged
        against core.bridge_category_source_map, filtered by the predicate
        ``selector`` maps to — a static, code-constant predicate on the
        LEFT-JOINed transaction_categories alias `tc`. ``selector`` is never
        caller/user input; it is one of two fixed literals chosen by the
        two callers below.

        Carries ``tc.merchant_id`` alongside the category fields so
        :meth:`_write_plaid_rows` can preserve a merchant_id resolved during
        an existing row's prior categorization (``improve_ai_categories``'s
        upgrade path) instead of nulling it out on the guarded UPDATE. For
        the fill path (``selector="uncategorized"``), `tc` has no matching
        row, so ``tc.merchant_id`` is NULL — behavior unchanged.

        Degrades to an empty list when prep.int_transactions__merged isn't
        materialized yet, or predates the PFC carry-through — see
        :meth:`apply_plaid_categories` for the full rationale.

        The ranking prefers the row whose code is the transaction's detailed
        code, read from the data: ``code_level`` is a caller-supplied label
        that defaults to ``'detailed'``, so a mislabelled primary row would
        otherwise tie with the real detailed one.

        No fallback past an ignored code: an ignored bridge row
        (``category_id IS NULL``) stays in the ranking, so an ignored detailed
        code still outranks a mapped primary one, and only the winner is then
        tested for a category. Dropping ignored rows before the ranking would
        let the primary win by elimination — the silent fallback ignoring is
        meant to switch off.
        """
        tc_where = (
            "tc.transaction_id IS NULL"
            if selector == "uncategorized"
            else "tc.categorized_by = 'ai'"
        )
        try:
            return self._db.execute(
                f"""
                SELECT m.transaction_id, dc.category, dc.subcategory,
                    m.category_confidence, tc.merchant_id
                FROM {INT_TRANSACTIONS_MERGED.full_name} AS m
                JOIN {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS b
                    ON {plaid_bridge_match_predicate("m.category_detailed", "m.plaid_category")}
                LEFT JOIN {CATEGORIES.full_name} AS dc ON dc.category_id = b.category_id
                LEFT JOIN {TRANSACTION_CATEGORIES.full_name} AS tc
                    ON tc.transaction_id = m.transaction_id
                WHERE {tc_where}
                    AND (dc.category_id IS NOT NULL OR b.category_id IS NULL)
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY m.transaction_id
                    ORDER BY
                        COALESCE(b.source_category_code = m.category_detailed, FALSE) DESC,
                        (b.code_level = 'detailed') DESC,
                        b.source_subcategory_code
                ) = 1 AND b.category_id IS NOT NULL
                """  # TableRef constants + code-constant bridge predicate; no user input
            ).fetchall()
        except (duckdb.CatalogException, duckdb.BinderException):
            return []

    def _write_plaid_rows(
        self,
        rows: list[tuple[str, str, str | None, str | None, str | None]],
        *,
        trigger: Literal["sweep", "backfill"],
    ) -> int:
        """Apply the >=MEDIUM confidence gate + guarded provider_native write.

        ``trigger`` distinguishes the automatic sweep (``apply_plaid_categories``)
        from the explicit backfill (``improve_ai_categories``) on the shared
        counters below, so a dashboard can attribute volume to the pass that
        produced it.

        Returns the number of rows actually written (post-gate, post-priority
        guard).
        """
        categorizations: list[dict[str, object]] = []
        for txn_id, category, subcategory, level, merchant_id in rows:
            confidence = plaid_confidence_to_numeric(level)
            if confidence is None:
                # No usable confidence level (absent / UNKNOWN / unmapped) — a
                # data-quality signal, counted apart from a genuine low-confidence
                # rejection so a dashboard can't misread the two as one.
                CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
                    source_type="plaid", reason="unknown", trigger=trigger
                ).inc()
                continue
            if confidence < PLAID_MIN_CONFIDENCE:
                CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
                    source_type="plaid", reason="below_gate", trigger=trigger
                ).inc()
                continue
            categorizations.append({
                "transaction_id": txn_id,
                "category": category,
                "subcategory": subcategory,
                "categorized_by": "provider_native",
                "merchant_id": merchant_id,
                "rule_id": None,
                "confidence": confidence,
                "source_type": "plaid",
            })

        count = len(self._applier.write_categorizations(categorizations))
        for _ in range(count):
            CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
                source_type="plaid", trigger=trigger
            ).inc()

        if count:
            _engine_counts_logger.info(
                f"Plaid PFC categorization assigned {count} transactions"
            )
        return count

    def apply_source_category_map(self) -> int:
        """Assign categories from imported source text via the category-source bridge.

        Reverse-looks-up each still-uncategorized imported row's OWN
        ``category``/``subcategory`` text against
        core.bridge_category_source_map, keyed by that row's own
        ``(source_type, source_origin)`` (docs/specs/category-source-map.md's
        "Multi-aggregator and free-text boundary" — extended here: a single
        exporter's own category list, in one file format, is a closed
        vocabulary from that exporter's perspective).
        No confidence gate: unlike Plaid's ML-classifier confidence, a curated
        mapping row is a deterministic assertion — the same footing as a rule
        or merchant — so every match writes at ``confidence=1.0``. Writes
        ``categorized_by='provider_native'`` (priority 6) — below every
        deliberate signal, above ``ai``. Runs alongside
        :meth:`apply_plaid_categories` late in :meth:`categorize_pending`, so
        it only touches the long tail neither rule nor merchant matching
        covered.

        Degrades to a no-op when ``prep.int_transactions__matched`` isn't
        materialized yet, mirroring :meth:`apply_plaid_categories`'s
        ``duckdb.CatalogException``/``duckdb.BinderException`` guard.

        Returns:
            Number of transactions categorized.
        """
        rows = self._source_category_bridge_candidates()
        # Candidates come from prep.int_transactions__matched, the liveness
        # oracle itself, so every id is already the live one.
        categorizations: list[dict[str, object]] = [
            {
                "transaction_id": transaction_id,
                "category": category,
                "subcategory": subcategory,
                "categorized_by": "provider_native",
                "merchant_id": None,
                "rule_id": None,
                "confidence": 1.0,
                "source_type": source_type,
            }
            for transaction_id, category, subcategory, source_type in rows
        ]
        # Label per row's own source_type (tabular/manual/...), not a single
        # fixed value like Plaid's 'plaid' — this leg's candidates can mix
        # sources.
        source_type_by_id = {
            transaction_id: source_type
            for transaction_id, _category, _subcategory, source_type in rows
        }
        written_ids = self._applier.write_categorizations(categorizations)
        # Only a landed write counts: a row can lose the write-time precedence
        # guard when a higher-priority write arrives between the read above
        # and this write, and write_categorizations omits it from written_ids.
        for transaction_id in written_ids:
            CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
                source_type=source_type_by_id[transaction_id], trigger="sweep"
            ).inc()

        count = len(written_ids)
        if count:
            _engine_counts_logger.info(
                f"Source category map categorized {count} transactions"
            )
        return count

    def _source_category_bridge_candidates(
        self,
    ) -> list[tuple[str, str, str | None, str]]:
        """Bridge reverse-lookup rows: (transaction_id, category, subcategory, source_type).

        Reads ``prep.int_transactions__matched`` — the row-grain, pre-merge
        layer — rather than ``prep.int_transactions__merged`` (the layer
        :meth:`_plaid_bridge_candidates` reads): the merged layer resolves
        ONE winning ``category``/``subcategory`` per gold ``transaction_id``
        via source-priority ``ARG_MIN`` but drops which member contributed
        that value, so ``source_origin`` — the bridge's own key for this
        leg — is unavailable there. ``int_transactions__matched`` already
        carries the gold ``transaction_id`` alongside each source row's own
        ``(source_origin, category, subcategory)``, so no merge-model surgery
        is needed to get the row-grain pairing this bridge key requires.

        A merge group can still have more than one member with its own
        category text (e.g. two tabular imports of the same real-world
        transaction from different exporters); ``QUALIFY`` picks exactly one
        candidate per ``transaction_id``, preferring the higher-priority
        source (``app.seed_source_priority``, the same table
        ``prep.int_transactions__merged`` itself uses) and falling back to a
        deterministic tiebreak so the choice never depends on scan order.
        An ignored term (``category_id IS NULL``) has no category to join and
        yields no candidate; it abstains, so another member's mapped term can
        still categorize the transaction.

        Degrades to an empty list when ``prep.int_transactions__matched``
        isn't materialized yet — see :meth:`apply_source_category_map`.
        """
        try:
            return self._db.execute(
                f"""
                SELECT m.transaction_id, dc.category, dc.subcategory, m.source_type
                FROM {INT_TRANSACTIONS_MATCHED.full_name} AS m
                JOIN {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS b
                    ON {
                    source_category_bridge_match_predicate(
                        "m.source_type",
                        "m.source_origin",
                        "m.category",
                        "m.subcategory",
                    )
                }
                JOIN {CATEGORIES.full_name} AS dc ON dc.category_id = b.category_id
                LEFT JOIN {TRANSACTION_CATEGORIES.full_name} AS tc
                    ON tc.transaction_id = m.transaction_id
                LEFT JOIN {SEED_SOURCE_PRIORITY.full_name} AS sp
                    ON sp.source_type = m.source_type
                WHERE m.category IS NOT NULL
                    AND m.source_origin IS NOT NULL
                    AND tc.transaction_id IS NULL
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY m.transaction_id
                    ORDER BY COALESCE(sp.priority, 2147483647), m.source_transaction_id
                ) = 1
                """  # TableRef constants + code-constant bridge predicate; no user input
            ).fetchall()
        except (duckdb.CatalogException, duckdb.BinderException):
            return []

    def categorize_pending(
        self, *, include_provider_native: bool = True
    ) -> dict[str, int]:
        """Categorize all pending transactions.

        "Pending" is uncategorized OR claimed only by ``provider_native`` (Plaid
        PFC, or an imported category-source-map match) — see
        :meth:`CategorizationMatcher.fetch_uncategorized_rows`.

        Runs rules, then merchants, then the two provider_native passes
        (Plaid, then the imported category-source map) against pending
        transactions. Rules run first in priority order so explicit
        user-defined rules (which can filter by amount, account, and pattern)
        take precedence over generic merchant mappings. Merchant mappings
        apply only to transactions not matched by any rule. Because the scan
        includes ``provider_native`` rows, a rule or merchant authored after
        the provider-native categorization overrides it here — the
        write-time precedence guard permits rule/merchant (2) over
        provider_native (6), so the ladder holds across runs. The two
        provider_native passes run last: each re-reads still-uncategorized
        rows itself, so rule and merchant writes are already committed and
        excluded by the time either runs — they only fill the long tail
        neither pass covered.

        Idempotent: a second run on the same state writes nothing.

        Fetches uncategorized rows once and shares them with both
        :meth:`apply_rules` and :meth:`apply_merchant_categories`. The set of
        rule-written ``transaction_id``s is passed as ``skip_txn_ids`` to the
        merchant pass so it doesn't overwrite the rule writes at the same
        priority. An empty scan short-circuits ONLY the rules/merchant passes
        (there is nothing for either to match against) — it does NOT skip
        the provider_native passes. Those match on a provider code or an
        imported category string, not on description/memo text or a resolved
        merchant, so a transaction excluded from :meth:`CategorizationMatcher.
        fetch_uncategorized_rows` (blank description, blank memo, no
        merchant_entity_id) can still be categorizable by either. Running
        them unconditionally is cheap even when there is truly nothing
        pending: each pass's own ``WHERE tc.transaction_id IS NULL`` query
        simply returns no rows. Neither needs a skip set either — each
        pass's own query excludes any transaction already categorized, and
        the write-time precedence guard (`provider_native` priority 6)
        rejects overwriting any higher-authority row even on overlap.

        Args:
            include_provider_native: Run the two provider_native passes too.
                Defaults to True for every automatic-invocation caller (the
                post-commit snowball, the reapply flows, ``refresh_run``).
                ``CategorizationService.categorize_run``'s explicit
                ``methods=["rules", "merchants"]`` shared-scan fast path
                passes ``False`` — that surface's ``methods`` parameter is
                the caller's explicit engine selection
                (Literal["rules", "merchants"] — neither provider_native pass
                is a selectable value), so silently adding a third/fourth
                engine's writes would both violate the caller's request and
                go unreported in its per-method breakdown.

        Returns:
            Dict with counts: {'merchant': N, 'rule': N, 'plaid': N,
            'source_category_map': N, 'total': N}.
        """
        rows = self._matcher.fetch_uncategorized_rows()
        if rows:
            rule_applied = self.apply_rules(uncategorized=rows)
            merchant_count = self.apply_merchant_categories(
                uncategorized=rows, skip_txn_ids=rule_applied
            )
            rule_count = len(rule_applied)
        else:
            merchant_count = 0
            rule_count = 0

        plaid_count = self.apply_plaid_categories() if include_provider_native else 0
        source_category_map_count = (
            self.apply_source_category_map() if include_provider_native else 0
        )
        total = merchant_count + rule_count + plaid_count + source_category_map_count

        if total:
            logger.info(
                f"Categorized {total} pending transactions "
                f"({merchant_count} merchant, {rule_count} rule, "
                f"{plaid_count} plaid, {source_category_map_count} source_category_map)"
            )

        return {
            "merchant": merchant_count,
            "rule": rule_count,
            "plaid": plaid_count,
            "source_category_map": source_category_map_count,
            "total": total,
        }
