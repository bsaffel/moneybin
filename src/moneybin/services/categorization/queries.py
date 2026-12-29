"""Read-only queries for the categorization surface.

Reporting-shaped reads (taxonomy listings, rule and merchant catalogs,
uncategorized inventory, coverage stats) consumed by the CLI and MCP
surface. Distinct from ``matcher.py``'s read paths — those serve the
matching loop and return matcher-internal shapes; these return
presentation-ready dicts and typed payloads for the user-facing tools.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

import duckdb

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.payloads.categories import (
    CategoriesPayload,
    CategoryRow,
    MerchantRow,
    MerchantsPayload,
)
from moneybin.privacy.payloads.categorize import (
    CategorizationRuleSnapshot,
    CategorizeRulesPayload,
    CategorizeStatsPayload,
    RuleRow,
)
from moneybin.privacy.payloads.category_mappings import UnmappedSourceTermRow
from moneybin.repositories.categorization_decisions_repo import (
    PENDING_ATTEMPT_PREDICATE,
)
from moneybin.services.categorization._shared import (
    PROVIDER_SOURCE_TYPE,
    did_you_mean,
    plaid_bridge_match_predicate,
    source_category_bridge_match_predicate,
)
from moneybin.services.profile_settings_service import ProfileSettingsService
from moneybin.tables import (
    BRIDGE_CATEGORY_SOURCE_MAP,
    CATEGORIES,
    CATEGORIZATION_RULES,
    CATEGORY_SOURCE_MAP,
    DIM_ACCOUNTS,
    FCT_TRANSACTIONS,
    INT_TRANSACTIONS_MATCHED,
    MATCH_DECISIONS,
    MERCHANTS,
    STG_PLAID_TRANSACTIONS,
    TRANSACTION_CATEGORIES,
)
from moneybin.temporal import format_utc

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CategorizationCoverage:
    """How much of the work the review queue implies has been done.

    ``categorizable`` is the whole population; the other two partition it, so
    the three always reconcile. ``uncategorized`` is what ``moneybin review``
    will actually hand the user.
    """

    categorizable: int
    categorized: int
    uncategorized: int


@dataclass(slots=True)
class CategorizationStats:
    """Typed result for categorization statistics."""

    total: int
    categorized: int
    uncategorized: int
    percent_categorized: float
    by_source: dict[str, int]
    plaid_unmapped: int | None = None

    def to_payload(self) -> CategorizeStatsPayload:
        """Return a typed payload for the MCP/CLI envelope boundary."""
        return CategorizeStatsPayload(
            total_transactions=self.total,
            categorized=self.categorized,
            uncategorized=self.uncategorized,
            percent_categorized=self.percent_categorized,
            by_source=self.by_source,
            plaid_unmapped=self.plaid_unmapped,
        )


@dataclass(frozen=True, slots=True)
class SourceTermMappingRow:
    """One curated imported term: mapped to a category, or ignored.

    ``category``/``subcategory`` are the source's term text;
    ``mapped_category``/``mapped_subcategory`` name the MoneyBin category it
    maps to. ``category_id`` is ``None`` when the term is ignored.
    """

    source_type: str
    source_origin: str
    category: str
    subcategory: str | None
    category_id: str | None
    mapped_category: str | None
    mapped_subcategory: str | None
    updated_at: datetime


class CategorizationQueries:
    """Read-only reporting queries against the categorization tables."""

    def __init__(self, db: Database) -> None:
        """Bind the queries collaborator to a database connection."""
        self._db = db

    def _active_category_names(self) -> list[str]:
        """Distinct active MoneyBin category names, for ``did_you_mean`` suggestions."""
        try:
            rows = self._db.execute(
                f"""
                SELECT DISTINCT category
                FROM {CATEGORIES.full_name}
                WHERE is_active = true AND category IS NOT NULL
                """  # TableRef constant
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return sorted({str(row[0]) for row in rows})

    def list_unmapped_source_terms(
        self, *, namespace: str | None = None
    ) -> list[UnmappedSourceTermRow]:
        """Enumerate distinct imported vocabulary terms with no bridge mapping.

        Reads ``prep.int_transactions__matched`` — the row-grain, pre-merge
        layer that carries each source row's own ``source_origin`` +
        ``category``/``subcategory`` — mirroring
        ``CategorizationOrchestrator._source_category_bridge_candidates``'s
        choice of layer. A term is unmapped when no
        ``core.bridge_category_source_map`` row matches it, tested with the
        same shared predicate the apply path and ``plaid_unmapped`` use, so
        this enumeration can never disagree with what actually gets applied.

        ``category IS NULL`` or ``source_origin IS NULL`` rows are excluded,
        matching the apply path's own guards. ``''`` and ``NULL``
        subcategory collapse into one term via ``COALESCE(..., '')`` in the
        ``GROUP BY`` — the same sentinel the write side
        (``CategorySourceMapRepo.upsert``) and read side
        (``source_category_bridge_match_predicate``) already share, so a
        term enumerated here binds correctly when resolved.

        ``transaction_count`` counts only what the apply path would write:
        distinct gold transactions not yet categorized by any source and not
        already covered by another member's mapping. A transaction carrying
        two unmapped terms counts under each, since either mapping alone
        would resolve it. A term with nothing left to resolve is omitted.

        It joins ``transaction_id`` directly rather than resolving
        ``app.transaction_id_aliases``: ids are forwarded at re-key and never
        resolved on read (``matching/aliasing.py``), so this live view serves
        only current ids and every categorization already sits on one. The
        apply path resolves only because a write must land on a live id.

        ``namespace`` optionally filters to one ``source_origin``. Results
        are ordered by that count descending, then the term itself, so the
        biggest wins surface first — per the owner's ruling, curation
        answers ~17 term-questions, not ~879 row-questions.

        Degrades to an empty list when ``prep.int_transactions__matched``
        isn't materialized yet, mirroring
        ``_source_category_bridge_candidates``.
        """
        sql = f"""
            WITH mapped AS (
                SELECT DISTINCT m.transaction_id
                FROM {INT_TRANSACTIONS_MATCHED.full_name} AS m
                JOIN {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS b
                    ON {
            source_category_bridge_match_predicate(
                "m.source_type", "m.source_origin", "m.category", "m.subcategory"
            )
        }
                JOIN {CATEGORIES.full_name} AS dc ON dc.category_id = b.category_id
            )
            SELECT
                m.source_type,
                m.source_origin,
                m.category,
                COALESCE(m.subcategory, '') AS subcategory,
                COUNT(DISTINCT m.transaction_id) AS transaction_count
            FROM {INT_TRANSACTIONS_MATCHED.full_name} AS m
            LEFT JOIN {TRANSACTION_CATEGORIES.full_name} AS tc
                ON tc.transaction_id = m.transaction_id
            WHERE m.category IS NOT NULL
                AND m.source_origin IS NOT NULL
                AND tc.transaction_id IS NULL
                AND NOT EXISTS (
                    SELECT 1 FROM mapped WHERE mapped.transaction_id = m.transaction_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS b
                    WHERE {
            source_category_bridge_match_predicate(
                "m.source_type", "m.source_origin", "m.category", "m.subcategory"
            )
        }
                )
        """  # TableRef constants + code-constant bridge predicate; no user input
        params: list[object] = []
        if namespace is not None:
            sql += " AND m.source_origin = ?"
            params.append(namespace)
        sql += """
            GROUP BY m.source_type, m.source_origin, m.category,
                COALESCE(m.subcategory, '')
            ORDER BY transaction_count DESC, m.source_type, m.source_origin,
                m.category,
                COALESCE(m.subcategory, '')
        """
        try:
            rows = self._db.execute(sql, params).fetchall()
        except (duckdb.CatalogException, duckdb.BinderException):
            return []

        valid_categories = self._active_category_names()
        return [
            UnmappedSourceTermRow(
                source_type=str(source_type),
                source_origin=str(source_origin),
                category=str(category),
                subcategory=str(subcategory) if subcategory else None,
                transaction_count=int(transaction_count),
                suggestions=did_you_mean(str(category), valid_categories),
            )
            for source_type, source_origin, category, subcategory, transaction_count in rows
        ]

    def list_source_term_mappings(self) -> list[SourceTermMappingRow]:
        """List curated imported-term mappings, mapped and ignored.

        Reads ``app.category_source_map`` without its provider rows: those
        are not curated here. A mapped row carries its MoneyBin category from
        ``core.dim_categories``; an ignored one carries none. Ordered by the
        term itself.
        """
        rows = self._db.execute(
            f"""
            SELECT m.source_type, m.source_origin, m.source_category_code,
                m.source_subcategory_code, m.category_id, c.category,
                c.subcategory, m.updated_at
            FROM {CATEGORY_SOURCE_MAP.full_name} AS m
            LEFT JOIN {CATEGORIES.full_name} AS c ON c.category_id = m.category_id
            WHERE m.source_type <> ?
            ORDER BY m.source_type, m.source_origin, m.source_category_code,
                m.source_subcategory_code
            """,  # TableRef constants
            [PROVIDER_SOURCE_TYPE],
        ).fetchall()
        return [
            SourceTermMappingRow(
                source_type=str(row[0]),
                source_origin=str(row[1]),
                category=str(row[2]),
                subcategory=str(row[3]) if row[3] else None,
                category_id=str(row[4]) if row[4] is not None else None,
                mapped_category=str(row[5]) if row[5] is not None else None,
                mapped_subcategory=str(row[6]) if row[6] is not None else None,
                updated_at=row[7],
            )
            for row in rows
        ]

    def _fct_transactions_exists(self) -> bool:
        """Return True if core.fct_transactions is queryable.

        Used to distinguish pre-first-import state (no fact table yet) from
        schema drift (fact table present, `is_categorizable` column missing).
        """
        try:
            self._db.execute(
                f"SELECT 1 FROM {FCT_TRANSACTIONS.full_name} LIMIT 0"  # TableRef constant
            )
        except duckdb.CatalogException:
            return False
        except duckdb.BinderException:
            return True  # present but stale: its own inputs no longer bind
        return True

    def get_active_categories(self) -> list[dict[str, str | bool | None]]:
        """Get all active categories."""
        try:
            rows = self._db.execute(
                f"""
                SELECT category_id, category, subcategory, description,
                       class, is_default
                FROM {CATEGORIES.full_name}
                WHERE is_active = true
                ORDER BY category, subcategory
                """
            ).fetchall()
        except duckdb.CatalogException:
            return []

        return [
            {
                "category_id": r[0],
                "category": r[1],
                "subcategory": r[2],
                "description": r[3],
                "class": r[4],
                "is_default": r[5],
            }
            for r in rows
        ]

    def get_all_categories(self, *, include_inactive: bool) -> CategoriesPayload:
        """Get categories with consistent field shape including is_active.

        Active-only views can use ``get_active_categories()`` to omit
        ``is_active`` from each row; this method always includes it so the
        MCP tool surface is consumer-friendly when toggling the include flag.
        """
        where = "" if include_inactive else "WHERE is_active = true"
        try:
            rows = self._db.execute(
                f"""
                SELECT category_id, category, subcategory, description,
                       is_default, is_active
                FROM {CATEGORIES.full_name}
                {where}
                ORDER BY category, subcategory
                """  # constant clause, not user input
            ).fetchall()
        except duckdb.CatalogException:
            return CategoriesPayload(categories=[])

        return CategoriesPayload(
            categories=[
                CategoryRow(
                    category_id=r[0],
                    category=r[1],
                    subcategory=r[2],
                    description=r[3],
                    is_default=bool(r[4]) if r[4] is not None else None,
                    is_active=bool(r[5]) if r[5] is not None else None,
                )
                for r in rows
            ]
        )

    def list_rules(self) -> CategorizeRulesPayload:
        """List all categorization rules (active and inactive) ordered by priority."""
        try:
            rows = self._db.execute(
                f"""
                SELECT r.rule_id, r.name, r.merchant_pattern, r.match_type,
                       r.min_amount, r.max_amount, r.account_id,
                       dc.category, dc.subcategory, r.priority, r.is_active
                FROM {CATEGORIZATION_RULES.full_name} AS r
                LEFT JOIN {CATEGORIES.full_name} AS dc
                  ON dc.category_id = r.category_id
                ORDER BY r.priority ASC, r.created_at ASC, r.rule_id ASC
                """
            ).fetchall()
        except duckdb.CatalogException:
            return CategorizeRulesPayload(rules=[])

        return CategorizeRulesPayload(
            rules=[
                RuleRow(
                    rule_id=r[0],
                    name=r[1],
                    merchant_pattern=r[2],
                    match_type=r[3],
                    min_amount=float(r[4]) if r[4] is not None else None,
                    max_amount=float(r[5]) if r[5] is not None else None,
                    account_id=r[6],
                    category=r[7],
                    subcategory=r[8],
                    priority=int(r[9]) if r[9] is not None else None,
                    is_active=bool(r[10]) if r[10] is not None else None,
                )
                for r in rows
            ]
        )

    def list_rule_snapshots(self, *, active: bool) -> list[CategorizationRuleSnapshot]:
        """List exact current rule states with a stable final identity key."""
        try:
            rows = self._db.execute(
                f"""
                SELECT r.rule_id, r.name, r.merchant_pattern, r.match_type,
                       r.min_amount, r.max_amount, r.account_id,
                       dc.category, dc.subcategory, r.category_id, r.priority,
                       r.is_active, r.created_by, r.created_at, r.updated_at
                FROM {CATEGORIZATION_RULES.full_name} AS r
                LEFT JOIN {CATEGORIES.full_name} AS dc
                  ON dc.category_id = r.category_id
                WHERE r.is_active = ?
                ORDER BY r.priority ASC, r.created_at ASC, r.rule_id ASC
                """,  # TableRef + parameterized value
                [active],
            ).fetchall()
        except duckdb.CatalogException:
            return []

        return [
            CategorizationRuleSnapshot(
                rule_id=str(row[0]),
                name=row[1],
                merchant_pattern=row[2],
                match_type=row[3],
                min_amount=row[4],
                max_amount=row[5],
                account_id=row[6],
                category=row[7],
                subcategory=row[8],
                category_id=row[9],
                priority=int(row[10]) if row[10] is not None else None,
                is_active=bool(row[11]) if row[11] is not None else None,
                created_by=row[12],
                created_at=format_utc(row[13]) if row[13] is not None else None,
                updated_at=format_utc(row[14]) if row[14] is not None else None,
            )
            for row in rows
        ]

    def list_merchants(self) -> MerchantsPayload:
        """List all merchant name mappings ordered by canonical name."""
        try:
            rows = self._db.execute(
                f"""
                SELECT merchant_id, raw_pattern, match_type,
                       canonical_name, category, subcategory, category_id
                FROM {MERCHANTS.full_name}
                ORDER BY canonical_name
                """
            ).fetchall()
        except duckdb.CatalogException:
            return MerchantsPayload(merchants=[])

        return MerchantsPayload(
            merchants=[
                MerchantRow(
                    merchant_id=r[0],
                    raw_pattern=r[1],
                    match_type=r[2],
                    canonical_name=r[3],
                    category=r[4],
                    subcategory=r[5],
                    category_id=r[6],
                )
                for r in rows
            ]
        )

    def _uncategorized_queue(
        self,
        columns: str,
        *,
        min_amount: Decimal,
        account_id: str | None,
        pending_only: bool,
        transaction_id: str | None = None,
    ) -> tuple[str, list[object]]:
        """Select ``columns`` over the rows that need a category, unordered."""
        # LEFT JOIN: is_categorizable already requires a resolved account, so an
        # INNER JOIN would only add a second membership condition beside it.
        sql = f"""
            SELECT {columns}
            FROM (
                SELECT
                    t.transaction_id,
                    t.account_id,
                    a.account_name,
                    t.transaction_date AS txn_date,
                    t.amount,
                    t.currency_code,
                    t.description,
                    t.merchant_id,
                    t.merchant_name AS merchant_normalized,
                    CAST(?::DATE - t.transaction_date AS INT) AS age_days,
                    ABS(t.amount)
                        * CAST(?::DATE - t.transaction_date AS INT)
                        AS priority_score,
                    t.source_type,
                    NULL::TEXT AS source_id
                FROM {FCT_TRANSACTIONS.full_name} AS t
                LEFT JOIN {DIM_ACCOUNTS.full_name} AS a
                  ON t.account_id = a.account_id
                WHERE t.is_categorizable AND t.category IS NULL
            ) AS queue
            WHERE ABS(amount) >= ?
        """  # TableRef constants + fixed column list
        today = ProfileSettingsService(self._db).today()
        params: list[object] = [today, today, min_amount]
        if account_id is not None:
            sql += " AND account_id = ?"
            params.append(account_id)

        if transaction_id is not None:
            sql += " AND transaction_id = ?"
            params.append(transaction_id)
        if pending_only:
            sql += f" AND {PENDING_ATTEMPT_PREDICATE}"  # fixed internal SQL predicate
        return sql, params

    def _run_queue(
        self, sql: str, params: list[object]
    ) -> duckdb.DuckDBPyConnection | None:
        """Run a queue query; ``None`` when no transactions table exists yet."""
        try:
            return self._db.execute(sql, params)
        except (duckdb.CatalogException, duckdb.BinderException) as e:
            if not self._fct_transactions_exists():
                return None
            raise UserError(
                "The transactions view predates is_categorizable. The schema is "
                "out of date — run `refresh_run` (MCP) or `moneybin refresh` "
                "(CLI) to rebuild derived views.",
                code=error_codes.INFRA_SCHEMA_DRIFT,
                hint="refresh_run",
                details={
                    "missing_object": f"{FCT_TRANSACTIONS.full_name}.is_categorizable"
                },
            ) from e

    def count_uncategorized_transactions(
        self,
        *,
        min_amount: Decimal = Decimal("0"),
        account_id: str | None = None,
        pending_only: bool = False,
    ) -> int:
        """Count every row the same filters match in ``list_uncategorized_transactions``."""
        result = self._run_queue(
            *self._uncategorized_queue(
                "COUNT(*)",
                min_amount=min_amount,
                account_id=account_id,
                pending_only=pending_only,
            )
        )
        row = result.fetchone() if result is not None else None
        return int(row[0]) if row is not None else 0

    def list_uncategorized_transactions(
        self,
        *,
        limit: int | None,
        sort: Literal["date", "impact"] = "date",
        min_amount: Decimal = Decimal("0"),
        account_id: str | None = None,
        pending_only: bool = False,
        transaction_id: str | None = None,
    ) -> list[dict[str, Any]] | None:
        """List the transactions that need a category.

        A row needs one when ``core.fct_transactions.is_categorizable`` holds
        and its ``category`` is NULL. ``age_days`` and ``priority_score`` are
        computed here using the saved reporting calendar and serve only this sort.

        ``sort`` controls the ORDER BY:
        - ``"date"``   — ``txn_date DESC`` (most recent first, default)
        - ``"impact"`` — ``priority_score DESC`` (ABS(amount) * age_days, largest
          first) *within each currency*, the currencies then interleaved by rank
          so a capped queue offers work in every one

        Returns ``None`` only when the fact table doesn't exist yet
        (pre-first-import). When it exists but predates ``is_categorizable`` —
        upgraded code, unrefreshed database — raises
        ``UserError(code=error_codes.INFRA_SCHEMA_DRIFT)`` so callers surface a
        ``refresh_run`` remediation rather than misreporting "no data".
        """
        if sort not in {"date", "impact"}:
            raise ValueError(f"Unknown sort: {sort!r}; expected 'date' or 'impact'")

        columns = (
            "transaction_id, account_id, account_name, txn_date, amount, "
            "currency_code, description, merchant_id, merchant_normalized, "
            "age_days, priority_score, source_type, source_id"
        )
        sql, params = self._uncategorized_queue(
            columns,
            min_amount=min_amount,
            account_id=account_id,
            pending_only=pending_only,
            transaction_id=transaction_id,
        )

        if sort == "impact":
            # priority_score is ABS(amount) * age_days — a nominal magnitude,
            # meaningful only within one currency. Ranked across currencies
            # ahead of LIMIT, the highest-denomination unit takes every slot
            # and the other currencies' pending work is absent from the queue
            # rather than lower in it. Ranking within each currency and sorting
            # on that rank interleaves them (multi-currency.md Requirement 5).
            sql = f"""
                SELECT {columns}
                FROM (
                    SELECT {columns},
                           ROW_NUMBER() OVER (
                               PARTITION BY currency_code
                               ORDER BY priority_score DESC, transaction_id ASC
                           ) AS rank_in_currency
                    FROM ({sql})
                )
                ORDER BY rank_in_currency, currency_code
            """  # fixed column list over the query built above
        else:
            # txn_date is currency-agnostic, so a cap drops the oldest rows
            # across every currency alike rather than one currency's in full.
            # Interleaving here would only break the "most recent first"
            # contract the sort exists to provide.
            sql += " ORDER BY txn_date DESC, transaction_id ASC"

        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)

        result = self._run_queue(sql, params)
        if result is None:
            return None
        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()

        result_rows = [dict(zip(columns, row, strict=False)) for row in rows]
        pending_matches = (
            self._transactions_with_pending_matches([
                str(row["transaction_id"]) for row in result_rows
            ])
            if pending_only
            else self._transactions_with_pending_matches()
        )
        for row in result_rows:
            row["pending_transfer_match"] = row["transaction_id"] in pending_matches
        return result_rows

    def _transactions_with_pending_matches(
        self, transaction_ids: list[str] | None = None
    ) -> set[str]:
        """Return gold transaction_ids that have an unresolved match decision.

        ``app.match_decisions`` keys on ``(source_type, source_transaction_id)``,
        not the gold ``transaction_id`` the categorization queue reports, so this maps through
        ``prep.int_transactions__matched`` — the layer that assigns the gold id
        to each source member.

        Materialized as a set in ONE query, then applied in memory. Do NOT turn
        this into a correlated EXISTS against the categorization queue: correlating
        against the fct_transactions merge pipeline per row is what made
        system_doctor hang for >73s in production (F14).

        Joins on ``account_id`` in addition to ``(source_type,
        source_transaction_id)`` — the matched model's own header comment
        establishes that pair as node identity *scoped by account_id*
        (``source_transaction_id`` is only guaranteed unique within an
        account, per ``identifiers.md``); dropping the scope could join a
        pending match on one account's transaction to a different account's
        gold id that happens to share the same source id. The "b" leg scopes
        on ``COALESCE(account_id_b, account_id)`` — ``account_id_b`` is NULL
        for same-account dedup matches and populated only for cross-account
        transfers (``app_match_decisions.sql``), so a bare ``account_id``
        would mis-scope every transfer's second leg.

        Both legs filter ``d.match_type = 'transfer'`` — ``app.match_decisions``
        stores dedup *and* transfer proposals in the same table
        (``match_type`` CHECK), and this result only feeds the
        ``pending_transfer_match`` flag. Without the filter, a pending dedup
        decision would falsely flag its transactions as an unresolved
        transfer.
        """
        if transaction_ids is not None and not transaction_ids:
            return set()
        scope_clause = ""
        params: list[str] | None = None
        if transaction_ids is not None:
            placeholders = ", ".join("?" for _ in transaction_ids)
            scope_clause = f"AND m.transaction_id IN ({placeholders})"
            params = transaction_ids * 2
        try:
            rows = self._db.execute(
                f"""
                SELECT DISTINCT m.transaction_id
                FROM {INT_TRANSACTIONS_MATCHED.full_name} AS m
                JOIN {MATCH_DECISIONS.full_name} AS d
                  ON  d.source_type_a = m.source_type
                  AND d.source_transaction_id_a = m.source_transaction_id
                  AND d.account_id = m.account_id
                WHERE d.match_status = 'pending' AND d.reversed_at IS NULL
                  AND d.match_type = 'transfer'
                  {scope_clause}

                UNION

                SELECT DISTINCT m.transaction_id
                FROM {INT_TRANSACTIONS_MATCHED.full_name} AS m
                JOIN {MATCH_DECISIONS.full_name} AS d
                  ON  d.source_type_b = m.source_type
                  AND d.source_transaction_id_b = m.source_transaction_id
                  AND COALESCE(d.account_id_b, d.account_id) = m.account_id
                WHERE d.match_status = 'pending' AND d.reversed_at IS NULL
                  AND d.match_type = 'transfer'
                  {scope_clause}
                """,  # TableRefs + placeholder count only; selected IDs parameterized
                params,
            ).fetchall()
        except (duckdb.CatalogException, duckdb.BinderException):
            # CatalogException: pre-matching (no matches run yet) or
            # pre-migration — the table doesn't exist yet. BinderException:
            # the table exists but predates a column this query selects
            # (post-upgrade, pre-re-transform) — same schema-drift window
            # documented in fetch_uncategorized_rows() above and
            # categorization_stats()'s plaid_unmapped block. Either way,
            # nothing can be flagged yet — degrade to empty rather than
            # crashing the whole pending queue.
            return set()
        return {str(r[0]) for r in rows}

    def count_pending_review(self) -> int:
        """Count current eligible attempts without hydrating the queue."""
        try:
            row = self._db.execute(
                f"""
                SELECT COUNT(*) FROM {FCT_TRANSACTIONS.full_name} AS queue
                WHERE queue.is_categorizable AND queue.category IS NULL
                  AND {PENDING_ATTEMPT_PREDICATE}
                """,  # TableRef and fixed internal eligibility predicate
            ).fetchone()
        except (duckdb.CatalogException, duckdb.BinderException) as exc:
            if not self._fct_transactions_exists():
                return 0
            # An empty fact table proves zero work before its new column is built.
            if (
                self._db.execute(
                    f"SELECT 1 FROM {FCT_TRANSACTIONS.full_name} LIMIT 1"  # TableRef constant
                ).fetchone()
                is None
            ):
                return 0
            raise UserError(
                "Categorization review state is missing or out of date; run moneybin refresh.",
                code=error_codes.INFRA_SCHEMA_DRIFT,
                hint="refresh_run",
                details={
                    "missing_object": f"{FCT_TRANSACTIONS.full_name}.is_categorizable"
                },
            ) from exc
        return int(row[0]) if row else 0

    def count_uncategorized(self) -> int:
        """Return how many transactions need a category.

        The same filter as :meth:`list_uncategorized_transactions`: the count
        and the listing sit side by side on the review surface, so they must
        never show two different Ns.
        """
        try:
            row = self._db.execute(
                f"""
                SELECT COUNT(*) FROM {FCT_TRANSACTIONS.full_name}
                WHERE is_categorizable AND category IS NULL
                """  # TableRef constant, no user input interpolated
            ).fetchone()
            return int(row[0]) if row else 0
        except Exception:  # the fact or its column is absent before first refresh
            return 0

    def coverage(self) -> CategorizationCoverage:
        """Count what needs categorizing, and how much of it already is.

        Scoped to ``is_categorizable`` — a coverage figure over rows nobody is
        ever asked to categorize describes no work. Only a MoneyBin
        categorization fills ``category``; text a source file supplied counts
        once a mapping in ``app.category_source_map`` has translated it.

        Raises:
            duckdb.CatalogException: the core layer is not built yet.
            duckdb.BinderException: the fact predates ``is_categorizable``
                (upgraded, not yet refreshed). Callers decide whether either
                means "nothing to report" or "cannot check".
        """
        row = self._db.execute(
            f"""
            SELECT
                COUNT(*) AS categorizable,
                COUNT(*) FILTER (WHERE category IS NULL) AS uncategorized
            FROM {FCT_TRANSACTIONS.full_name}
            WHERE is_categorizable
            """  # TableRef constant, no user input interpolated
        ).fetchone()
        categorizable = int(row[0]) if row else 0
        uncategorized = int(row[1]) if row else 0
        return CategorizationCoverage(
            categorizable=categorizable,
            categorized=categorizable - uncategorized,
            uncategorized=uncategorized,
        )

    def categorization_stats(self) -> dict[str, int | float]:
        """Get summary statistics about categorization coverage.

        Returns:
            Dict with total, categorized, uncategorized counts and
            breakdown by categorized_by source. All of them describe the
            population that needs categorizing, not the whole ledger — see
            :meth:`coverage`.
        """
        try:
            counts = self.coverage()
        except (duckdb.CatalogException, duckdb.BinderException):
            return {
                "total": 0,
                "categorized": 0,
                "uncategorized": 0,
                "pct_categorized": 0,
            }

        total = counts.categorizable
        pct = round((counts.categorized / total * 100), 1) if total > 0 else 0.0

        stats: dict[str, int | float] = {
            "total": total,
            "categorized": counts.categorized,
            "uncategorized": counts.uncategorized,
            "pct_categorized": pct,
        }

        # Breakdown by source, over the same population as the three counts
        # above so the buckets still sum to `categorized` — the CLI prints them
        # directly beneath it, and parts that don't reach the whole are the
        # defect this population change exists to fix. A categorization
        # orphaned from its transaction therefore stops counting as coverage
        # (doctor keeps a separate invariant for those). Every categorized row
        # has an app.transaction_categories row, since core.fct_transactions
        # takes `category` from nowhere else, so the inner join drops nothing.
        #
        # `categorized_by='rule'` is written by BOTH the rule engine and
        # apply_merchant_categories — the latter deliberately stamps the 'rule'
        # method rather than the merchant's authoring provenance, so machine
        # writes don't leak into the auto-rule override-detection query (which
        # counts 'user'/'ai' as human corrections). Correct storage, but it made
        # a lone `by_rule: 298` unreconcilable with an empty rules[] list. Split
        # them for reporting using columns already on the row — the persisted
        # value is untouched.
        try:
            source_rows = self._db.execute(
                f"""
                WITH categorizable AS (
                  SELECT transaction_id, category
                  FROM {FCT_TRANSACTIONS.full_name}
                  WHERE is_categorizable
                )
                SELECT
                  CASE
                    WHEN c.categorized_by = 'rule' AND c.rule_id IS NULL
                         AND c.merchant_id IS NOT NULL
                    THEN 'merchant_map'
                    ELSE c.categorized_by
                  END AS source,
                  COUNT(*) AS cnt
                FROM categorizable AS t
                INNER JOIN {TRANSACTION_CATEGORIES.full_name} AS c
                  ON t.transaction_id = c.transaction_id
                WHERE t.category IS NOT NULL
                GROUP BY 1
                ORDER BY cnt DESC
                """  # TableRef constants
            ).fetchall()
            for source, count in source_rows:
                stats[f"by_{source}"] = count
        except (duckdb.CatalogException, duckdb.BinderException):
            pass

        # Plaid coverage gap (Tier-2b observability): count Plaid transactions
        # carrying a PFC code with no bridge mapping — the long-tail codes the
        # two-tier bridge doesn't cover.
        #
        # Deliberately NOT scoped to is_categorizable like everything
        # above it. This measures the bridge, not the user's backlog, and a
        # code's coverage does not depend on the transaction sitting on an
        # archived account or being half of a transfer — narrowing it would
        # under-report the gap and answer a question nobody asked. It can
        # therefore exceed `total`, which is why both payload docstrings carve
        # it out of their reconciliation claim rather than restating it. Reads prep.stg_plaid__transactions (one
        # row per Plaid transaction) — the natural grain for a per-transaction
        # coverage count, and a light view over the raw.plaid table rather than
        # the heavy multi-source int_transactions__merged pipeline (a stats call
        # already pays one merged execution via the total count above; keeping
        # this off merged avoids a second full pipeline pass per call). Omits the
        # key (mirrors the by_source block above) rather than reporting 0 when the
        # Plaid staging layer isn't present, so a non-Plaid database can't be
        # misread as "fully mapped." Also catches BinderException — a DB whose
        # stg_plaid__transactions predates the PFC columns (schema drift on an
        # un-retransformed DB) has the view but not category_detailed/
        # plaid_category yet.
        try:
            unmapped_result = self._db.execute(
                f"""
                SELECT COUNT(*)
                FROM {STG_PLAID_TRANSACTIONS.full_name} AS s
                WHERE (s.category_detailed IS NOT NULL OR s.plaid_category IS NOT NULL)
                  AND NOT EXISTS (
                      SELECT 1 FROM {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS b
                      WHERE {plaid_bridge_match_predicate("s.category_detailed", "s.plaid_category")}
                  )
                """  # TableRef constants + code-constant bridge predicate; no user input
            ).fetchone()
            if unmapped_result is not None:
                stats["plaid_unmapped"] = unmapped_result[0]
        except (duckdb.CatalogException, duckdb.BinderException):
            pass

        return stats

    def stats(self) -> CategorizationStats:
        """Get categorization stats as a typed result.

        Wrapper around :meth:`categorization_stats` that returns a typed object.
        """
        raw = self.categorization_stats()
        by_source = {
            k.removeprefix("by_"): v
            for k, v in raw.items()
            if k.startswith("by_") and isinstance(v, int)
        }
        plaid_unmapped = raw.get("plaid_unmapped")
        return CategorizationStats(
            total=int(raw["total"]),
            categorized=int(raw["categorized"]),
            uncategorized=int(raw["uncategorized"]),
            percent_categorized=float(raw["pct_categorized"]),
            by_source=by_source,
            plaid_unmapped=int(plaid_unmapped) if plaid_unmapped is not None else None,
        )
