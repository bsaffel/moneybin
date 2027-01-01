"""LLM-assist bridge: redacted projection of uncategorized transactions.

Read-only against ``core.fct_transactions`` and ``app.transaction_categories``.
The :class:`RedactedTransaction` dataclass type-enforces the privacy contract
(no full amount, no date, no account ID); see
``docs/specs/categorization-cold-start.md`` §"Solver 3: LLM-assist" for the
end-to-end workflow.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Literal

import duckdb

from moneybin.config import get_settings
from moneybin.database import Database
from moneybin.privacy.payloads.categorize import RedactedTransaction
from moneybin.services._text import redact_for_llm
from moneybin.tables import FCT_TRANSACTIONS, TRANSACTION_CATEGORIES

logger = logging.getLogger(__name__)

# How sources type a transfer: OFX <TRNTYPE>, and the usual CSV "Type" value.
_TRANSFER_TYPES = frozenset({"XFER", "TRANSFER"})


def _amount_sign_label(amount: float | None) -> Literal["+", "-", "0"]:
    """Map a raw amount to the LLM-facing sign signal.

    ``"0"`` covers both ``NULL`` (defective import) and zero amount (balance
    adjustments, voided rows). Mapping both to ``"+"`` biases the LLM toward
    income-side categories on rows that are neither income nor expense.
    """
    if amount is None or amount == 0:
        return "0"
    return "-" if amount < 0 else "+"


class AssistBridge:
    """Shapes uncategorized transactions into LLM-safe ``RedactedTransaction``s.

    Self-contained: does not call the matcher or applier collaborators. The
    facade owns construction; callers reach it as ``service.assist``. The redaction contract is owned by :class:`RedactedTransaction`.
    """

    def __init__(self, db: Database) -> None:
        """Bind the bridge to a database connection."""
        self._db = db

    @staticmethod
    def _batch_filters(
        account_filter: list[str] | None,
        date_from: date | None,
        date_to: date | None,
    ) -> tuple[str, list[object]]:
        """Return the predicate ``categorize_assist`` and its count share."""
        where_clauses = ["tc.transaction_id IS NULL"]
        params: list[object] = []
        if account_filter:
            where_clauses.append(
                f"t.account_id IN ({','.join('?' * len(account_filter))})"
            )
            params.extend(account_filter)
        if date_from is not None:
            where_clauses.append("t.transaction_date >= ?")
            params.append(date_from)
        if date_to is not None:
            where_clauses.append("t.transaction_date <= ?")
            params.append(date_to)
        return " AND ".join(where_clauses), params

    def categorize_assist(
        self,
        limit: int = 100,
        account_filter: list[str] | None = None,
        date_from: date | None = None,
        date_to: date | None = None,
    ) -> list[RedactedTransaction]:
        """Return uncategorized transactions as PII-scrubbed records for LLM review.

        Sensitivity: medium. Output is sent to the user's LLM via MCP or
        written to disk via the CLI bridge. Merchant text is preserved and
        sent in full — it is the categorization signal. The privacy contract
        is enforced by RedactedTransaction's frozen dataclass shape (v2:
        description + memo scrubbed of embedded PII; structural fields
        exposed unscrubbed).
        """
        settings = get_settings().categorization
        effective_limit = min(limit, settings.assist_max_batch_size)

        where_sql, params = self._batch_filters(account_filter, date_from, date_to)

        try:
            rows = self._db.execute(
                f"""
                SELECT t.transaction_id,
                       t.description,
                       t.memo,
                       t.source_type,
                       t.transaction_type,
                       t.check_number,
                       t.is_transfer,
                       t.transfer_pair_id,
                       t.payment_channel,
                       t.amount
                FROM {FCT_TRANSACTIONS.full_name} t
                LEFT JOIN {TRANSACTION_CATEGORIES.full_name} tc USING (transaction_id)
                WHERE {where_sql}
                LIMIT ?
                """,  # where_sql composed from constants and parameter placeholders
                params + [effective_limit],
            ).fetchall()
        except duckdb.CatalogException:
            # core.fct_transactions does not exist yet (no data imported / no
            # transform applied). Return empty result instead of crashing —
            # matches the pattern in queries.list_uncategorized_transactions.
            return []

        return [
            RedactedTransaction(
                transaction_id=row[0],
                description_scrubbed=redact_for_llm(row[1] or ""),
                memo_scrubbed=redact_for_llm(row[2] or ""),
                source_type=row[3] or "",
                transaction_type=row[4],
                check_number=row[5],
                is_transfer=bool(row[6]),
                possible_transfer=not row[6]
                and (row[4] or "").strip().upper() in _TRANSFER_TYPES,
                transfer_pair_id=row[7],
                payment_channel=row[8],
                amount_sign=_amount_sign_label(row[9]),
            )
            for row in rows
        ]

    def count_assistable(
        self,
        account_filter: list[str] | None = None,
        date_from: date | None = None,
        date_to: date | None = None,
    ) -> int:
        """Count every transaction ``categorize_assist`` can return, uncapped."""
        where_sql, params = self._batch_filters(account_filter, date_from, date_to)
        try:
            row = self._db.execute(
                f"""
                SELECT COUNT(*)
                FROM {FCT_TRANSACTIONS.full_name} t
                LEFT JOIN {TRANSACTION_CATEGORIES.full_name} tc USING (transaction_id)
                WHERE {where_sql}
                """,  # where_sql composed from constants and parameter placeholders
                params,
            ).fetchone()
        except duckdb.CatalogException:
            # No fact table yet, as in categorize_assist.
            return 0
        return int(row[0]) if row is not None else 0
