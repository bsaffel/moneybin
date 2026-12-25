"""LLM-assist bridge: redacted projection of uncategorized transactions.

Read-only against ``core.fct_transactions`` and ``app.transaction_categories``.
The :class:`RedactedTransaction` dataclass type-enforces the privacy contract
(no full amount, no date, no account ID); see
``docs/specs/categorization-cold-start.md`` §"Solver 3: LLM-assist" for the
end-to-end workflow.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Literal

import duckdb

from moneybin.config import get_settings
from moneybin.database import Database
from moneybin.metrics.registry import (
    CATEGORIZE_ASSIST_DURATION_SECONDS,
    CATEGORIZE_ASSIST_TXNS_RETURNED_TOTAL,
)
from moneybin.services._text import redact_for_llm
from moneybin.tables import FCT_TRANSACTIONS, TRANSACTION_CATEGORIES

logger = logging.getLogger(__name__)

# How sources type a transfer: OFX <TRNTYPE>, and the usual CSV "Type" value.
_TRANSFER_TYPES = frozenset({"XFER", "TRANSFER"})


@dataclass(frozen=True)
class RedactedTransaction:
    """LLM-safe view of an uncategorized transaction.

    Type-enforces the privacy contract: no full amount, no date, no account ID.
    "Redacted" here means PII-scrubbed, not description-withheld — merchant
    text in ``description_scrubbed``/``memo_scrubbed`` is the categorization
    signal and IS sent to the LLM in the clear; only embedded PII (e.g.
    account-number tails in the memo) is masked by ``redact_for_llm``. The v2
    contract (per categorization-matching-mechanics.md §Match input) adds memo
    and structural-field signals. Adding any new field requires conscious code
    review — accidental PII leakage is a compile-time impossibility enforced by
    the frozen dataclass shape.
    """

    transaction_id: str
    description_scrubbed: str
    memo_scrubbed: str
    source_type: str
    transaction_type: str | None
    check_number: str | None
    is_transfer: bool
    possible_transfer: bool
    """The source typed this row a transfer, but no matching leg is confirmed.
    Categorizing it as spending or income would count money that only moved."""
    transfer_pair_id: str | None
    payment_channel: str | None
    amount_sign: Literal["+", "-", "0"]

    def to_dict(self) -> dict[str, object]:
        """Serialize to the public wire shape (MCP/CLI envelope row)."""
        return {
            "transaction_id": self.transaction_id,
            "description_scrubbed": self.description_scrubbed,
            "memo_scrubbed": self.memo_scrubbed,
            "source_type": self.source_type,
            "transaction_type": self.transaction_type,
            "check_number": self.check_number,
            "is_transfer": self.is_transfer,
            "possible_transfer": self.possible_transfer,
            "transfer_pair_id": self.transfer_pair_id,
            "payment_channel": self.payment_channel,
            "amount_sign": self.amount_sign,
        }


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
    facade owns construction and exposes ``categorize_assist`` as a thin
    pass-through. The redaction contract is owned by :class:`RedactedTransaction`.
    """

    def __init__(self, db: Database) -> None:
        """Bind the bridge to a database connection."""
        self._db = db

    def categorize_assist(
        self,
        limit: int = 100,
        account_filter: list[str] | None = None,
        date_range: tuple[str, str] | None = None,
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

        where_clauses = ["tc.transaction_id IS NULL"]
        params: list[object] = []
        if account_filter:
            where_clauses.append(
                f"t.account_id IN ({','.join('?' * len(account_filter))})"
            )
            params.extend(account_filter)
        if date_range:
            where_clauses.append("t.transaction_date BETWEEN ? AND ?")
            params.extend(date_range)
        where_sql = " AND ".join(where_clauses)

        start = time.monotonic()
        result: list[RedactedTransaction] = []
        try:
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

            result = [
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
            return result
        finally:
            CATEGORIZE_ASSIST_DURATION_SECONDS.observe(time.monotonic() - start)
            CATEGORIZE_ASSIST_TXNS_RETURNED_TOTAL.inc(len(result))
