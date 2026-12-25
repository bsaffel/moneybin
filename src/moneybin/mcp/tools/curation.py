"""Manual transaction entry and import-label tools.

Thin MCP wrappers over ``TransactionService`` and ``ImportService``, which own
transactional integrity and audit emission.
"""

from __future__ import annotations

import logging
from decimal import Decimal, InvalidOperation
from typing import Any

from fastmcp import FastMCP

from moneybin import error_codes
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp._registration import register
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.payloads.imports import ImportLabelsSetPayload
from moneybin.privacy.payloads.transactions import (
    ManualBatchEntryResult as ManualBatchEntryResultPayload,
)
from moneybin.privacy.payloads.transactions import (
    ManualBatchPayload,
)
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.services.import_service import ImportService
from moneybin.services.transaction_service import TransactionService

logger = logging.getLogger(__name__)

_MANUAL_BATCH_MAX = 100


# ---------- helpers ----------


def _coerce_amount(value: Any, where: str) -> Decimal:
    """Accept Decimal, int, float, or string — return Decimal via str round-trip.

    Pydantic-free path: MCP clients send JSON, so a ``Decimal`` arrives as a
    string. Going through ``str()`` first preserves precision for floats
    that originate as decimals upstream.
    """
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int | float | str):
        try:
            return Decimal(str(value))
        except InvalidOperation as e:
            raise UserError(
                f"{where}: amount {value!r} is not a valid decimal",
                code=error_codes.TRANSACTION_INVALID_AMOUNT,
            ) from e
    raise UserError(
        f"{where}: amount must be a number or string, got {type(value).__name__}",
        code=error_codes.TRANSACTION_INVALID_AMOUNT,
    )


def _prepare_manual_entries(transactions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Normalize MCP-shape entries for ``TransactionService.create_manual_batch``.

    The service requires ``amount`` to be a ``Decimal``; JSON delivers it as a
    number or string. We coerce here so the service-layer validator stays
    Decimal-only and rejects unintended floats from internal callers.
    """
    if not 1 <= len(transactions) <= _MANUAL_BATCH_MAX:
        raise UserError(
            f"batch size must be 1..{_MANUAL_BATCH_MAX}, got {len(transactions)}",
            code=error_codes.TRANSACTION_INVALID_BATCH_SIZE,
        )
    out: list[dict[str, Any]] = []
    for idx, entry in enumerate(transactions):
        prepared = dict(entry)
        if "amount" in prepared:
            prepared["amount"] = _coerce_amount(
                prepared["amount"], f"transactions[{idx}]"
            )
        out.append(prepared)
    return out


# ---------- tools ----------


@mcp_tool(read_only=False, idempotent=False, timeout_seconds=180.0)
def transactions_create(
    transactions: list[dict[str, Any]],
) -> ResponseEnvelope[ManualBatchPayload]:
    """Create 1..100 manual transactions atomically under one import_id.

    Each entry requires ``account`` (name, handle or id), ``amount``
    (Decimal-coerced), a ``transaction_date`` (ISO 8601 ``YYYY-MM-DD``), and ``description``.
    Optional fields: ``merchant_name``, ``memo``, ``payment_channel``,
    ``transaction_type``, ``check_number``, ``currency_code``,
    ``category``, ``subcategory`` (an unknown pair is refused with close
    matches).

    The whole batch shares one ``import_id`` (returned as ``batch_id``).
    Rows are exempt from the matcher, so the predicted ``transaction_id``
    is what the next pipeline pass assigns. Validation runs over the full
    batch before any insert — a single bad row aborts the whole batch.
    """
    prepared = _prepare_manual_entries(transactions)
    with get_database(read_only=False) as db:
        result = TransactionService(db).create_manual_batch(prepared, actor="mcp")
    return build_envelope(
        data=ManualBatchPayload(
            batch_id=result.import_id,
            results=[
                ManualBatchEntryResultPayload(
                    transaction_id=r.transaction_id,
                    source_transaction_id=r.source_transaction_id,
                )
                for r in result.results
            ],
        ),
        actions=["Use transactions to confirm the rows landed"],
    )


def import_labels_set(
    import_id: str, labels: list[str]
) -> ResponseEnvelope[ImportLabelsSetPayload]:
    """Declarative target-state for an import's labels.

    Replaces the import's label set and emits one full-row ``import.set`` audit
    row (Invariant 10) capturing the complete before/after labels.
    """
    with get_database(read_only=False) as db:
        final = ImportService(db).set_labels(import_id, labels, actor="mcp")
    return build_envelope(
        data=ImportLabelsSetPayload(import_id=import_id, labels=final)
    )


# ---------- registration ----------


def register_curation_tools(mcp: FastMCP) -> None:
    """Register the standard manual transaction creation boundary."""
    register(
        mcp,
        transactions_create,
        "transactions_create",
        "Create manual transactions as a validated batch. Amounts use the "
        "accounting convention: negative = expense, positive = income; "
        "transfers exempt. A category must already exist in taxonomy. "
        "Reverse with system_audit_undo(operation_id=...).",
    )
