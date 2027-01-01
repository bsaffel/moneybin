# src/moneybin/mcp/tools/transactions.py
"""Transactions namespace tools."""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from decimal import Decimal
from typing import Annotated, LiteralString, cast

from fastmcp import FastMCP
from pydantic import BeforeValidator, Field, JsonValue

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import require_no_pending_input
from moneybin.privacy.envelope_metadata import period_disclosure
from moneybin.privacy.metadata import public_literal, sequence_value
from moneybin.privacy.payloads.transactions import (
    TransactionAnnotationBatchPayload,
    TransactionAnnotationOutcome,
    TransactionGetPayload,
)
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope, render_period
from moneybin.protocol.write_contracts import AnnotationRequest
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.transaction_service import (
    AnnotationBatchResult,
    AnnotationPlan,
    TransactionService,
)

logger = logging.getLogger(__name__)


def _decimal_from_json_number(value: object) -> Decimal:
    """Convert only real JSON numbers to an exact finite Decimal."""
    if isinstance(value, Decimal):
        parsed = value
    elif isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("amount filters must be JSON numbers")
    else:
        parsed = Decimal(str(value))
    if not parsed.is_finite():
        raise ValueError("amount filters must be finite")
    return parsed


_JSONDecimal = Annotated[
    Decimal,
    BeforeValidator(
        _decimal_from_json_number,
        json_schema_input_type=int | float,
    ),
]


_TRANSACTION_ACTIONS: tuple[LiteralString, ...] = (
    "Use reports(report_id='core:spending_trend') for category breakdowns",
    "Use transactions_categorize_commit to categorize uncategorized transactions",
)


@mcp_tool(read_only=True)
def transactions(
    accounts: list[str] | None = None,
    start: date | None = None,
    end: date | None = None,
    merchant: str | None = None,
    categories: list[str] | None = None,
    min_amount: _JSONDecimal | None = None,
    max_amount: _JSONDecimal | None = None,
    text: str | None = None,
    uncategorized: bool = False,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[TransactionGetPayload]:
    """Query operational transactions with resolved filters and exact pagination."""
    date_from = start.isoformat() if start is not None else None
    date_to = end.isoformat() if end is not None else None
    with get_database(read_only=True) as db:
        result = TransactionService(db).get(
            accounts=accounts,
            date_from=date_from,
            date_to=date_to,
            merchant=merchant,
            categories=categories,
            amount_min=min_amount,
            amount_max=max_amount,
            description=text,
            uncategorized_only=uncategorized,
            limit=limit,
            cursor=cursor,
        )

    envelope = build_envelope(
        data=TransactionGetPayload(
            transactions=result.transactions, next_cursor=result.next_cursor
        ),
        total_count=result.total_count,
        returned_count=len(result.transactions),
        next_cursor=result.next_cursor,
        period=render_period(start, end),
        has_more=result.next_cursor is not None,
        actions=list(_TRANSACTION_ACTIONS),
    )
    envelope.metadata_disclosures = {
        **period_disclosure(start, end),
        "actions": sequence_value([
            public_literal(action) for action in _TRANSACTION_ACTIONS
        ]),
    }
    return envelope


def _preview_annotations(requests: list[AnnotationRequest]) -> AnnotationPlan:
    """Resolve an annotation batch on a read-only connection."""
    with get_database(read_only=True) as db:
        return TransactionService(db).preview_annotations(requests)


def _annotation_binding(
    requests: list[AnnotationRequest],
    plan: AnnotationPlan,
) -> ConfirmationBinding:
    """Bind approval to the exact payload, entities, and live before-state."""
    request_payloads = [
        cast(JsonValue, request.model_dump(mode="json")) for request in requests
    ]
    destructive_items = sum(item.changed and item.destructive for item in plan.items)
    return ConfirmationBinding(
        arguments={"requests": request_payloads},
        resolved_ids=plan.resolved_ids,
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="transactions_annotate",
        blast_radius={
            "requests": len(requests),
            "changed_requests": plan.changed_count,
            "destructive_requests": destructive_items,
            "resolved_targets": sum(len(item.target_ids) for item in plan.items),
        },
    )


def _apply_annotations(
    requests: list[AnnotationRequest],
    *,
    operation_id: str,
    grant: ConfirmationGrant | None,
    expected_binding: ConfirmationBinding | None,
) -> AnnotationBatchResult:
    """Re-preflight, verify the live binding, and write in one DB transaction."""
    with get_database(read_only=False) as db:
        service = TransactionService(db)

        def verify(plan: AnnotationPlan) -> None:
            binding = _annotation_binding(requests, plan)
            if grant is not None:
                grant.verify(binding)
                return
            if expected_binding is None or (
                binding.canonical_bytes() != expected_binding.canonical_bytes()
            ):
                raise UserError(
                    "Annotation state changed after preflight.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        return service.apply_annotations(
            requests,
            actor="mcp",
            operation_id=operation_id,
            verify=verify,
        )


@mcp_tool(read_only=False, destructive=True, idempotent=False)
async def transactions_annotate(
    requests: list[AnnotationRequest],
    confirmation_token: str | None = None,
) -> ResponseEnvelope[TransactionAnnotationBatchPayload]:
    """Atomically mutate notes or declare complete tag and split states."""
    operation_id = current_operation_id()
    grant: ConfirmationGrant | None = None
    expected_binding: ConfirmationBinding | None = None
    if confirmation_token is not None:
        grant = await grant_confirmation_or_raise(
            binding=None,
            message="",
            confirmation_token=confirmation_token,
        )
    else:
        plan = await asyncio.to_thread(_preview_annotations, requests)
        expected_binding = _annotation_binding(requests, plan)
        if plan.destructive:
            grant = await grant_confirmation_or_raise(
                binding=expected_binding,
                message=(
                    "Confirm this destructive transaction annotation batch. "
                    f"It changes {plan.changed_count} request target(s)."
                ),
                confirmation_token=None,
            )
    require_no_pending_input()
    result = await asyncio.to_thread(
        _apply_annotations,
        requests,
        operation_id=operation_id,
        grant=grant,
        expected_binding=expected_binding,
    )
    return build_envelope(
        data=TransactionAnnotationBatchPayload(
            applied_count=sum(outcome.changed for outcome in result.outcomes),
            operation_id=result.operation_id,
            outcomes=[
                TransactionAnnotationOutcome(
                    kind=outcome.kind,
                    target_ids=list(outcome.target_ids),
                    changed=outcome.changed,
                    operation_id=result.operation_id,
                )
                for outcome in result.outcomes
            ],
        ),
        actions=[
            "Use system_audit(view='detail', operation_id=...) to inspect this batch",
            "Use system_audit_undo(operation_id=...) to reverse this batch",
        ],
    )


def register_transactions_tools(mcp: FastMCP) -> None:
    """Register the standard operational transaction boundaries."""
    register(
        mcp,
        transactions,
        "transactions",
        "Query operational transactions with exact cursor pagination. Filter "
        "by accounts or merchant (name or id), date, categories (exact top-level "
        "names), amount, text, or uncategorized (still needs a category). Amounts use "
        "the accounting convention: negative = expense, positive = income; "
        "transfers exempt. Currency is named by summary.display_currency.",
    )
    register(
        mcp,
        transactions_annotate,
        "transactions_annotate",
        "Atomically add, edit, or delete stable-ID notes; declare complete tag "
        "and split states; or rename one tag globally. Every request is "
        "preflighted before any write; failure leaves the whole batch unchanged. "
        "Deleting notes or existing target state requires confirmation. Results "
        "retain request order and share one operation_id for audit inspection or "
        "system_audit_undo recovery.",
    )
