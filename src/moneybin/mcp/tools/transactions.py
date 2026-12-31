# src/moneybin/mcp/tools/transactions.py
"""Transactions namespace tools."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Annotated, Any, LiteralString, cast, get_type_hints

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
from moneybin.privacy.envelope_metadata import summary_disclosures
from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_text,
    classified_value,
    encoded_value,
    formatted_text,
    mapping_value,
    public_literal,
    sequence_value,
)
from moneybin.privacy.payloads.accounts import AccountSummary
from moneybin.privacy.payloads.categories import MerchantRow
from moneybin.privacy.payloads.transactions import (
    TransactionAnnotationBatchPayload,
    TransactionAnnotationOutcome,
    TransactionGetPayload,
    TransactionRow,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope, render_period
from moneybin.protocol.pagination import (
    encode_keyset_cursor,
)
from moneybin.protocol.write_contracts import AnnotationRequest
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.transaction_service import (
    TRANSACTION_CURSOR,
    AnnotationBatchResult,
    AnnotationPlan,
    TransactionGetResult,
    TransactionService,
    fold_cursor_text,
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


type _QueryArguments = list[tuple[LiteralString, object]]
"""The filters a caller set, by parameter name, in signature order."""


def _render_argument(value: object) -> str:
    return str(value) if isinstance(value, Decimal) else repr(value)


def _transaction_actions(
    arguments: _QueryArguments, *, limit: int, next_cursor: str | None
) -> list[str]:
    """Return operational hints with a complete continuation call."""
    actions = [
        "Use reports(report_id='core:spending_trend') for category breakdowns",
        "Use transactions_categorize_commit to categorize uncategorized transactions",
    ]
    if next_cursor is not None:
        rendered = [f"{name}={_render_argument(value)}" for name, value in arguments]
        rendered.extend((f"limit={limit}", f"cursor={next_cursor!r}"))
        actions.append(_transaction_continuation(cast(JsonValue, rendered)))
    return actions


def _account_query_fact(reference: str, resolved_id: str) -> ClassifiedValue:
    fields = get_type_hints(AccountSummary, include_extras=True)
    if reference == resolved_id:
        return classified_text(reference, fields["account_id"])
    # Current and former names resolve by handle, without a fuzzy search.
    return classified_text(reference, fields["account_name"])


def _merchant_query_fact(reference: str, resolved_id: str | None) -> ClassifiedValue:
    fields = get_type_hints(MerchantRow, include_extras=True)
    return classified_text(
        reference,
        fields["merchant_id" if reference == resolved_id else "canonical_name"],
    )


def _folded(value: str, fact: ClassifiedValue) -> ClassifiedValue:
    return encoded_value(
        fold_cursor_text(value), fact, lambda proven: fold_cursor_text(str(proven))
    )


def _transaction_cursor_encoding(value: JsonValue) -> str:
    source = cast(dict[str, Any], value)
    return encode_keyset_cursor(
        namespace=TRANSACTION_CURSOR,
        scope=source["scope"],
        snapshot=tuple(source["snapshot"]),
        after=tuple(source["after"]),
        total=source["total"],
    )


def _transaction_continuation(value: JsonValue) -> str:
    return "Continue with transactions(" + ", ".join(cast(list[str], value)) + ")"


def _transaction_read_metadata(
    envelope: ResponseEnvelope[TransactionGetPayload],
    arguments: _QueryArguments,
    *,
    limit: int,
    result: TransactionGetResult,
) -> ResponseEnvelope[TransactionGetPayload]:
    """Bind metadata to actual query sources without changing local cursor bytes."""
    try:
        facts = summary_disclosures(envelope.summary)
        given: dict[str, Any] = dict(arguments)
        row_types = get_type_hints(TransactionRow, include_extras=True)
        absent = classified_text(None, row_types["transaction_date"])
        # One fact per argument the caller set, keyed as `transactions` names it.
        proven: dict[str, ClassifiedValue] = {
            name: classified_text(str(given[name]), row_types[column])
            for name, column in (
                ("start", "transaction_date"),
                ("end", "transaction_date"),
                ("min_amount", "amount"),
                ("max_amount", "amount"),
                ("text", "description"),
            )
            if name in given
        }
        if envelope.summary.period is not None:
            if "start" in given and "end" in given:
                period = formatted_text(
                    "{start} to {end}", start=proven["start"], end=proven["end"]
                )
            elif "start" in given:
                period = formatted_text("from {start}", start=proven["start"])
            else:
                period = formatted_text("through {end}", end=proven["end"])
            if not period.matches(envelope.summary.period):
                raise PrivacyContractError("Transaction period source changed.")
            facts["summary.period"] = period
        actions = [
            public_literal(
                "Use reports(report_id='core:spending_trend') for category breakdowns"
            ),
            public_literal(
                "Use transactions_categorize_commit to categorize uncategorized transactions"
            ),
        ]
        if envelope.next_cursor is not None:
            if not result.transactions or result.snapshot is None:
                raise PrivacyContractError(
                    "Transaction cursor snapshot is not witnessed."
                )
            accounts: list[str] = given.get("accounts", [])
            account_facts = [
                _account_query_fact(reference, resolved)
                for reference, resolved in zip(
                    accounts, result.account_ids, strict=True
                )
            ]
            categories: list[str] = given.get("categories", [])
            category_facts = {
                name: classified_text(name, row_types["category"])
                for name in categories
            }
            if accounts:
                proven["accounts"] = sequence_value(account_facts)
            if categories:
                proven["categories"] = sequence_value([
                    category_facts[name] for name in categories
                ])
            if "merchant" in given:
                proven["merchant"] = _merchant_query_fact(
                    given["merchant"], result.merchant_id
                )
            proven["uncategorized"] = classified_value(
                "uncategorized" in given,
                contract_type=Annotated[bool, DataClass.TXN_TYPE],
            )
            # The keys and folding of TransactionService._get_cursor_scope.
            scope = mapping_value({
                "accounts": sequence_value([
                    _folded(reference, fact)
                    for reference, fact in sorted(
                        zip(accounts, account_facts, strict=True),
                        key=lambda pair: fold_cursor_text(pair[0]),
                    )
                ])
                if accounts
                else absent,
                "amount_max": proven.get("max_amount", absent),
                "amount_min": proven.get("min_amount", absent),
                "categories": sequence_value([
                    category_facts[name] for name in sorted(categories)
                ])
                if categories
                else absent,
                "date_from": proven.get("start", absent),
                "date_to": proven.get("end", absent),
                "description": proven.get("text", absent),
                "merchant": _folded(given["merchant"], proven["merchant"])
                if "merchant" in given
                else absent,
                "uncategorized_only": proven["uncategorized"],
            })
            last = result.transactions[-1]
            source = mapping_value({
                "scope": scope,
                "snapshot": sequence_value([
                    classified_text(result.snapshot[0], row_types["transaction_date"]),
                    classified_text(result.snapshot[1], row_types["transaction_id"]),
                ]),
                "after": sequence_value([
                    classified_text(
                        last.transaction_date, row_types["transaction_date"]
                    ),
                    classified_text(last.transaction_id, row_types["transaction_id"]),
                ]),
                "total": classified_value(
                    envelope.summary.total_count,
                    contract_type=Annotated[int, DataClass.AGGREGATE],
                ),
            })
            cursor = encoded_value(
                envelope.next_cursor, source, _transaction_cursor_encoding
            )
            facts["next_cursor"] = cursor
            fragments: list[ClassifiedValue] = []
            # These parameter names are reviewed code literals, never user keys.
            for name, raw in arguments:
                fact = proven[name]
                part = (
                    fact
                    if isinstance(raw, Decimal)
                    else encoded_value(repr(raw), fact, repr)
                )
                fragments.append(
                    formatted_text(
                        "{name}={value}", name=public_literal(name), value=part
                    )
                )
            fragments.append(
                formatted_text(
                    "limit={limit}",
                    limit=classified_value(
                        limit, contract_type=Annotated[int, DataClass.AGGREGATE]
                    ),
                )
            )
            fragments.append(
                formatted_text(
                    "cursor={cursor}",
                    cursor=encoded_value(repr(envelope.next_cursor), cursor, repr),
                )
            )
            continuation = encoded_value(
                envelope.actions[-1],
                sequence_value(fragments),
                _transaction_continuation,
            )
            actions.append(continuation)
        action_fact = sequence_value(actions)
        if not action_fact.matches(envelope.actions):
            raise PrivacyContractError("Transaction action source changed.")
        facts["actions"] = action_fact
        envelope.metadata_disclosures = facts
    except PrivacyContractError:
        # Preserve local results; strict remote egress refuses missing evidence.
        envelope.metadata_disclosures = None
    return envelope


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

    supplied: _QueryArguments = [
        ("accounts", accounts or None),
        ("start", date_from),
        ("end", date_to),
        ("merchant", merchant),
        ("categories", categories or None),
        ("min_amount", min_amount),
        ("max_amount", max_amount),
        ("text", text),
        ("uncategorized", uncategorized or None),
    ]
    arguments: _QueryArguments = [
        (name, value) for name, value in supplied if value is not None
    ]
    envelope = build_envelope(
        data=TransactionGetPayload(
            transactions=result.transactions, next_cursor=result.next_cursor
        ),
        total_count=result.total_count,
        returned_count=len(result.transactions),
        next_cursor=result.next_cursor,
        period=render_period(start, end),
        actions=_transaction_actions(
            arguments, limit=limit, next_cursor=result.next_cursor
        ),
    )
    envelope = replace(
        envelope,
        summary=replace(envelope.summary, has_more=result.next_cursor is not None),
    )
    return _transaction_read_metadata(envelope, arguments, limit=limit, result=result)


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
