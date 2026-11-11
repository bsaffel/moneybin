# src/moneybin/mcp/tools/transactions.py
"""Transactions namespace tools.

Tools:
    - review — Pending counts across all review queues (low); top-level orientation
    - transactions_get — Fetch transactions with filters (medium sensitivity)
    - transactions_review — DEPRECATED alias for `review`; removed after one minor release
    - transactions_matches_pending — List pending match decisions (low)
    - transactions_matches_set — Accept or reject one pending match (low)
    - transactions_matches_history — Recent match decisions, newest first (low)
    - transactions_matches_run — Run the matcher over existing transactions (low)

The granular callbacks named in ``_LEGACY_INTERNAL_CALLBACKS`` are internal
helpers retained for standard-boundary composition and parity. They are never
individually registered, remain undecorated, and are pinned by the
surface-budget tests.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Annotated, Any, Literal, LiteralString, cast, get_type_hints

from fastmcp import FastMCP
from pydantic import BeforeValidator, Field, JsonValue

from moneybin import error_codes
from moneybin.adapters.matching_adapters import (
    matches_history_envelope,
    matches_pending_envelope,
)
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import RecoveryAction, UserError, exception_origin
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.envelope_metadata import summary_disclosures
from moneybin.privacy.introspection import PrivacyContractError, extract_data_classes
from moneybin.privacy.metadata import (
    ClassifiedValue,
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
    MatchesHistoryPayload,
    MatchesPendingPayload,
    MatchRunPayload,
    MatchSetPayload,
    ReviewStatusPayload,
    TransactionAnnotationBatchPayload,
    TransactionAnnotationOutcome,
    TransactionGetPayload,
    TransactionRow,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import (
    KeysetPosition,
    build_keyset_page,
    decode_keyset_cursor,
    encode_keyset_cursor,
)
from moneybin.protocol.write_contracts import AnnotationRequest
from moneybin.services.account_resolution_types import matchable_account_name
from moneybin.services.account_service import AccountService
from moneybin.services.categorization import CategorizationService
from moneybin.services.entity_reference import (
    AmbiguousEntity,
    EntityCandidate,
    MissingEntity,
    resolve_entity_reference,
)
from moneybin.services.matching_service import MatchingService
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.transaction_service import (
    AnnotationBatchResult,
    AnnotationPlan,
    OperationalTransactionResult,
    Transaction,
    TransactionGetResult,
    TransactionService,
    transaction_keyset_bounds,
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


def _transaction_payload(
    result: TransactionGetResult | OperationalTransactionResult,
    *,
    next_cursor: str | None,
) -> TransactionGetPayload:
    """Map either shared service result into the canonical transaction payload."""
    return TransactionGetPayload(
        transactions=[
            TransactionRow(
                transaction_id=t.transaction_id,
                account_id=t.account_id,
                transaction_date=t.transaction_date,
                amount=t.amount,
                currency_code=t.currency_code,
                description=t.description,
                memo=t.memo,
                source_type=t.source_type,
                category=t.category,
                subcategory=t.subcategory,
                notes=t.notes,
                tags=t.tags,
                splits=t.splits,
            )
            for t in result.transactions
        ],
        next_cursor=next_cursor,
    )


def transactions_get(
    accounts: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    categories: list[str] | None = None,
    amount_min: str | None = None,
    amount_max: str | None = None,
    description: str | None = None,
    uncategorized_only: bool = False,
    limit: int = 50,
    cursor: str | None = None,
) -> ResponseEnvelope[TransactionGetPayload]:
    """Fetch transactions with optional filtering and cursor-based pagination.

    Returns full transaction records including curation metadata (notes, tags,
    splits) from core.fct_transactions. All filters are combinable.

    Args:
        accounts: Account IDs or display names to filter by. Accepts exact
            account_id values or fuzzy display names — use accounts to
            discover IDs. Multiple values are OR-combined.
        date_from: ISO 8601 start date, inclusive (e.g. '2026-01-01').
        date_to: ISO 8601 end date, inclusive.
        categories: Category names to filter by. Multiple values are OR-combined.
        amount_min: Minimum amount as a decimal string (e.g. '-50.00'). Negative
            = expense, positive = income.
        amount_max: Maximum amount as a decimal string.
        description: Case-insensitive pattern matched against description and memo.
        uncategorized_only: Only return transactions that still need a
            category: the rows reviews(kind='categorization') offers, so
            transfer legs and archived accounts are excluded.
        limit: Maximum rows to return (default 50).
        cursor: Opaque pagination token from a previous response's next_cursor.
    """
    with get_database(read_only=True) as db:
        result = TransactionService(db).get(
            accounts=accounts,
            date_from=date_from,
            date_to=date_to,
            categories=categories,
            amount_min=Decimal(amount_min) if amount_min is not None else None,
            amount_max=Decimal(amount_max) if amount_max is not None else None,
            description=description,
            uncategorized_only=uncategorized_only,
            limit=limit,
            cursor=cursor,
        )
    payload = _transaction_payload(result, next_cursor=result.next_cursor)
    return build_envelope(
        data=payload,
        total_count=result.total_count,
        returned_count=len(result.transactions),
        next_cursor=result.next_cursor,
        actions=[
            "Use transactions with the next_cursor value to fetch the next page",
            "Use reports(report_id='core:spending_trend') for category breakdowns",
            "Use transactions_categorize_commit to categorize uncategorized transactions",
        ],
    )


def _resolve_transaction_reference(
    reference: str,
    candidates: list[EntityCandidate],
    *,
    noun: Literal["account", "merchant"],
) -> str:
    """Resolve one transaction filter without echoing it in errors."""
    resolution = resolve_entity_reference(reference, candidates)
    if isinstance(resolution, AmbiguousEntity):
        raise UserError(
            f"The {noun} reference matches multiple {noun}s.",
            code=error_codes.ENTITY_REFERENCE_AMBIGUOUS,
            details={"candidate_ids": list(resolution.candidate_ids)},
        )
    if isinstance(resolution, MissingEntity):
        raise UserError(
            f"The {noun} reference did not match a {noun}.",
            code=error_codes.ENTITY_REFERENCE_NOT_FOUND,
            details={"candidate_ids": []},
        )
    return resolution.entity_id


def _resolve_transaction_account(reference: str, service: AccountService) -> str:
    """Resolve exact account IDs across history and names among active accounts."""
    rows = service.list_accounts(
        include_archived=True,
        type_filter=None,
    ).rows
    for row in rows:
        if row.account_id == reference:
            return row.account_id

    candidates = [
        EntityCandidate(
            entity_id=row.account_id,
            display_name=matchable_account_name(row.display_name),
            aliases=tuple(
                value
                for value in (
                    row.institution_name,
                    row.account_type,
                    row.account_subtype,
                )
                if value is not None
            ),
        )
        for row in rows
        if not row.archived
    ]
    return _resolve_transaction_reference(reference, candidates, noun="account")


def _transaction_merchant_candidates(
    service: CategorizationService,
) -> list[EntityCandidate]:
    """Project canonical merchants and raw aliases into the shared resolver."""
    return [
        EntityCandidate(
            entity_id=row.merchant_id,
            display_name=row.canonical_name,
            aliases=(row.raw_pattern,) if row.raw_pattern is not None else (),
        )
        for row in service.list_merchants().merchants
    ]


def _transaction_position(
    cursor: str | None,
    *,
    filters: dict[str, object],
) -> KeysetPosition | None:
    """Decode a transaction keyset cursor and reject cross-filter reuse."""
    if cursor is None:
        return None
    try:
        return decode_keyset_cursor(
            cursor,
            namespace="transactions",
            scope=filters,
        )
    except ValueError as exc:
        raise UserError(
            "Invalid pagination cursor.",
            code=error_codes.TRANSACTION_CURSOR_INVALID,
        ) from exc


def _transaction_bounds(
    position: KeysetPosition | None,
) -> tuple[tuple[str, str] | None, tuple[str, str] | None]:
    """Validate and narrow decoded transaction keys to date/id pairs."""
    if position is None:
        return None, None
    try:
        return transaction_keyset_bounds(position)
    except ValueError as exc:
        raise UserError(
            "Invalid pagination cursor.",
            code=error_codes.TRANSACTION_CURSOR_INVALID,
        ) from exc


def _transaction_period(start: date | None, end: date | None) -> str | None:
    """Render the selected transaction date window."""
    if start is not None and end is not None:
        return f"{start.isoformat()} to {end.isoformat()}"
    if start is not None:
        return f"from {start.isoformat()}"
    if end is not None:
        return f"through {end.isoformat()}"
    return None


def _transaction_actions(
    *,
    account: str | None,
    start: date | None,
    end: date | None,
    merchant: str | None,
    category: str | None,
    min_amount: Decimal | None,
    max_amount: Decimal | None,
    text: str | None,
    limit: int,
    next_cursor: str | None,
) -> list[str]:
    """Return operational hints with a complete continuation call."""
    actions = [
        "Use reports(report_id='core:spending_trend') for category breakdowns",
        "Use transactions_categorize_commit to categorize uncategorized transactions",
    ]
    if next_cursor is not None:
        arguments: list[str] = []
        if account is not None:
            arguments.append(f"account={account!r}")
        if start is not None:
            arguments.append(f"start={start.isoformat()!r}")
        if end is not None:
            arguments.append(f"end={end.isoformat()!r}")
        if merchant is not None:
            arguments.append(f"merchant={merchant!r}")
        if category is not None:
            arguments.append(f"category={category!r}")
        if min_amount is not None:
            arguments.append(f"min_amount={str(min_amount)}")
        if max_amount is not None:
            arguments.append(f"max_amount={str(max_amount)}")
        if text is not None:
            arguments.append(f"text={text!r}")
        arguments.extend((f"limit={limit}", f"cursor={next_cursor!r}"))
        actions.append(f"Continue with transactions({', '.join(arguments)})")
    return actions


def _transaction_text_fact(value: str | None, source_contract: Any) -> ClassifiedValue:
    """Retain the source class where the cursor contract represents it as text."""
    classes = extract_data_classes(source_contract)
    if len(classes) != 1:
        raise PrivacyContractError("Transaction query source is ambiguous.")
    return classified_value(
        value, contract_type=Annotated[str | None, next(iter(classes))]
    )


def _same_account_query(value: JsonValue) -> str:
    if (
        not isinstance(value, list)
        or not value
        or not isinstance(value[0], str)
        or any(item != value[0] for item in value)
    ):
        raise PrivacyContractError("Account query redaction changed a searched field.")
    return value[0]


def _account_query_fact(
    reference: str | None, resolved_id: str | None
) -> ClassifiedValue:
    fields = get_type_hints(AccountSummary, include_extras=True)
    if reference is None or reference == resolved_id:
        return _transaction_text_fact(reference, fields["account_id"])
    # The resolver searches all four fields, not an assumed account-number field.
    sources = sequence_value([
        _transaction_text_fact(reference, fields[name])
        for name in (
            "display_name",
            "institution_name",
            "account_type",
            "account_subtype",
        )
    ])
    return encoded_value(reference, sources, _same_account_query)


def _transaction_cursor_encoding(value: JsonValue) -> str:
    source = cast(dict[str, Any], value)
    return encode_keyset_cursor(
        namespace="transactions",
        scope=source["scope"],
        snapshot=tuple(source["snapshot"]),
        after=tuple(source["after"]),
        total=source["total"],
    )


def _transaction_continuation(value: JsonValue) -> str:
    return "Continue with transactions(" + ", ".join(cast(list[str], value)) + ")"


def _transaction_read_metadata(
    envelope: ResponseEnvelope[TransactionGetPayload],
    *,
    account: str | None,
    account_id: str | None,
    merchant: str | None,
    merchant_id: str | None,
    category: str | None,
    text: str | None,
    start: date | None,
    end: date | None,
    min_amount: Decimal | None,
    max_amount: Decimal | None,
    limit: int,
    rows: list[Transaction],
    snapshot: tuple[str, str] | None,
) -> ResponseEnvelope[TransactionGetPayload]:
    """Bind metadata to actual query sources without changing local cursor bytes."""
    try:
        facts = summary_disclosures(envelope.summary)
        row_types = get_type_hints(TransactionRow, include_extras=True)
        start_fact = _transaction_text_fact(
            start.isoformat() if start else None, row_types["transaction_date"]
        )
        end_fact = _transaction_text_fact(
            end.isoformat() if end else None, row_types["transaction_date"]
        )
        if envelope.summary.period is not None:
            if start is not None and end is not None:
                period = formatted_text(
                    "{start} to {end}", start=start_fact, end=end_fact
                )
            elif start is not None:
                period = formatted_text("from {start}", start=start_fact)
            else:
                period = formatted_text("through {end}", end=end_fact)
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
            if not rows or snapshot is None:
                raise PrivacyContractError(
                    "Transaction cursor snapshot is not witnessed."
                )
            account_fact = _account_query_fact(account, account_id)
            merchant_types = get_type_hints(MerchantRow, include_extras=True)
            merchant_fact = _transaction_text_fact(
                merchant,
                merchant_types[
                    "merchant_id"
                    if merchant is not None and merchant == merchant_id
                    else "canonical_name"
                ],
            )
            category_fact = _transaction_text_fact(category, row_types["category"])
            text_fact = _transaction_text_fact(text, row_types["description"])
            minimum = _transaction_text_fact(
                str(min_amount) if min_amount is not None else None, row_types["amount"]
            )
            maximum = _transaction_text_fact(
                str(max_amount) if max_amount is not None else None, row_types["amount"]
            )

            def normalized(value: JsonValue) -> str | None:
                return (
                    cast(str, value).casefold().strip() if value is not None else None
                )

            # encoded_value requires a string; nullable facts already represent absence.
            normalized_account = (
                encoded_value(
                    account.casefold().strip(),
                    account_fact,
                    lambda value: cast(str, normalized(value)),
                )
                if account is not None
                else account_fact
            )
            normalized_merchant = (
                encoded_value(
                    merchant.casefold().strip(),
                    merchant_fact,
                    lambda value: cast(str, normalized(value)),
                )
                if merchant is not None
                else merchant_fact
            )
            normalized_text = (
                encoded_value(
                    text.casefold(),
                    text_fact,
                    lambda value: cast(str, value).casefold(),
                )
                if text is not None
                else text_fact
            )
            scope = mapping_value({
                "account": normalized_account,
                "category": category_fact,
                "end": end_fact,
                "max_amount": maximum,
                "merchant": normalized_merchant,
                "min_amount": minimum,
                "start": start_fact,
                "text": normalized_text,
            })
            source = mapping_value({
                "scope": scope,
                "snapshot": sequence_value([
                    _transaction_text_fact(snapshot[0], row_types["transaction_date"]),
                    _transaction_text_fact(snapshot[1], row_types["transaction_id"]),
                ]),
                "after": sequence_value([
                    _transaction_text_fact(
                        rows[-1].transaction_date, row_types["transaction_date"]
                    ),
                    _transaction_text_fact(
                        rows[-1].transaction_id, row_types["transaction_id"]
                    ),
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
            continuation_sources: tuple[
                tuple[LiteralString, str | None, ClassifiedValue], ...
            ] = (
                ("account", account, account_fact),
                ("start", start.isoformat() if start else None, start_fact),
                ("end", end.isoformat() if end else None, end_fact),
                ("merchant", merchant, merchant_fact),
                ("category", category, category_fact),
                (
                    "min_amount",
                    str(min_amount) if min_amount is not None else None,
                    minimum,
                ),
                (
                    "max_amount",
                    str(max_amount) if max_amount is not None else None,
                    maximum,
                ),
                ("text", text, text_fact),
            )
            for name, raw, fact in continuation_sources:
                if raw is not None:
                    part = (
                        fact
                        if name in {"min_amount", "max_amount"}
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
def transactions_coarse(
    account: str | None = None,
    start: date | None = None,
    end: date | None = None,
    merchant: str | None = None,
    category: str | None = None,
    min_amount: _JSONDecimal | None = None,
    max_amount: _JSONDecimal | None = None,
    text: str | None = None,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[TransactionGetPayload]:
    """Query operational transactions with resolved filters and exact pagination."""
    if start is not None and end is not None and start > end:
        raise UserError(
            "Transaction start must not be after end.",
            code=error_codes.TRANSACTION_DATE_RANGE_INVALID,
        )
    if min_amount is not None and max_amount is not None and min_amount > max_amount:
        raise UserError(
            "Transaction min_amount must not exceed max_amount.",
            code=error_codes.TRANSACTION_AMOUNT_RANGE_INVALID,
        )

    filters: dict[str, object] = {
        "account": account.casefold().strip() if account is not None else None,
        "category": category,
        "end": end.isoformat() if end is not None else None,
        "max_amount": str(max_amount) if max_amount is not None else None,
        "merchant": merchant.casefold().strip() if merchant is not None else None,
        "min_amount": str(min_amount) if min_amount is not None else None,
        "start": start.isoformat() if start is not None else None,
        "text": text.casefold() if text is not None else None,
    }
    position = _transaction_position(cursor, filters=filters)
    snapshot, after = _transaction_bounds(position)

    with get_database(read_only=True) as db:
        account_id = (
            _resolve_transaction_account(
                account,
                AccountService(db),
            )
            if account is not None
            else None
        )
        merchant_id = (
            _resolve_transaction_reference(
                merchant,
                _transaction_merchant_candidates(CategorizationService(db)),
                noun="merchant",
            )
            if merchant is not None
            else None
        )
        result = TransactionService(db).query_operational(
            account_id=account_id,
            date_from=start.isoformat() if start is not None else None,
            date_to=end.isoformat() if end is not None else None,
            merchant_id=merchant_id,
            category=category,
            amount_min=min_amount,
            amount_max=max_amount,
            text=text,
            limit=limit + 1,
            snapshot=snapshot,
            after=after,
        )

    stable_total = position.total if position is not None else result.total_count
    page_transactions, next_cursor = build_keyset_page(
        result.transactions,
        limit=limit,
        key_of=lambda t: (t.transaction_date, t.transaction_id),
        namespace="transactions",
        scope=filters,
        snapshot=snapshot,
        total=stable_total,
    )
    page_result = OperationalTransactionResult(
        transactions=page_transactions,
        total_count=stable_total,
    )
    payload = _transaction_payload(page_result, next_cursor=next_cursor)
    envelope = build_envelope(
        data=payload,
        total_count=stable_total,
        returned_count=len(page_transactions),
        next_cursor=next_cursor,
        period=_transaction_period(start, end),
        actions=_transaction_actions(
            account=account,
            start=start,
            end=end,
            merchant=merchant,
            category=category,
            min_amount=min_amount,
            max_amount=max_amount,
            text=text,
            limit=limit,
            next_cursor=next_cursor,
        ),
    )
    envelope = replace(
        envelope,
        summary=replace(envelope.summary, has_more=next_cursor is not None),
    )
    cursor_snapshot = (
        (page_transactions[0].transaction_date, page_transactions[0].transaction_id)
        if position is None and page_transactions
        else result.verified_snapshot
    )
    return _transaction_read_metadata(
        envelope,
        account=account,
        account_id=account_id,
        merchant=merchant,
        merchant_id=merchant_id,
        category=category,
        text=text,
        start=start,
        end=end,
        min_amount=min_amount,
        max_amount=max_amount,
        limit=limit,
        rows=page_transactions,
        snapshot=cursor_snapshot,
    )


def register_transaction_coarse_reads(mcp: FastMCP) -> None:
    """Register the standard operational transaction read."""
    register(
        mcp,
        transactions_coarse,
        "transactions",
        "Query operational transactions with exact cursor pagination. Filter "
        "by resolved account or merchant, date, category, amount, or text. Amounts use "
        "the accounting convention: negative = expense, positive = income; "
        "transfers exempt. Currency is named by summary.display_currency.",
        privacy_actor="transactions",
    )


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
async def transactions_annotate_coarse(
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


def register_transaction_coarse_writes(mcp: FastMCP) -> None:
    """Register the standard atomic transaction annotation batch."""
    register(
        mcp,
        transactions_annotate_coarse,
        "transactions_annotate",
        "Atomically add, edit, or delete stable-ID notes; declare complete tag "
        "and split states; or rename one tag globally. Every request is "
        "preflighted before any write; failure leaves the whole batch unchanged. "
        "Deleting notes or existing target state requires confirmation. Results "
        "retain request order and share one operation_id for audit inspection or "
        "system_audit_undo recovery.",
        privacy_actor="transactions_annotate",
    )


def _build_review_envelope() -> ResponseEnvelope[ReviewStatusPayload]:
    """Shared impl for the `review` tool and the deprecated `transactions_review` alias.

    Opens a short-lived read-only DB connection, calls ReviewService.status()
    (which queries all four review queues), and returns the envelope.
    """
    from moneybin.services.account_links_service import AccountLinksService
    from moneybin.services.categorization import CategorizationService
    from moneybin.services.investment_matching_service import InvestmentMatchingService
    from moneybin.services.merchant_links_service import MerchantLinksService
    from moneybin.services.review_service import ReviewService
    from moneybin.services.security_links_service import SecurityLinksService

    with get_database(read_only=True) as db:
        status = ReviewService(
            match_service=MatchingService(db=db),
            categorize_service=CategorizationService(db=db),
            account_links_service=AccountLinksService(db=db),
            merchant_links_service=MerchantLinksService(db=db),
            security_links_service=SecurityLinksService(db=db),
            investment_matching_service=InvestmentMatchingService(db=db),
        ).status()

    return build_envelope(
        data=ReviewStatusPayload(
            matches_pending=status.matches_pending,
            categorize_pending=status.categorize_pending,
            account_links_pending=status.account_links_pending,
            merchant_links_pending=status.merchant_links_pending,
            security_links_pending=status.security_links_pending,
            total=status.total,
            investment_matches_pending=status.investment_matches_pending,
        ),
        actions=[
            "Use reviews(kind='categorization') for the categorization queue",
            "Use reviews(kind='matches') for the matches queue",
            "Use reviews(kind='account_links') for the account-link queue",
            "Use reviews(kind='merchant_links') for the merchant-link queue",
            "Use reviews(kind='security_links') for the security-link queue",
        ],
    )


def review() -> ResponseEnvelope[ReviewStatusPayload]:
    """Return counts of pending reviews across all five queues.

    Orientation tool: call this to answer "what needs my attention?" in one call.
    Surfaces matches_pending, categorize_pending, account_links_pending,
    merchant_links_pending, and security_links_pending so the agent can decide
    which queue to drain first.
    For categorize, fetch items via ``transactions_categorize_pending``.
    For matches, fetch the queue via ``transactions_matches_pending`` and
    decide each pair with ``transactions_matches_set``.
    For account links, fetch the queue via ``accounts_links_pending`` and
    decide each group with ``accounts_links_set``.
    For merchant links, fetch the queue via ``merchants_links_pending`` and
    decide each group with ``merchants_links_set``.
    For security links, fetch the queue via
    ``investments_securities_links_pending`` and decide each group with
    ``investments_securities_links_set``.
    """
    return _build_review_envelope()


def transactions_review() -> ResponseEnvelope[ReviewStatusPayload]:
    """DEPRECATED: use `review` — removed after one minor release.

    Return counts of pending reviews across all four queues.
    Orientation tool: call this to decide which queue to drain first.
    Prefer the top-level ``review`` tool going forward.
    """
    return _build_review_envelope()


def transactions_matches_set(
    match_id: str,
    status: Literal["accepted", "rejected"],
) -> ResponseEnvelope[MatchSetPayload]:
    """Accept or reject one pending transaction match by id.

    Mutates app.match_decisions (sets match_status). Only a *pending* decision
    can be set. Re-asserting a decision's current status is an idempotent no-op;
    any cross-status transition on an already-decided match errors with
    recovery_actions (e.g. rejecting an already-accepted match). Reverse an
    accepted match via `moneybin transactions matches undo` (no MCP undo tool
    yet). Find ids with transactions_matches_pending.

    `transfers_retired` counts transfers the user had already accepted that this
    acceptance reversed: once one dedup component holds both of their legs they
    name the same physical transaction, which would double-count it in
    core.bridge_transfers. The pass walks every accepted transfer, so a count can
    include one an earlier decision had already invalidated and this call merely
    found — it reports what was reversed, not what this accept broke. Always 0 on
    a rejection. A non-zero count undoes a decision the user made — report it and
    point at `system_audit_undo` rather than treating the accept as clean.

    Read `match_status` rather than assuming `status` held: that same pass walks
    every accepted transfer including this row, so an accept that loses the
    earliest-decided-first tiebreak comes back `reversed`. The request was
    refused; the standing transfer keeps the component.

    Args:
        match_id: The match decision id (from transactions_matches_pending).
        status: 'accepted' folds the pair via dedup; 'rejected' keeps both and
            prevents re-proposal.
    """
    with get_database(read_only=False) as db:
        outcome = MatchingService(db).set_status(match_id, status=status, actor="mcp")
    actions = ["Use reviews(kind='matches') to review remaining pending matches"]
    if outcome.match_status == "reversed":
        # Keyed on the committed status, not the requested one: `undo` calls
        # MatchDecisionsRepo.reverse(), which refuses anything but an
        # accepted/rejected row. Offering it here would point the agent at the
        # one command certain to raise in precisely this outcome.
        actions.append(
            f"This decision committed as 'reversed', not '{status}' — there is "
            "nothing to undo; see what stands with system_audit() and re-read "
            "the queue with reviews(kind='matches')"
        )
    else:
        actions.append(
            "Run `moneybin transactions matches undo <match_id>` (CLI) to "
            "reverse an accepted match — there is no MCP undo tool yet"
        )
    if outcome.transfers_retired:
        # Most urgent first, and ahead of the undo above because that one
        # reverses this row only: it cannot restore the *other* transfer this
        # call retired, which is the one the user is about to find missing.
        actions.insert(
            0,
            f"This accept retired {outcome.transfers_retired} previously "
            "accepted transfer(s) — inspect with system_audit(), "
            "restore with system_audit_undo() if that was wrong, then "
            "refresh_run(steps=['match']) to re-propose over the legs the "
            "reversal freed",
        )
    return build_envelope(
        data=MatchSetPayload(
            match_id=match_id,
            match_status=outcome.match_status,
            transfers_retired=outcome.transfers_retired,
        ),
        actions=actions,
    )


def transactions_matches_pending(
    match_type: Literal["dedup", "transfer"] | None = None,
    limit: int = 50,
) -> ResponseEnvelope[MatchesPendingPayload]:
    """List pending transaction matches awaiting accept/reject.

    Returns pair decisions (match_id, type, confidence, the two source ids).
    app.match_decisions carries no descriptions/amounts; the confidence score
    and match type are the decision signal. Use transactions_matches_set to
    accept or reject one. ``summary.has_more`` indicates whether more pending
    matches exist beyond ``limit``.

    Args:
        match_type: Filter to 'dedup' or 'transfer'. Default None returns both.
        limit: Maximum rows (default 50).
    """
    with get_database(read_only=True) as db:
        svc = MatchingService(db)
        rows = svc.get_pending(match_type=match_type, limit=limit)
        total = svc.count_pending(match_type=match_type)
        # Count groups over the FULL pending queue (not just this page) so the
        # agent sees the true N-way cluster total even when has_more is true.
        # Pass the caller's filter through so the count matches the returned rows
        # (a transfer-scoped call reports 0 dedup groups, not the whole queue).
        n_dedup_groups = svc.count_pending_dedup_groups(match_type=match_type)

    return matches_pending_envelope(
        rows,
        total_count=total,
        n_dedup_groups=n_dedup_groups,
        actions=[
            "Use reviews_decide with kind='match' to accept or reject a match",
            "Group rows by component_key to review all edges of one N-way dedup "
            "cluster together",
            "For a terminal view of this same queue, the CLI equivalent is "
            "`moneybin transactions matches pending`",
        ],
    )


def transactions_matches_history(
    limit: int = 20,
    match_type: Literal["dedup", "transfer"] | None = None,
) -> ResponseEnvelope[MatchesHistoryPayload]:
    """Recent match decisions (accepted/rejected/reversed), newest first.

    Args:
        limit: Maximum rows (default 20).
        match_type: Filter to 'dedup' or 'transfer'. Default None returns both.
    """
    with get_database(read_only=True) as db:
        rows = MatchingService(db).get_log(limit=limit, match_type=match_type)
    return matches_history_envelope(
        rows,
        actions=["Use reviews(kind='matches') for the active queue"],
    )


def transactions_matches_run() -> ResponseEnvelope[MatchRunPayload]:
    """Run the matcher (dedup + transfer detection) over existing transactions.

    Operator-territory: a granular alternative to refresh_run. Writes new pending
    rows to app.match_decisions; review them with transactions_matches_pending and
    finalize each with transactions_matches_set. Does not auto-accept. Reverse an
    accepted match via `moneybin transactions matches undo` (no MCP undo tool yet).

    `transfers_retired` counts transfers the user had already accepted that this
    run reversed, because one dedup component now holds both of their legs and
    they name the same physical transaction. It is independent of the three
    match counts — a run that finds nothing can still retire transfers — so do
    not read `auto_merged=0` as "nothing changed". A non-zero count undoes a
    decision the user made: report it and point at `system_audit_undo`.
    """
    from moneybin.matching.engine import MatchRunError

    with get_database(read_only=False) as db:
        try:
            result = MatchingService(db).run(actor="mcp")
        except MatchRunError as exc:
            if not exc.partial.has_durable_writes:
                raise
            # The tiers persist as they go and the reconciliation commits before
            # the tiers that can fail, so this exception is the only thing that
            # still knows what landed — merges that suppress a duplicate side,
            # and reversals that undo a decision the user made. Letting it
            # through as a bare crash loses both, and an agent cannot see either
            # any other way.
            committed: list[str] = []
            if exc.partial.has_matches:
                committed.append(f"committing {exc.partial.summary().lower()}")
            if exc.partial.transfers_retired:
                committed.append(
                    f"reversing {exc.partial.transfers_retired} previously "
                    "accepted transfer(s)"
                )
            # The cause stays local. Everything downstream of the tiers is
            # DuckDB and repository work, so it carries binder text, file
            # paths, and column or row values verbatim — the wrong side of an
            # MCP boundary (`.claude/rules/security.md`). The counts are counts,
            # so they cross.
            # Frames, not the message: a traceback's last line is
            # `<Type>: <str(exc)>`, so `exc_info` puts the same binder text and
            # row values the envelope withholds into the log — which AGENTS.md
            # covers with no local carve-out. Every other failure log in the
            # matcher path reads this way.
            logger.error(
                f"Matching failed during matches_run at "
                f"{exception_origin(exc.__cause__ or exc)}"
            )
            raise UserError(
                f"Matching failed after {' and '.join(committed)}; "
                "see the local logs for the cause",
                code=error_codes.REFRESH_MATCH_FAILED,
                recovery_actions=[
                    RecoveryAction(
                        tool="system_audit",
                        arguments={},
                        rationale=(
                            "The run committed decisions before it failed; list "
                            "the operation to see what landed"
                            + (
                                " and restore it with system_audit_undo."
                                if exc.partial.transfers_retired
                                # Undo refuses an outcome nothing reversed, so
                                # naming it here would send the agent at a route
                                # that cannot apply.
                                else "."
                            )
                        ),
                        confidence="suggested",
                        idempotent=True,
                    )
                ],
            ) from exc
    actions = ["Use reviews(kind='matches') to review proposed matches"]
    if result.transfers_retired:
        # Ahead of the review hint: that one is routine housekeeping, this one
        # says a decision the user already made was undone.
        actions.insert(
            0,
            f"This run retired {result.transfers_retired} previously accepted "
            "transfer(s) — inspect with system_audit(), restore with "
            "system_audit_undo() if that was wrong",
        )
    return build_envelope(
        data=MatchRunPayload(
            auto_merged=result.auto_merged,
            pending_review=result.pending_review,
            pending_transfers=result.pending_transfers,
            transfers_retired=result.transfers_retired,
        ),
        actions=actions,
    )


_LEGACY_INTERNAL_CALLBACKS = (
    transactions_get,
    review,
    transactions_matches_set,
    transactions_matches_pending,
    transactions_matches_history,
)


def register_transactions_tools(mcp: FastMCP) -> None:
    """Register the standard operational transaction boundaries."""
    register_transaction_coarse_reads(mcp)
    register_transaction_coarse_writes(mcp)
