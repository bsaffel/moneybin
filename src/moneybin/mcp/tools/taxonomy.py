"""Normalized category and merchant taxonomy boundaries."""

from __future__ import annotations

import asyncio
import json
from typing import Literal, cast, get_type_hints

from fastmcp import FastMCP
from pydantic import JsonValue, StrictBool

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import RecoveryAction, UserError
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import require_no_pending_input
from moneybin.mcp.filters import LimitFilter
from moneybin.mcp.remote.context import confirmation_context
from moneybin.mcp.sharing_consent import require_remembered_write_consent
from moneybin.privacy.metadata import (
    classified_value,
    mapping_value,
    public_literal,
    sequence_value,
)
from moneybin.privacy.payloads.categories import CategoryRow, MerchantRow
from moneybin.privacy.payloads.taxonomy import (
    TaxonomyCategoriesView,
    TaxonomyCoarsePayload,
    TaxonomyMerchantsView,
    TaxonomySetPayload,
    TaxonomyStateResult,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import (
    KeysetPosition,
    paginate_keyset_from_tail,
    read_cursor,
    validate_tail_position,
)
from moneybin.protocol.write_contracts import (
    CategoryStateRequest,
    MerchantStateRequest,
    SourceCategoryStateRequest,
    TaxonomyStateRequest,
)
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization.applier import (
    CategoryStateTarget,
    MerchantStateTarget,
    SourceCategoryStateTarget,
    TaxonomyStateTarget,
    TaxonomyTargetPlan,
)
from moneybin.services.mutation_context import current_operation_id

_TAXONOMY_TOOL = "taxonomy"


def _taxonomy_scope(
    view: Literal["categories", "merchants"],
    filters: dict[str, object],
) -> dict[str, object]:
    """Return the complete canonical taxonomy cursor scope."""
    return {"view": view, **filters}


def _taxonomy_position(
    cursor: str | None,
    *,
    view: Literal["categories", "merchants"],
    filters: dict[str, object],
) -> KeysetPosition | None:
    """Decode and type-check a stable-ID taxonomy cursor."""
    return read_cursor(
        cursor,
        namespace=_TAXONOMY_TOOL,
        scope=_taxonomy_scope(view, filters),
        invalid=UserError(
            "Invalid taxonomy pagination cursor.",
            code=error_codes.TAXONOMY_CURSOR_INVALID,
        ),
        check=lambda position: validate_tail_position(position, key_length=1),
    )


def _contains_query(values: tuple[str | None, ...], query: str | None) -> bool:
    """Return whether any projected field contains the normalized query."""
    if query is None:
        return True
    return any(query in value.casefold() for value in values if value is not None)


def _category_rows(
    service: CategorizationService,
    *,
    include_inactive: bool,
    query: str | None,
) -> list[CategoryRow]:
    """Return the matching categories in id order."""
    rows = service.queries.get_all_categories(
        include_inactive=include_inactive
    ).categories
    selected = [
        row
        for row in rows
        if _contains_query(
            (
                row.category_id,
                row.category,
                row.subcategory,
                row.description,
            ),
            query,
        )
    ]
    return sorted(selected, key=lambda row: row.category_id)


def _merchant_rows(
    service: CategorizationService,
    *,
    query: str | None,
) -> list[MerchantRow]:
    """Return the matching merchants in id order."""
    rows = service.queries.list_merchants().merchants
    selected = [
        row
        for row in rows
        if _contains_query(
            (
                row.merchant_id,
                row.raw_pattern,
                row.match_type,
                row.canonical_name,
                row.category,
                row.subcategory,
            ),
            query,
        )
    ]
    return sorted(selected, key=lambda row: row.merchant_id)


def _taxonomy_row_key(row: CategoryRow | MerchantRow) -> tuple[str]:
    """Return the stable identifier used by taxonomy pagination."""
    return (row.category_id if isinstance(row, CategoryRow) else row.merchant_id,)


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.MEDIUM)
def taxonomy(
    view: Literal["categories", "merchants"] = "categories",
    include_inactive: StrictBool = False,
    query: str | None = None,
    limit: LimitFilter = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[TaxonomyCoarsePayload]:
    """Read category taxonomy or merchant mappings with exact pagination."""
    if view == "merchants" and include_inactive:
        raise UserError(
            "include_inactive is only valid for the categories view.",
            code=error_codes.TAXONOMY_INCLUDE_INACTIVE_NOT_ALLOWED,
        )
    canonical_query = query.casefold().strip() if query is not None else None
    filters: dict[str, object] = {
        "include_inactive": bool(include_inactive),
        "query": canonical_query,
    }
    position = _taxonomy_position(cursor, view=view, filters=filters)

    with get_database(read_only=True) as db:
        service = CategorizationService(db)
        if view == "categories":
            rows = _category_rows(
                service,
                include_inactive=bool(include_inactive),
                query=canonical_query,
            )
            page, next_cursor, total_count = paginate_keyset_from_tail(
                rows,
                limit=limit,
                key_of=_taxonomy_row_key,
                namespace=_TAXONOMY_TOOL,
                scope=_taxonomy_scope(view, filters),
                position=position,
            )
            payload: TaxonomyCoarsePayload = TaxonomyCategoriesView(rows=page)
        else:
            rows = _merchant_rows(service, query=canonical_query)
            page, next_cursor, total_count = paginate_keyset_from_tail(
                rows,
                limit=limit,
                key_of=_taxonomy_row_key,
                namespace=_TAXONOMY_TOOL,
                scope=_taxonomy_scope(view, filters),
                position=position,
            )
            payload = TaxonomyMerchantsView(rows=page)

    maintenance = public_literal(
        "Use taxonomy_set with kind='category' to maintain this taxonomy"
        if view == "categories"
        else "Use taxonomy_set with kind='merchant' to maintain this taxonomy"
    )
    envelope = build_envelope(
        data=payload,
        has_more=next_cursor is not None,
        total_count=total_count,
        returned_count=len(page),
        next_cursor=next_cursor,
        actions=[cast(str, maintenance.value)],
    )
    envelope.metadata_disclosures = {"actions": sequence_value([maintenance])}
    return envelope


def _to_taxonomy_target(request: TaxonomyStateRequest) -> TaxonomyStateTarget:
    """Translate one strict transport request to the service target."""
    if isinstance(request, CategoryStateRequest):
        return CategoryStateTarget(
            state=request.state,
            category_id=request.category_id,
            category=request.category,
            subcategory=request.subcategory,
            description=request.description,
            force=bool(request.force),
        )
    if isinstance(request, SourceCategoryStateRequest):
        return SourceCategoryStateTarget(
            state=request.state,
            source_type=request.source_type,
            source_origin=request.source_origin,
            source_category_code=request.source_category_code,
            source_subcategory_code=request.source_subcategory_code,
            category_id=request.category_id,
            category=request.category,
            subcategory=request.subcategory,
        )
    return MerchantStateTarget(
        state=request.state,
        merchant_id=request.merchant_id,
        raw_pattern=request.raw_pattern,
        canonical_name=request.canonical_name,
        match_type=request.match_type,
        category=request.category,
        subcategory=request.subcategory,
        # An explicit null clears a category; a pattern or name has no null to set.
        omitted=frozenset(
            field
            for field in (
                "raw_pattern",
                "canonical_name",
                "match_type",
                "category",
                "subcategory",
            )
            if field not in request.model_fields_set
            or (
                field in {"raw_pattern", "canonical_name"}
                and getattr(request, field) is None
            )
        ),
    )


def _taxonomy_binding(
    items: list[TaxonomyStateRequest],
    plan: TaxonomyTargetPlan,
) -> ConfirmationBinding:
    """Bind the exact ordered request and complete resolved before-state."""
    before_state = json.loads(
        json.dumps(
            [
                {
                    "row": item.before_state,
                    "usage": item.usage,
                    "effective_usage": item.effective_usage,
                    "cascade_before": (
                        [
                            {
                                "store": group.store,
                                "rows": [
                                    {
                                        "target_id": row.target_id,
                                        "before_state": row.before_state,
                                    }
                                    for row in group.rows
                                ],
                            }
                            for group in item.category_delete.references
                        ]
                        if item.category_delete is not None
                        else []
                    ),
                }
                for item in plan.items
            ],
            default=str,
            separators=(",", ":"),
        )
    )
    arguments: dict[str, JsonValue] = {
        # An omitted merchant field is kept and a null one cleared, so the two
        # must not bind alike.
        "items": [
            cast(JsonValue, item.model_dump(mode="json", exclude_unset=True))
            for item in items
        ],
        "before_state": cast(JsonValue, before_state),
    }
    resolved_ids: list[str] = []
    for request, planned in zip(items, plan.items, strict=True):
        for value in (
            planned.target_id,
            request.merchant_id
            if isinstance(request, MerchantStateRequest)
            else request.category_id,
            # A by-name mapping's destination: it must not re-resolve unseen.
            planned.source_term.category_id
            if planned.source_term is not None
            else None,
        ):
            if value is not None and value not in resolved_ids:
                resolved_ids.append(value)
    return ConfirmationBinding(
        arguments=arguments,
        resolved_ids=tuple(resolved_ids),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context=confirmation_context(),
        operation_kind="taxonomy_set",
        blast_radius={
            "targets": len(items),
            "changed_targets": len(plan.changed),
            "explicit_hard_deletes": plan.explicit_hard_deletes,
            "cascade_hard_deletes": plan.cascade_hard_deletes,
            "hard_deletes": (plan.explicit_hard_deletes + plan.cascade_hard_deletes),
        },
    )


def _preview_taxonomy_targets(
    targets: list[TaxonomyStateTarget],
) -> TaxonomyTargetPlan:
    """Preflight one taxonomy batch on a read-only connection."""
    with get_database(read_only=True) as db:
        return CategorizationService(db).applier.plan_taxonomy_targets(targets)


def _apply_taxonomy_targets(
    items: list[TaxonomyStateRequest],
    targets: list[TaxonomyStateTarget],
    *,
    grant: ConfirmationGrant | None,
    expected_binding: ConfirmationBinding,
) -> list[TaxonomyStateResult]:
    """Revalidate and apply taxonomy targets on one write connection."""
    with get_database(read_only=False) as db:
        require_remembered_write_consent(db)
        service = CategorizationService(db)

        def verify(plan: TaxonomyTargetPlan) -> None:
            binding = _taxonomy_binding(items, plan)
            if grant is not None:
                grant.verify(binding)
            elif binding.canonical_bytes() != expected_binding.canonical_bytes():
                raise UserError(
                    "Taxonomy state changed after preflight.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        results = service.apply_taxonomy_targets(
            targets,
            actor="mcp",
            verify=verify,
        )
    return [
        TaxonomyStateResult(
            kind=result.kind,
            target_id=result.target_id,
            state=result.state,
            changed=result.changed,
            categorized=(
                result.source_mapping.categorized
                if result.source_mapping is not None
                else None
            ),
            recategorized=(
                result.source_mapping.recategorized
                if result.source_mapping is not None
                else None
            ),
        )
        for result in results
    ]


@mcp_tool(read_only=False, destructive=True, idempotent=True)
async def taxonomy_set(
    items: list[TaxonomyStateRequest],
    confirmation_token: str | None = None,
) -> ResponseEnvelope[TaxonomySetPayload]:
    """Atomically declare category, merchant, and source-category target states."""
    if not items:
        raise UserError(
            "items must contain at least one taxonomy target.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    targets = [_to_taxonomy_target(item) for item in items]
    plan = await asyncio.to_thread(_preview_taxonomy_targets, targets)
    binding = _taxonomy_binding(items, plan)
    if not plan.changed and confirmation_token is None:
        raise UserError(
            "Every taxonomy target already has its requested state.",
            code=error_codes.MUTATION_NOTHING_TO_DO,
        )
    grant: ConfirmationGrant | None = None
    if plan.destructive or confirmation_token is not None:
        grant = await grant_confirmation_or_raise(
            binding=binding if confirmation_token is None else None,
            message=(
                "Confirm this complete taxonomy batch. Hard-deleted category "
                "and merchant rows retain audit before-state and can be restored "
                "with system_audit_undo(operation_id)."
            ),
            confirmation_token=confirmation_token,
        )
    require_no_pending_input()
    results = await asyncio.to_thread(
        _apply_taxonomy_targets,
        items,
        targets,
        grant=grant,
        expected_binding=binding,
    )
    operation_id = current_operation_id()
    recovery = mapping_value({
        "tool": public_literal("system_audit_undo"),
        "arguments": mapping_value({
            "operation_id": classified_value(
                operation_id,
                contract_type=get_type_hints(TaxonomySetPayload, include_extras=True)[
                    "operation_id"
                ],
            )
        }),
        "rationale": public_literal("Restore the audited taxonomy mutation."),
        "confidence": public_literal("certain"),
        "idempotent": classified_value(
            False,
            contract_type=get_type_hints(TaxonomyStateResult, include_extras=True)[
                "changed"
            ],
        ),
    })
    envelope = build_envelope(
        data=TaxonomySetPayload(results=results, operation_id=operation_id),
        recovery_actions=[RecoveryAction.model_validate(recovery.value)],
    )
    envelope.metadata_disclosures = {"recovery_actions": sequence_value([recovery])}
    return envelope


def register_taxonomy_tools(mcp: FastMCP) -> None:
    """Register the standard taxonomy read and target-state boundaries."""
    register(
        mcp,
        taxonomy,
        "taxonomy",
        "Read categories or merchant mappings with deterministic filtering and "
        "exact cursor pagination.",
    )
    register(
        mcp,
        taxonomy_set,
        "taxonomy_set",
        "Atomically declare category, merchant, and imported category-term "
        "target states. Categories are present, inactive, or absent; merchant "
        "mappings present (with merchant_id, edited in place: fields you omit "
        "are kept) or absent; imported terms "
        "(kind='source_category', "
        "listed by reviews(kind='source_categories')) present, mapped to a "
        "category that may be one the same batch creates, ignored, or absent. "
        "A changed term re-categorizes its transactions at once; results report "
        "categorized and recategorized. Terms are stored in "
        "app.category_source_map; every write is audited and undone with "
        "system_audit_undo(operation_id=...). "
        "The tool advertises maximum destructive risk and confirms only batches "
        "containing a resolved hard delete.",
    )
