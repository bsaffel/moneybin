"""Privacy namespace tools — AI consent ledger.

Tools:
    - privacy             — active grants + configured backend, or the privacy log
    - privacy_consent_set — grant or revoke consent for AI feature categories

These tools record and report consent. Enforcement lives in
``moneybin.mcp.sharing_consent`` (apps connected over a network) and
``moneybin.mcp.pdf_disclosure`` (PDF content).
"""

from __future__ import annotations

import asyncio
import shlex
from contextlib import nullcontext
from typing import Annotated, Literal, cast

from fastmcp import FastMCP
from pydantic import Field, JsonValue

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
from moneybin.mcp.sharing_consent import refuse_grant_from_network_caller
from moneybin.privacy.classified_envelope import build_classified_envelope
from moneybin.privacy.consent import ConsentMode
from moneybin.privacy.disclosure import known_host_names
from moneybin.privacy.log import (
    MAX_LOG_ROWS,
    read_privacy_events_page,
)
from moneybin.privacy.payloads.consent import (
    ConsentGrantRow,
    ConsentSetPayload,
    PrivacyCoarsePayload,
    PrivacyLogRow,
    PrivacyLogView,
    PrivacyStatusView,
)
from moneybin.privacy.revocation import (
    RemoteWithdrawalPartialError,
    RemoteWithdrawalReceipt,
    bind_remote_withdrawal,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import (
    KeysetPosition,
    decode_keyset_cursor,
    encode_keyset_cursor,
)
from moneybin.services.consent_service import (
    SHARING_CATEGORY,
    ConsentService,
    ConsentTargetPlan,
    ConsentTargetResult,
)
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.remote_access.withdrawal import withdraw_remote_access
from moneybin.temporal import format_utc
from moneybin.vocabulary import ConsentFeatureCategory


def _privacy_position(cursor: str | None) -> KeysetPosition | None:
    """Decode and type-check one log-view cursor before reading JSONL data."""
    if cursor is None:
        return None
    try:
        position = decode_keyset_cursor(
            cursor,
            namespace="privacy.log",
            scope={"filters": {}, "view": "log"},
        )
        if len(position.snapshot) != 2 or not all(
            isinstance(value, str) for value in (*position.snapshot, *position.after)
        ):
            raise ValueError("invalid privacy keyset shape")
        snapshot = cast(str, position.snapshot[0])
        after = cast(str, position.after[0])
        snapshot_digest = cast(str, position.snapshot[1])
        after_digest = cast(str, position.after[1])
        if (
            len(snapshot) != 32
            or len(after) != 32
            or any(character not in "0123456789abcdef" for character in snapshot)
            or any(character not in "0123456789abcdef" for character in after)
            or after > snapshot
            or len(snapshot_digest) != 64
            or snapshot_digest != after_digest
            or any(character not in "0123456789abcdef" for character in snapshot_digest)
        ):
            raise ValueError("invalid privacy event identity")
        return position
    except ValueError as exc:
        raise UserError(
            "Invalid privacy pagination cursor.",
            code=error_codes.PRIVACY_CURSOR_INVALID,
        ) from exc


def _privacy_coarse_envelope(
    data: PrivacyStatusView | PrivacyLogView,
    *,
    total_count: int,
    returned_count: int,
    next_cursor: str | None = None,
    actions: list[str] | None = None,
) -> ResponseEnvelope[PrivacyCoarsePayload]:
    """Build and redact one dynamically classified privacy view."""
    return build_classified_envelope(
        data,
        total_count=total_count,
        returned_count=returned_count,
        next_cursor=next_cursor,
        actions=actions,
        has_more=next_cursor is not None,
    )


@mcp_tool(
    domain="privacy",
    dynamic_classification=True,
    maximum_sensitivity=Sensitivity.LOW,
)
def privacy_coarse(
    view: Literal["status", "log"] = "status",
    limit: Annotated[int, Field(strict=True, ge=1, le=MAX_LOG_ROWS)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[PrivacyCoarsePayload]:
    """Read consent status or a deterministic page of privacy-log events."""
    if view == "status":
        if limit != 100 or cursor is not None:
            raise UserError(
                "Privacy status does not accept pagination overrides.",
                code=error_codes.PRIVACY_PAGINATION_NOT_ALLOWED,
            )
        with get_database(read_only=True) as db:
            status = ConsentService(db).status()
        data = PrivacyStatusView(
            default_backend=status.default_backend,
            consent_policy=status.consent_policy,
            active_grants=[
                ConsentGrantRow(
                    feature_category=grant.feature_category,
                    backend=grant.backend,
                    consent_mode=grant.consent_mode.value,
                    granted_at=format_utc(grant.granted_at),
                    recipient_kind=grant.recipient_kind,
                    approved_via=grant.approved_via,
                    terms_version=grant.terms_version,
                )
                for grant in status.active_grants
            ],
        )
        return _privacy_coarse_envelope(
            data,
            total_count=len(data.active_grants),
            returned_count=len(data.active_grants),
            actions=["Use privacy_consent_set(state='granted') to add consent"],
        )

    position = _privacy_position(cursor)
    try:
        page = read_privacy_events_page(
            {},
            limit=limit,
            snapshot_event_id=(
                cast(str, position.snapshot[0]) if position is not None else None
            ),
            after_event_id=(
                cast(str, position.after[0]) if position is not None else None
            ),
            snapshot_total=position.total if position is not None else None,
            legacy_digest=(
                cast(str, position.snapshot[1]) if position is not None else None
            ),
        )
    except ValueError as exc:
        raise UserError(
            "Invalid privacy pagination cursor.",
            code=error_codes.PRIVACY_CURSOR_INVALID,
        ) from exc
    rows = [PrivacyLogRow.from_event(event) for event in page.events]
    next_cursor = (
        encode_keyset_cursor(
            namespace="privacy.log",
            scope={"filters": {}, "view": "log"},
            snapshot=(page.snapshot_event_id, page.legacy_digest),
            after=(
                cast(str, page.events[-1]["event_id"]),
                page.legacy_digest,
            ),
            total=page.total_count,
        )
        if page.has_more and page.events and page.snapshot_event_id is not None
        else None
    )
    actions = (
        [f"Continue with privacy(view='log', limit={limit}, cursor={next_cursor!r})"]
        if next_cursor is not None
        else []
    )
    return _privacy_coarse_envelope(
        PrivacyLogView(events=rows),
        total_count=page.total_count,
        returned_count=len(rows),
        next_cursor=next_cursor,
        actions=actions,
    )


def register_privacy_coarse_reads(mcp: FastMCP) -> None:
    """Register the standard privacy read."""
    register(
        mcp,
        privacy_coarse,
        "privacy",
        "Read active AI consent status or exact, cursor-paginated privacy log "
        "events. Privacy status does not accept pagination arguments.",
        privacy_actor="privacy",
    )


def _consent_binding(plan: ConsentTargetPlan) -> ConfirmationBinding:
    """Bind exact effective consent categories, backend, and before-state."""
    before = [
        {
            "grant_id": grant.grant_id,
            "feature_category": grant.feature_category,
            "backend": grant.backend,
            "consent_mode": grant.consent_mode.value,
            "granted_at": grant.granted_at.isoformat(),
            "revoked_at": (
                grant.revoked_at.isoformat() if grant.revoked_at is not None else None
            ),
        }
        for grant in plan.before
    ]
    arguments: dict[str, JsonValue] = {
        "categories": list(plan.categories),
        "state": plan.state,
        "backend": plan.backend,
        "mode": plan.mode.value if plan.mode is not None else None,
        "before_state": cast(JsonValue, before),
    }
    return ConfirmationBinding(
        arguments=arguments,
        resolved_ids=tuple(grant.grant_id for grant in plan.before),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="privacy_consent_set",
        blast_radius={
            "categories": len(plan.categories),
            "changed_grants": len(plan.changed_categories),
            "revoked_grants": (
                len(plan.changed_categories) if plan.state == "revoked" else 0
            ),
        },
    )


def _preview_consent_targets(
    categories: list[str],
    *,
    state: Literal["granted", "revoked"],
    backend: str | None,
    mode: ConsentMode,
) -> ConsentTargetPlan:
    """Preflight one consent batch on a read-only connection."""
    with get_database(read_only=True) as db:
        return ConsentService(db).plan_targets(
            categories,
            state=state,
            backend=backend,
            mode=mode,
        )


def _apply_consent_targets(
    plan: ConsentTargetPlan,
    *,
    operation_id: str,
    grant: ConfirmationGrant | None,
    expected_binding: ConfirmationBinding,
) -> ConsentTargetResult:
    """Revalidate and apply one consent batch through the shared service."""
    with get_database(read_only=False) as db:
        service = ConsentService(db)

        def verify(live: ConsentTargetPlan) -> None:
            binding = _consent_binding(live)
            if grant is not None:
                grant.verify(binding)
            elif binding.canonical_bytes() != expected_binding.canonical_bytes():
                raise UserError(
                    "Consent state changed after preflight.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        return service.apply_targets(
            plan,
            actor="mcp.privacy_consent_set",
            operation_id=operation_id,
            verify=verify,
        )


@mcp_tool(
    domain="privacy",
    read_only=False,
    destructive=True,
    idempotent=True,
)
async def privacy_consent_set_coarse(
    categories: list[ConsentFeatureCategory],
    state: Literal["granted", "revoked"],
    backend: str | None = None,
    mode: Literal["persistent", "one-time"] = "persistent",
    confirmation_token: str | None = None,
) -> ResponseEnvelope[ConsentSetPayload]:
    """Atomically declare consent granted or revoked for feature categories."""
    if state == "granted":
        refuse_grant_from_network_caller()
    if state == "revoked" and mode != "persistent":
        raise UserError(
            "mode is only valid when granting consent.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if confirmation_token is not None and state != "revoked":
        raise UserError(
            "confirmation_token is only valid for consent revocation.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    receipt = (
        await _withdraw_remote_consent(list(categories), backend)
        if state == "revoked"
        else None
    )
    try:
        with bind_remote_withdrawal(receipt) if receipt is not None else nullcontext():
            return await _set_consent_targets(
                categories, state, backend, mode, confirmation_token
            )
    except asyncio.CancelledError as exc:
        if receipt is None or not receipt.withdrawn:
            raise
        raise exc from RemoteWithdrawalPartialError()
    except UserError as exc:
        if receipt is None or not receipt.withdrawn:
            raise
        raise UserError(
            "Remote access withdrawn; " + exc.message,
            code=exc.code,
            hint=exc.hint,
            details=exc.details,
            recovery_actions=exc.recovery_actions,
        ) from None
    except Exception:
        if receipt is None or not receipt.withdrawn:
            raise
        raise UserError(
            "Remote access withdrawn; consent ledger update could not be verified.",
            code=error_codes.INFRA_UNCLASSIFIED_ERROR,
            hint="Remote access remains withdrawn. Inspect the consent ledger locally.",
        ) from None


async def _withdraw_remote_consent(
    categories: list[str], backend: str | None
) -> RemoteWithdrawalReceipt | None:
    """Obtain owner approval outside the DB before profile-wide withdrawal."""
    settings = get_settings()
    remote = settings.mcp.remote
    normalized = sorted(category.strip() for category in categories)
    if SHARING_CATEGORY not in normalized:
        return None
    if all(
        value is None
        for value in (
            remote.resource_url,
            remote.identity_issuer,
            remote.owner_subject,
            remote.state_dir,
        )
    ):
        await withdraw_remote_access(settings.profile, remote)
        return None
    if len(set(normalized)) != len(normalized):
        raise UserError(
            "Each consent category may appear only once.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    for category in normalized:
        ConsentService.validate_category(category)
    resolved_backend, kind = ConsentService.resolve_revocation_target(backend)
    target = ["--backend", resolved_backend]
    if kind == "ai_host":
        name = resolved_backend.removeprefix("remote:")
        target = ["--recipient", name] if name in known_host_names() else []
    binding = ConfirmationBinding(
        arguments={
            "categories": cast(JsonValue, normalized),
            "backend": resolved_backend,
            "withdraw_all_profile_remote_access": True,
        },
        resolved_ids=(),
        actor="mcp",
        profile=settings.profile,
        authorization_context="local-profile",
        operation_kind="privacy_remote_withdrawal",
        blast_radius={"profile_remote_deployments": 1},
    )
    grant = await grant_confirmation_or_raise(
        binding=binding,
        message="Withdraw ALL remote MCP access for this MoneyBin profile before opening the consent ledger? Remote access stays withdrawn if the ledger is locked or you cancel its later update.",
        confirmation_token=None,
        elicitation_only=True,
        cli_equivalent=shlex.join([
            "moneybin",
            "--profile",
            settings.profile,
            "privacy",
            "revoke",
            SHARING_CATEGORY,
            *target,
        ])
        if target
        else None,
        cli_note=(
            "That command withdraws all profile remote access and updates only mcp-data-sharing for this recipient. Review other requested categories separately."
            if target
            else None
        ),
    )
    grant.verify(binding)
    return await withdraw_remote_access(settings.profile, remote)


async def _set_consent_targets(
    categories: list[ConsentFeatureCategory],
    state: Literal["granted", "revoked"],
    backend: str | None,
    mode: Literal["persistent", "one-time"],
    confirmation_token: str | None,
) -> ResponseEnvelope[ConsentSetPayload]:
    """Retain the existing exact-ledger confirmation and transaction boundary."""
    operation_id = current_operation_id()
    plan = await asyncio.to_thread(
        _preview_consent_targets,
        list(categories),
        state=state,
        backend=backend,
        mode=ConsentMode(mode),
    )
    if confirmation_token is not None and state != "revoked":
        raise UserError(
            "confirmation_token is only valid for consent revocation.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if not plan.changed and confirmation_token is None:
        raise UserError(
            "Every consent category already has its requested state.",
            code=error_codes.MUTATION_NOTHING_TO_DO,
        )
    binding = _consent_binding(plan)
    grant: ConfirmationGrant | None = None
    if state == "revoked":
        grant = await grant_confirmation_or_raise(
            binding=binding if confirmation_token is None else None,
            message=(
                "Revoke consent for these exact feature categories and backend? "
                "The retained audit ledger can be inspected with system_audit."
            ),
            confirmation_token=confirmation_token,
        )
    result = await asyncio.to_thread(
        _apply_consent_targets,
        plan,
        operation_id=operation_id,
        grant=grant,
        expected_binding=binding,
    )
    return build_envelope(
        data=ConsentSetPayload(
            categories=list(result.plan.categories),
            state=result.plan.state,
            backend=result.plan.backend,
            consent_mode=(
                result.plan.mode.value if result.plan.mode is not None else None
            ),
            effective_categories=list(result.effective_categories),
            operation_id=operation_id,
        ),
        actions=["Use privacy(view='status') to inspect active consent"],
    )


def register_privacy_coarse_writes(mcp: FastMCP) -> None:
    """Register the standard declarative consent batch."""
    register(
        mcp,
        privacy_consent_set_coarse,
        "privacy_consent_set",
        "Atomically grant or revoke consent for one or more feature categories. "
        "Grant is runtime non-destructive and idempotent; revoke confirms the "
        "exact normalized category set, backend, actor, profile, and live grants.",
        privacy_actor="privacy_consent_set",
        input_schema_extra={
            "allOf": [
                {
                    "if": {
                        "properties": {"state": {"const": "revoked"}},
                        "required": ["state"],
                    },
                    "then": {
                        "not": {"anyOf": [{"required": ["mode"]}]},
                    },
                },
                {
                    "if": {
                        "properties": {"state": {"const": "granted"}},
                        "required": ["state"],
                    },
                    "then": {
                        "not": {
                            "anyOf": [{"required": ["confirmation_token"]}],
                        },
                    },
                },
            ]
        },
    )


def register_privacy_tools(mcp: FastMCP) -> None:
    """Register the standard privacy read and consent boundaries."""
    register_privacy_coarse_reads(mcp)
    register_privacy_coarse_writes(mcp)
