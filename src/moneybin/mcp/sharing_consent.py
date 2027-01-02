"""Consent before Medium or High data reaches an AI app over a network.

Contract: docs/specs/remote-consent-gate.md. The ``mcp_tool`` decorator opens one
``SharingGate`` per call and asks it before the tool runs and again before the
response leaves. ``stdio`` calls get no gate.
"""

from __future__ import annotations

import logging
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal, TypedDict

from fastmcp.server.dependencies import get_context

from moneybin import error_codes
from moneybin.database import Database, get_database
from moneybin.errors import RecoveryAction, UserError
from moneybin.mcp.remote.context import current_remote_context
from moneybin.privacy.authorization import DisclosureDeniedError
from moneybin.privacy.disclosure import AIHost, remote_host_for_recipient_name
from moneybin.privacy.metadata import classified_value, public_literal, sequence_value
from moneybin.privacy.sensitivity import Sensitivity, sensitivity_to_tier
from moneybin.privacy.sql_query import query_read_classes, query_read_tier
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.protocol.envelope import (
    ErrorDetail,
    ResponseEnvelope,
    build_envelope,
    build_error_envelope,
)
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService

if TYPE_CHECKING:
    from fastmcp import Context

logger = logging.getLogger(__name__)

SharingDecision = Literal["not_required", "allowed", "refused"]

# Refusals this module's rules author word for word, so they quote no stored value.
_CONTENT_FREE_CODES = frozenset({
    error_codes.PRIVACY_SHARING_CONSENT_REQUIRED,
    error_codes.PRIVACY_CONSENT_GRANT_NOT_ALLOWED,
})


class _SharingRefusal(TypedDict):
    code: Literal["privacy_sharing_consent_required"]
    message: str
    hint: str


class _ConsentRecovery(TypedDict):
    tool: Literal["privacy"]
    arguments: dict[str, Literal["status"]]
    rationale: str
    confidence: Literal["suggested"]
    idempotent: Literal[True]


class _WithheldReceipt(TypedDict):
    operation_id: str
    result_withheld: Literal[True]


@dataclass(frozen=True)
class VerifiedCaller:
    """The AI app the authentication layer verified, by its known-host id."""

    app: str


def _verified_caller(ctx: Context | None) -> VerifiedCaller | None:
    """Only the authenticated callback binding identifies an app, never clientInfo."""
    del ctx
    remote = current_remote_context()
    if remote is None or remote.verified_host is None:
        return None
    return VerifiedCaller(remote.verified_host)


def _request_context() -> Context | None:
    try:
        return get_context()
    except RuntimeError:
        return None


def _transport(ctx: Context) -> str | None:
    return getattr(ctx, "transport", None)


@dataclass
class SharingGate:
    """One gated call: who is asking, what it read, and what was decided."""

    host: AIHost | None
    read_tier: Tier = Tier.LOW
    operation_id: str | None = None
    wrote: bool = False
    grant_id: str | None = None
    decision: SharingDecision | None = None

    @property
    def recipient_key(self) -> str | None:
        """The ledger key of the verified app, or None without one."""
        return self.host.recipient_key if self.host is not None else None

    def granted(self, db: Database | None = None) -> bool:
        """Read the ledger now; anything short of an active grant is False."""
        self.grant_id = None
        if self.host is None:
            return False
        try:
            if db is not None:
                grant = ConsentService(db).active_host_grant(
                    host=self.host, category=SHARING_CATEGORY
                )
            else:
                with get_database(read_only=True) as own:
                    grant = ConsentService(own).active_host_grant(
                        host=self.host, category=SHARING_CATEGORY
                    )
        except Exception as exc:  # an unreadable ledger must refuse, whatever raised
            logger.warning(f"Consent ledger unreadable: {type(exc).__name__}")
            return False
        self.grant_id = grant.grant_id if grant is not None else None
        return grant is not None

    def refusal(self) -> ResponseEnvelope[Any]:
        """The refusal envelope: no data, and nothing about what was withheld."""
        envelope = build_error_envelope(error=self.refusal_error(), sensitivity="low")
        context = current_remote_context()
        if context is None:
            return envelope
        canonical = (
            remote_host_for_recipient_name(context.verified_host)
            if context.verified_host
            else None
        )
        if self.host != canonical:
            return envelope
        # Only this gate's own release-authored strings and recipient table
        # are eligible. Never classify a tool's error by its code.
        document = envelope.to_dict()
        facts = {
            "error": classified_value(
                document["error"],
                contract_type=Annotated[_SharingRefusal, DataClass.AGGREGATE],
            ),
            "data": sequence_value([]),
        }
        if "recovery_actions" in document:
            facts["recovery_actions"] = classified_value(
                document["recovery_actions"],
                contract_type=Annotated[list[_ConsentRecovery], DataClass.AGGREGATE],
            )
        envelope.metadata_disclosures = facts
        return envelope

    def refusal_error(self) -> UserError:
        """Why the call was refused and what the person can do."""
        if self.host is None:
            return UserError(
                "This needs the person's consent to share financial data, and "
                "MoneyBin cannot verify which AI app is asking.",
                code=error_codes.PRIVACY_SHARING_CONSENT_REQUIRED,
                hint=(
                    "No consent can cover a connection without a verified "
                    "sign-in. The person can use the `moneybin` command or an AI "
                    "app on the same computer."
                ),
            )
        return UserError(
            f"{self.host.display_name or self.host.name} does not have the "
            "person's consent to receive financial data.",
            code=error_codes.PRIVACY_SHARING_CONSENT_REQUIRED,
            hint=(
                f"To allow it, the person can run `moneybin privacy grant "
                f"{SHARING_CATEGORY} --recipient {self.host.name}` in their own "
                "terminal; an agent cannot grant it."
            ),
            recovery_actions=[
                RecoveryAction(
                    tool="privacy",
                    arguments={"view": "status"},
                    rationale=(
                        "Shows whether the grant is active once the person has "
                        "run the command in the hint; then repeat the call."
                    ),
                    confidence="suggested",
                    idempotent=True,
                )
            ],
        )

    def _withheld_error(self, error: ErrorDetail) -> ResponseEnvelope[Any]:
        """Keep a failure's code; its text can quote stored values."""
        return build_error_envelope(
            error=UserError(
                "The call failed. MoneyBin withholds the details until the person "
                "consents to share financial data with this AI app.",
                code=error.code,
                details=(
                    {"operation_id": self.operation_id}
                    if self.wrote and self.operation_id is not None
                    else None
                ),
            ),
            sensitivity="low",
        )

    def _withheld_write(self) -> ResponseEnvelope[Any]:
        """A committed write whose consent ended mid-call: say so, so nobody retries."""
        action = (
            "The operation finished; do not repeat it. Its result was withheld "
            "because consent to share financial data ended during the call."
        )
        envelope = build_envelope(
            data={"operation_id": self.operation_id, "result_withheld": True},
            sensitivity="low",
            classes_returned=["record_id"],
            actions=[action],
        )
        if self.operation_id is not None:
            envelope.metadata_disclosures = {
                "data": classified_value(
                    envelope.data,
                    contract_type=Annotated[_WithheldReceipt, DataClass.RECORD_ID],
                ),
                "actions": sequence_value([public_literal(action)]),
            }
        return envelope

    def release(self, envelope: ResponseEnvelope[Any]) -> ResponseEnvelope[Any]:
        """Decide one finished response; call immediately before it leaves."""
        error = envelope.error
        if error is not None and error.code in _CONTENT_FREE_CODES:
            self.decision = "refused"
            # Query guards raise a UserError, so the decorator rebuilds the
            # envelope without its evidence. Restore only the exact refusal.
            if (
                current_remote_context() is not None
                and error.code == error_codes.PRIVACY_SHARING_CONSENT_REQUIRED
                and envelope.metadata_disclosures is None
            ):
                refusal = self.refusal()
                if envelope.to_json() == refusal.to_json():
                    return refusal
            return envelope
        tier = max(
            sensitivity_to_tier(Sensitivity(envelope.summary.sensitivity)),
            self.read_tier,
        )
        if error is None and tier < Tier.MEDIUM:
            self.decision = "not_required"
            return envelope
        if self.granted():
            self.decision = "allowed"
            return envelope
        self.decision = "refused"
        if error is not None:
            return self._withheld_error(error)
        return self._withheld_write() if self.wrote else self.refusal()

    def audit_fields(self) -> dict[str, str | None]:
        """What the privacy log records about this decision."""
        return {
            "sharing_decision": self.decision,
            "sharing_grant_id": self.grant_id if self.decision == "allowed" else None,
            "recipient_key": self.recipient_key,
        }


_active_gate: ContextVar[SharingGate | None] = ContextVar(
    "mcp_sharing_gate", default=None
)


def open_sharing_gate() -> SharingGate | None:
    """The gate for the current request, or None when it needs none.

    A remote scope follows worker threads even when FastMCP has no context.
    Local in-process and stdio calls remain exempt.
    """
    ctx = _request_context()
    if current_remote_context() is None and (ctx is None or _transport(ctx) == "stdio"):
        return None
    caller = _verified_caller(ctx)
    host = remote_host_for_recipient_name(caller.app) if caller is not None else None
    return SharingGate(host=host)


@contextmanager
def sharing_gate_scope(gate: SharingGate | None) -> Generator[None]:
    """Let a tool body reach its call's gate, on whichever thread it runs."""
    token = _active_gate.set(gate)
    try:
        yield
    finally:
        _active_gate.reset(token)


def require_remembered_write_consent(db: Database) -> None:
    """Check the owner's separate sharing record even for a Low write receipt."""
    remote = current_remote_context()
    if remote is None or not remote.request.grant.approval.remembered:
        return
    gate = _active_gate.get()
    if gate is None:
        raise SharingGate(host=None).refusal_error()
    if not gate.granted(db):
        raise gate.refusal_error()


def require_consent_for_query(db: Database, sql: str) -> None:
    """Refuse a gated query, before it runs, on the tier of every column it reads.

    The output tier is not enough: a count filtered on an amount answers a
    question about the amount.
    """
    gate = _active_gate.get()
    remote = current_remote_context()
    if remote is not None:
        classes = query_read_classes(db, sql)
        # PDF row consent can turn a masked statement field into readable text.
        if DataClass.PDF_STATEMENT_TEXT in classes:
            classes = classes | {DataClass.DESCRIPTION}
        try:
            remote.authorize_disclosure(classes or frozenset({DataClass.AGGREGATE}))
            # Output permission assumes Critical values are already masked.
            # Even a masked column can affect which rows a filter counts.
            approved = remote.request.grant.approval.classes
            if (
                gate is None
                or classes.intersection({DataClass.INTERNAL, DataClass.UNRESOLVED})
                or any(
                    item.tier == Tier.CRITICAL and item not in approved
                    for item in classes
                )
            ):
                raise DisclosureDeniedError("Query inputs are not approved.")
        except DisclosureDeniedError:
            raise UserError(
                "This connection does not have approval for all query inputs.",
                code=error_codes.PRIVACY_SHARING_CONSENT_REQUIRED,
                hint="Review the connection permissions locally.",
            ) from None
        tier = max((item.tier for item in classes), default=Tier.LOW)
    elif gate is not None:
        tier = query_read_tier(db, sql)
    else:
        return
    gate.read_tier = max(gate.read_tier, tier)
    if gate.read_tier >= Tier.MEDIUM and not gate.granted(db):
        raise gate.refusal_error()


def refuse_grant_from_network_caller() -> None:
    """Only the person grants consent, so an agent on a gated call cannot."""
    if _active_gate.get() is None:
        return
    raise UserError(
        "An AI app connected over a network cannot grant consent.",
        code=error_codes.PRIVACY_CONSENT_GRANT_NOT_ALLOWED,
        hint="The person can run `moneybin privacy grant` in their own terminal.",
    )
