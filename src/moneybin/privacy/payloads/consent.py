"""Typed payloads for the privacy/consent MCP + CLI surfaces.

All fields are LOW-tier: consent state is operational metadata, not
financial data. ``grant_prompt`` is deliberately omitted (audit-only;
it classifies DESCRIPTION/MEDIUM and would raise the tier).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from moneybin.privacy.consent import GrantInfo
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set
from moneybin.temporal import format_utc


@dataclass(frozen=True, slots=True)
class ConsentGrantRow:
    """One active consent grant, for display."""

    feature_category: Annotated[str, DataClass.CATEGORY]
    backend: Annotated[str, DataClass.INSTITUTION]
    consent_mode: Annotated[str, DataClass.TXN_TYPE]
    granted_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    recipient_kind: Annotated[str, DataClass.TXN_TYPE] = "ai_backend"
    approved_via: Annotated[str | None, DataClass.TXN_TYPE] = None
    terms_version: Annotated[str | None, DataClass.TXN_TYPE] = None

    @classmethod
    def from_grant(cls, grant: GrantInfo) -> ConsentGrantRow:
        """Project one ledger grant, leaving out its internal id and revocation."""
        return cls(
            feature_category=grant.feature_category,
            backend=grant.backend,
            consent_mode=grant.consent_mode.value,
            granted_at=format_utc(grant.granted_at),
            recipient_kind=grant.recipient_kind,
            approved_via=grant.approved_via,
            terms_version=grant.terms_version,
        )


@row_set("active_grants")
@dataclass(frozen=True, slots=True)
class PrivacyStatusPayload:
    """Result of privacy_status / `privacy status`.

    ``consent_policy`` is the backend re-prompt policy (standard/strict) from
    ``AIConfig`` — distinct from each grant's per-grant ``consent_mode``
    (persistent/one-time) under ``active_grants``.
    """

    default_backend: Annotated[str | None, DataClass.INSTITUTION]
    consent_policy: Annotated[str, DataClass.TXN_TYPE]
    active_grants: list[ConsentGrantRow] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ConsentMutationPayload:
    """Result of privacy_consent_grant / privacy_consent_revoke.

    ``consent_mode`` is None on revoke (the mode lived on the grant that was
    just removed) — null is honest where an empty string would mislead.
    """

    feature_category: Annotated[str, DataClass.CATEGORY]
    backend: Annotated[str, DataClass.INSTITUTION]
    consent_mode: Annotated[str | None, DataClass.TXN_TYPE]
    action: Annotated[Literal["granted", "revoked", "noop"], DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ConsentSetPayload:
    """Effective consent state after one declarative batch."""

    categories: Annotated[list[str], DataClass.CATEGORY]
    state: Annotated[Literal["granted", "revoked"], DataClass.TXN_TYPE]
    backend: Annotated[str, DataClass.INSTITUTION]
    consent_mode: Annotated[str | None, DataClass.TXN_TYPE]
    effective_categories: Annotated[list[str], DataClass.CATEGORY]
    operation_id: Annotated[str, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ConsentRevokeAllPayload:
    """Result of privacy_revoke_all — count of grants revoked."""

    revoked_count: Annotated[int, DataClass.AGGREGATE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class PrivacyLogRow:
    """One privacy log event — a consent grant/revoke or a tool_call.

    Consent events carry ``feature_category``/``backend``; ``tool_call``
    events (written by the MCP decorator and CLI render path) instead carry
    ``sensitivity``/``classes_returned``/``row_count``. Every field has a
    default so one row type renders both event shapes — absent fields stay
    empty rather than being silently dropped.
    """

    ts: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    action: Annotated[str, DataClass.TXN_TYPE]
    actor: Annotated[str, DataClass.TXN_TYPE]
    # Cross-type fields are None when absent for this event's shape — null is
    # honest where "" / 0 would read as a real (empty) value. `action`
    # discriminates the shape; consumers branch on it, not on field null-ness.
    feature_category: Annotated[str | None, DataClass.CATEGORY] = None
    backend: Annotated[str | None, DataClass.INSTITUTION] = None
    consent_mode: Annotated[str | None, DataClass.TXN_TYPE] = None
    sensitivity: Annotated[str | None, DataClass.AGGREGATE] = None
    row_count: Annotated[int | None, DataClass.AGGREGATE] = None
    classes_returned: Annotated[list[str] | None, DataClass.AGGREGATE] = None
    # Only on a call that arrived over a network (remote-consent-gate.md).
    sharing_decision: Annotated[str | None, DataClass.TXN_TYPE] = None
    sharing_grant_id: Annotated[str | None, DataClass.RECORD_ID] = None
    recipient_key: Annotated[str | None, DataClass.INSTITUTION] = None

    @classmethod
    def from_event(cls, event: dict[str, Any]) -> PrivacyLogRow:
        """Build a row from a raw privacy-log event dict (either event shape)."""
        fc = event.get("feature_category")
        bk = event.get("backend")
        cm = event.get("consent_mode")
        sv = event.get("sensitivity")
        rc = event.get("row_count")
        cr = event.get("classes_returned")
        sd = event.get("sharing_decision")
        sg = event.get("sharing_grant_id")
        rk = event.get("recipient_key")
        return cls(
            ts=str(event.get("ts", "")),
            action=str(event.get("action", "")),
            actor=str(event.get("actor", "")),
            feature_category=str(fc) if fc is not None else None,
            backend=str(bk) if bk is not None else None,
            consent_mode=str(cm) if cm is not None else None,
            sensitivity=str(sv) if sv is not None else None,
            row_count=int(rc) if rc is not None else None,
            classes_returned=list(cr) if cr is not None else None,
            sharing_decision=str(sd) if sd is not None else None,
            sharing_grant_id=str(sg) if sg is not None else None,
            recipient_key=str(rk) if rk is not None else None,
        )


@row_set("events")
@dataclass(frozen=True, slots=True)
class PrivacyLogPayload:
    """Result of privacy_log / `privacy log`."""

    events: list[PrivacyLogRow] = field(default_factory=list)


@row_set("active_grants")
class PrivacyStatusView(BaseModel):
    """Consent configuration and active grants in consolidated privacy."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["status"], DataClass.TXN_TYPE] = "status"
    default_backend: Annotated[str | None, DataClass.INSTITUTION]
    consent_policy: Annotated[str, DataClass.TXN_TYPE]
    active_grants: list[ConsentGrantRow] = Field(default_factory=list)


@row_set("events")
class PrivacyLogView(BaseModel):
    """One deterministic page of classified privacy-log events."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["log"], DataClass.TXN_TYPE] = "log"
    events: list[PrivacyLogRow] = Field(default_factory=list)


PrivacyCoarsePayload = Annotated[
    PrivacyStatusView | PrivacyLogView,
    Field(discriminator="kind"),
]
