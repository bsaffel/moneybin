"""Bounded, content-free telemetry through actual remote publication completion."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from typing import TYPE_CHECKING, Literal, cast, get_args

from starlette.types import Message, Send

from moneybin.privacy.log import (
    RemoteAuditOperation,
    RemoteAuditReason,
    build_remote_access_event,
    write_privacy_event,
)

if TYPE_CHECKING:
    from moneybin.services.remote_access.models import ProfileDeployment
    from moneybin.services.remote_access.state import RemoteGrant

_OPERATIONS = frozenset(get_args(RemoteAuditOperation.__value__))
_REASONS = frozenset(get_args(RemoteAuditReason.__value__))
_DENIAL_AUDIT_INTERVAL_SECONDS = 60
_DENIAL_AUDIT_LAST: dict[tuple[RemoteAuditReason, RemoteAuditOperation], float] = {}
_DENIAL_AUDIT_LOCK = threading.Lock()


def _operation(value: str) -> RemoteAuditOperation:
    return cast(RemoteAuditOperation, value if value in _OPERATIONS else "unknown")


def _reason(value: str) -> RemoteAuditReason:
    return cast(RemoteAuditReason, value if value in _REASONS else "unknown")


def record_denial(reason: str, operation: str = "unknown") -> None:
    """Audit a closed-vocabulary refusal without caller-controlled labels."""
    safe_reason, safe_operation = _reason(reason), _operation(operation)
    # Each process owns one profile. Closed vocabulary bounds this cache;
    # public request floods must not turn rate refusals into unbounded log IO.
    now = time.monotonic()
    key = safe_reason, safe_operation
    with _DENIAL_AUDIT_LOCK:
        previous = _DENIAL_AUDIT_LAST.get(key)
        if (
            previous is not None
            and 0 <= now - previous < _DENIAL_AUDIT_INTERVAL_SECONDS
        ):
            return
        _DENIAL_AUDIT_LAST[key] = now
    write_privacy_event(
        build_remote_access_event(
            action="remote.denied", reason=safe_reason, operation=safe_operation
        )
    )


def record_revocation() -> None:
    """Record successful durable owner withdrawal after its publication drain."""
    write_privacy_event(
        build_remote_access_event(action="remote.revoked", reason="owner")
    )


def record_owner_decision(action: Literal["remote.locked", "remote.unlocked"]) -> None:
    """Keep explicit local lease decisions separate from coalesced refusals."""
    write_privacy_event(build_remote_access_event(action=action, reason="owner"))


def record_approval(deployment: ProfileDeployment, grant: RemoteGrant) -> None:
    """Audit persisted terms using opaque deployment-bound references only.

    The deployment digest includes the opaque owner binding. Domain separation
    prevents a client or grant identifier from becoming another reference type;
    no free-form approval purpose, policy label or provider claim is retained.
    """

    def reference(kind: str, value: str) -> str:
        encoded = json.dumps(
            [deployment.identity_digest, kind, value], separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    approval = grant.approval
    operations = sorted({_operation(operation) for operation in approval.operations})
    classes = sorted(item.value for item in approval.classes)
    event = build_remote_access_event(action="remote.approved", reason="owner")
    event.update({
        "profile_ref": reference("profile", ""),
        "client_ref": reference("client", approval.connection.client_id),
        "grant_ref": reference("grant", grant.id),
        "operations": operations,
        "operation_count": len(operations),
        "classes": classes,
        "class_count": len(classes),
        "expires_at": approval.expires_at.isoformat() if approval.expires_at else None,
        "remembered": approval.remembered,
    })
    write_privacy_event(event)


class RemoteObservation:
    """The refusal state of one HTTP request."""

    def __init__(self) -> None:
        """Begin one bounded request observation without retaining request content."""
        self._operation: RemoteAuditOperation = "unknown"
        self._denied = False

    def set_operation(self, operation: str) -> None:
        """Use only the closed shared operation vocabulary."""
        self._operation = _operation(operation)

    def deny(self, reason: str) -> None:
        """Record the first effective refusal once for this request."""
        if not self._denied:
            record_denial(reason, self._operation)
            self._denied = True

    async def send(self, send: Send, message: Message) -> None:
        """Forward one response message, recording a 4xx status as a refusal."""
        await send(message)
        if message["type"] == "http.response.start":
            status = message["status"]
            if 400 <= status < 500:
                self.deny("authority" if status == 401 else "unknown")
