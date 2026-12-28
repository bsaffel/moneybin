"""Bounded, content-free telemetry through actual remote publication completion."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from typing import TYPE_CHECKING, Literal, cast, get_args

from starlette.types import Message, Send

from moneybin.metrics.registry import (
    REMOTE_DENIALS_TOTAL,
    REMOTE_IN_FLIGHT,
    REMOTE_REQUEST_DURATION_SECONDS,
    REMOTE_REVOCATIONS_TOTAL,
)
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
type RemoteOutcome = Literal["success", "denied", "cancelled", "error"]
_OUTCOMES = frozenset(get_args(RemoteOutcome.__value__))
_DENIAL_AUDIT_INTERVAL_SECONDS = 60
_DENIAL_AUDIT_LAST: dict[tuple[RemoteAuditReason, RemoteAuditOperation], float] = {}
_DENIAL_AUDIT_LOCK = threading.Lock()


def _operation(value: str) -> RemoteAuditOperation:
    return cast(RemoteAuditOperation, value if value in _OPERATIONS else "unknown")


def _reason(value: str) -> RemoteAuditReason:
    return cast(RemoteAuditReason, value if value in _REASONS else "unknown")


def record_denial(reason: str, operation: str = "unknown") -> None:
    """Count and audit a closed-vocabulary refusal without caller-controlled labels."""
    safe_reason, safe_operation = _reason(reason), _operation(operation)
    REMOTE_DENIALS_TOTAL.labels(reason=safe_reason, operation=safe_operation).inc()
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
    REMOTE_REVOCATIONS_TOTAL.labels(reason="owner").inc()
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
        "expires_at": approval.expires_at.isoformat(),
    })
    write_privacy_event(event)


class RemoteObservation:
    """Measure one HTTP request through its actual final send."""

    def __init__(self) -> None:
        """Begin one bounded request observation without retaining request content."""
        self._started = time.monotonic()
        self._operation: RemoteAuditOperation = "unknown"
        self._status: int | None = None
        self._completed = False
        self._send_failed = False
        self._denied = False
        self._finished = False
        REMOTE_IN_FLIGHT.inc()

    def set_operation(self, operation: str) -> None:
        """Use only the closed shared operation vocabulary."""
        self._operation = _operation(operation)

    def deny(self, reason: str) -> None:
        """Record the first effective refusal once for this request."""
        if not self._denied:
            record_denial(reason, self._operation)
            self._denied = True

    async def send(self, send: Send, message: Message) -> None:
        """Mark completion only after the real final send successfully returns."""
        try:
            await send(message)
        except BaseException:
            self._send_failed = True
            raise
        if message["type"] == "http.response.start":
            status = message["status"]
            self._status = status
            if 400 <= status < 500:
                self.deny("authority" if status == 401 else "unknown")
        elif message["type"] == "http.response.body" and not message.get(
            "more_body", False
        ):
            self._completed = True

    def finish(self, outcome: RemoteOutcome | None = None) -> None:
        """Balance in-flight accounting once, even after cancellation or send failure."""
        if self._finished:
            return
        self._finished = True
        if outcome is not None and outcome not in _OUTCOMES:
            outcome = "error"
        if outcome is None:
            if self._send_failed or not self._completed or self._status is None:
                outcome = "error"
            elif self._status >= 500:
                outcome = "error"
            elif self._denied:
                outcome = "denied"
            else:
                outcome = "success"
        REMOTE_REQUEST_DURATION_SECONDS.labels(
            operation=self._operation, outcome=outcome
        ).observe(max(0.0, time.monotonic() - self._started))
        REMOTE_IN_FLIGHT.dec()
