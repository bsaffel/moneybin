"""Verified remote request context shared with synchronous workers."""

import hashlib
import json
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime

from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.privacy.authorization import authorize_disclosure
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.request_lifetime import (
    publication_authority_scope,
    request_lifetime_scope,
)


@dataclass(frozen=True)
class RemoteRequestContext:
    """One admitted request and the profile selected by the local owner."""

    authority: RemoteAuthority
    request: RemoteRequest
    profile_id: str
    verified_host: str | None = None

    def authorize_disclosure(self, classes: frozenset[DataClass]) -> None:
        """Recheck live authority before evaluating the shared current terms."""
        self.authority.check(self.request)
        approval = self.request.grant.approval
        authorize_disclosure(
            approval.connection,
            classes,
            approval.purpose,
            datetime.now(UTC),
            approval=approval,
        )


_current: ContextVar[RemoteRequestContext | None] = ContextVar(
    "remote_request_context", default=None
)


def current_remote_context() -> RemoteRequestContext | None:
    """Return verified remote authority, or None for ordinary local calls."""
    return _current.get()


@contextmanager
def remote_request_scope(
    authority: RemoteAuthority,
    request: RemoteRequest,
    *,
    profile_id: str,
    verified_host: str | None = None,
) -> Generator[RemoteRequestContext]:
    """Bind one request to disclosure, publication and confirmation boundaries."""
    authority.check(request)
    context = RemoteRequestContext(authority, request, profile_id, verified_host)
    token = _current.set(context)
    try:
        with (
            request_lifetime_scope(request.lifetime),
            publication_authority_scope(lambda: authority.publication(request)),
        ):
            yield context
    finally:
        _current.reset(token)


def confirmation_context() -> str:
    """Bind confirmation to every authority generation while preserving local use."""
    context = _current.get()
    if context is None:
        return "local-profile"
    context.authority.check(context.request)
    grant = context.request.grant
    approval = grant.approval
    encoded = json.dumps(
        [
            "remote-confirmation-v1",
            context.profile_id,
            approval.connection.model_dump(mode="json"),
            grant.id,
            grant.epoch,
            grant.revision,
            context.request.lease_id,
            sorted(approval.operations),
            sorted(approval.classes),
            approval.purpose,
            approval.expires_at.isoformat() if approval.expires_at else None,
            approval.policy_version,
        ],
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    return f"remote:{hashlib.sha256(encoded).hexdigest()}"
