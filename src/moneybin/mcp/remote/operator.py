"""Pinned local owner commands; only explicit unlock verifies the financial key."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Protocol

from pydantic import JsonValue

from moneybin.config import get_current_profile
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.policy import supported_operations
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.privacy.taxonomy import DataClass
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.control import (
    CONTROL_DEADLINE_SECONDS,
    BeginPairingRequest,
    CancelPairingRequest,
    ClientActivity,
    ClientActivityRequest,
    ConnectionsRequest,
    ControlHandler,
    ControlRequest,
    LocalControlError,
    LockRequest,
    ResumeRequest,
    ReviewReceiptRequest,
    RevokeRequest,
    StatusRequest,
    StopRequest,
    UnlockRequest,
    valid_pairing_value,
)
from moneybin.services.remote_access.models import ConnectionPage, ProfileDeployment

_CONTROL_NAME = "control.sock"


def _verify_local_key(path: Path, store: SecretStore) -> None:
    from moneybin.database import verify_database_key

    verify_database_key(path, secret_store=store)


class ConnectionCatalog(Protocol):
    """A provider projection, never a client-supplied identity registry."""

    def __call__(self, *, limit: int, after: str | None) -> Awaitable[ConnectionPage]:
        """Return complete bounded terms for verified recipients."""
        ...


class BeginPairing(Protocol):
    """Issue a single-use proof bound to the launcher's browser origin."""

    def __call__(self, *, attempt: str, origin: str) -> str:
        """Return the private proof for this attempt."""
        ...


class CancelPairing(Protocol):
    """Withdraw an unfinished pairing without changing connection grants."""

    def __call__(self, *, attempt: str) -> None:
        """Discard the named attempt."""
        ...


class LocalOperator:
    """Owner-only commands pinned to one deployment and financial database."""

    def __init__(
        self,
        deployment: ProfileDeployment,
        authority: RemoteAuthority,
        *,
        database_path: Path,
        session_healthy: Callable[[], bool],
        verified_connection: Callable[[VerifiedConnection], Awaitable[bool]],
        verified_assistant: Callable[[VerifiedConnection], Awaitable[bool]]
        | None = None,
        generation: str | None = None,
        begin_pairing: BeginPairing | None = None,
        cancel_pairing: CancelPairing | None = None,
        take_review_connection: Callable[[str], VerifiedConnection | None]
        | None = None,
        connection_catalog: ConnectionCatalog | None = None,
        verify_key: Callable[[Path, SecretStore], None] | None = None,
        stop_requested: Callable[[], None] | None = None,
    ) -> None:
        """Configure authority without reading credentials or opening a database."""
        if authority.deployment != deployment or not database_path.is_absolute():
            raise LocalControlError("Local authority identity does not match.")
        self._deployment = deployment
        self._authority = authority
        self._database_path = database_path
        self._session_healthy = session_healthy
        self._verified_connection = verified_connection
        self._verified_assistant = verified_assistant
        self._generation = generation
        self._begin_pairing = begin_pairing
        self._cancel_pairing = cancel_pairing
        self._take_review_connection = take_review_connection
        self._connection_catalog = connection_catalog
        self._verify_key = verify_key or _verify_local_key
        self._commands = asyncio.Lock()
        self._stop_requested = stop_requested
        self._stopping = False

    def _status(self) -> dict[str, JsonValue]:
        locked, expiry, available = self._authority.status()
        return {
            "profile": self._deployment.profile_id,
            "resource": self._deployment.resource_url,
            "issuer": self._deployment.identity_issuer,
            "locked": locked,
            **({"session_bound": True} if not locked and expiry is None else {}),
            "expires_at": None if expiry is None else expiry.isoformat(),
            "available": available and self._session_healthy(),
        }

    def _standing_consent(self, name: str) -> bool:
        from moneybin.database import get_database
        from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService

        host = remote_host_for_recipient_name(name)
        if host is None:
            raise LocalControlError("Client activity unavailable.")
        with get_database(
            read_only=True,
            require_existing=True,
            migrations="skip",
            max_wait=CONTROL_DEADLINE_SECONDS,
        ) as db:
            if db.path != self._database_path:
                raise LocalControlError("Client activity unavailable.")
            return (
                ConsentService(db).active_host_grant(
                    host=host, category=SHARING_CATEGORY
                )
                is not None
            )

    async def _client_activity(
        self, request: ClientActivityRequest
    ) -> ClientActivity | None:
        if (
            self._stopping
            or request.expected_generation != self._generation
            or get_current_profile(auto_resolve=False) != self._deployment.profile_id
            or not self._session_healthy()
            or self._verified_assistant is None
        ):
            raise LocalControlError("Client activity unavailable.")
        observation = self._authority.client_observation(request.connection)
        if observation is None or not await self._verified_assistant(
            request.connection
        ):
            return None
        standing = await asyncio.to_thread(self._standing_consent, observation.host)
        approval = await self._authority.current_approval(observation)
        if (
            approval is None
            or approval.policy_version != DISCLOSURE_POLICY_VERSION
            or self._stopping
            or not self._session_healthy()
        ):
            return None
        return ClientActivity(
            observed_at=observation.observed_at,
            approval=approval,
            standing_consent=standing,
        )

    async def handle(self, request: ControlRequest) -> dict[str, JsonValue]:
        """Apply identity checks before any effect, including intent invalidation."""
        if request.deployment_digest != self._deployment.identity_digest:
            raise LocalControlError("Local authority identity does not match.")
        if isinstance(request, StopRequest):
            if self._stop_requested is None:
                raise LocalControlError("Local worker stop is unsupported.")
            self._stopping = True
        if isinstance(request, (LockRequest, StopRequest)) or (
            isinstance(request, RevokeRequest) and request.grant_id is None
        ):
            self._authority.deny_now()
        elif isinstance(request, RevokeRequest):
            self._authority.invalidate_unlock_intents()
        result = await self._apply(request)
        return {**result, "deployment_digest": self._deployment.identity_digest}

    async def _apply(self, request: ControlRequest) -> dict[str, JsonValue]:
        async with asyncio.timeout(CONTROL_DEADLINE_SECONDS), self._commands:
            if self._stopping and request.command in {"unlock", "resume", "approve"}:
                raise LocalControlError("Local worker is stopping.")
            if isinstance(
                request,
                (BeginPairingRequest, CancelPairingRequest, ReviewReceiptRequest),
            ):
                if (
                    self._stopping
                    or request.expected_generation != self._generation
                    or not self._session_healthy()
                ):
                    raise LocalControlError("Connection review unavailable.")
                if isinstance(request, BeginPairingRequest):
                    if self._begin_pairing is None:
                        raise LocalControlError("Pairing unavailable.")
                    proof = self._begin_pairing(
                        attempt=request.attempt, origin=request.origin
                    )
                    if not valid_pairing_value(proof):
                        raise LocalControlError("Pairing unavailable.")
                    return {"generation": self._generation, "proof": proof}
                if isinstance(request, CancelPairingRequest):
                    if self._cancel_pairing is None:
                        raise LocalControlError("Pairing unavailable.")
                    self._cancel_pairing(attempt=request.attempt)
                    return {"generation": self._generation, "cancelled": True}
                if self._take_review_connection is None:
                    raise LocalControlError("Connection review unavailable.")
                receipt = self._take_review_connection(request.attempt)
                if receipt is not None and (
                    receipt.issuer != self._deployment.identity_issuer
                    or receipt.subject != self._deployment.owner_subject
                    or receipt.resource != self._deployment.resource_url
                    or not await self._verified_connection(receipt)
                    or not self._session_healthy()
                    or self._stopping
                ):
                    raise LocalControlError("Connection review unavailable.")
                return {
                    "generation": self._generation,
                    "connection": None
                    if receipt is None
                    else receipt.model_dump(mode="json"),
                }
            if isinstance(request, StatusRequest):
                return self._status()
            if isinstance(request, ClientActivityRequest):
                activity = await self._client_activity(request)
                return {
                    "generation": self._generation,
                    "activity": activity.model_dump(mode="json") if activity else None,
                }
            if isinstance(request, ConnectionsRequest):
                if self._connection_catalog is None or not self._session_healthy():
                    raise LocalControlError("Connection catalog is unavailable.")
                page = await self._connection_catalog(
                    limit=request.limit, after=request.after
                )
                if not self._session_healthy() or any(
                    row.connection.issuer != self._deployment.identity_issuer
                    or row.connection.subject != self._deployment.owner_subject
                    or row.connection.resource != self._deployment.resource_url
                    for row in page.items
                ):
                    raise LocalControlError("Connection catalog is unavailable.")
                return page.model_dump(mode="json")
            if isinstance(request, (LockRequest, StopRequest)):
                from moneybin.database import invalidate_encryption_key_cache

                try:
                    await self._authority.lock()
                finally:
                    invalidate_encryption_key_cache()
                if isinstance(request, StopRequest):
                    if self._stop_requested is None:
                        raise LocalControlError("Local worker stop is unsupported.")
                    self._stop_requested()
                    return {"stopping": True}
                return self._status()
            if isinstance(request, RevokeRequest):
                await self._authority.revoke(request.grant_id)
                return {
                    "withdrawn": True,
                    "deployment_digest": self._deployment.identity_digest,
                }
            if isinstance(request, (UnlockRequest, ResumeRequest)):
                if (
                    request.expected_generation is not None
                    and request.expected_generation != self._generation
                ):
                    raise LocalControlError("Local session changed.")
                if not self._session_healthy():
                    raise LocalControlError("Local session is unavailable.")
                intent = self._authority.begin_unlock()
                try:
                    await asyncio.to_thread(
                        self._verify_key,
                        self._database_path,
                        SecretStore(profile=self._deployment.profile_id),
                    )
                    if not self._session_healthy():
                        raise LocalControlError("Local session is unavailable.")
                    if isinstance(request, ResumeRequest):
                        self._authority.resume(intent=intent)
                    else:
                        self._authority.unlock(
                            timedelta(seconds=request.duration_seconds), intent=intent
                        )
                except Exception:
                    raise LocalControlError(
                        "Local unlock could not be verified."
                    ) from None
                status = self._status()
                if request.expected_generation is not None:
                    status["generation"] = self._generation
                return status
            else:
                if (
                    request.require_unapproved
                    and request.expected_generation != self._generation
                ):
                    raise LocalControlError("Connection review is no longer current.")
                approval = request.approval
                connection = approval.connection
                if (
                    connection.issuer != self._deployment.identity_issuer
                    or connection.subject != self._deployment.owner_subject
                    or connection.resource != self._deployment.resource_url
                    or approval.policy_version != DISCLOSURE_POLICY_VERSION
                    or not approval.operations
                    or not approval.operations <= supported_operations()
                    or not approval.classes
                    or not approval.classes
                    <= frozenset(DataClass) - {DataClass.UNRESOLVED, DataClass.INTERNAL}
                    or not self._session_healthy()
                ):
                    raise LocalControlError("Local approval terms are not authorized.")
                verify = (
                    self._verified_assistant
                    if approval.remembered
                    else self._verified_connection
                )
                if (
                    verify is None
                    or (approval.remembered and not request.require_unapproved)
                    or await verify(connection) is not True
                    or self._stopping
                    or not self._session_healthy()
                ):
                    raise LocalControlError("Local approval terms are not authorized.")
                grant = await self._authority.approve(
                    approval, require_unapproved=request.require_unapproved
                )
                return {
                    "grant_id": grant.id,
                    "expires_at": None
                    if grant.approval.expires_at is None
                    else grant.approval.expires_at.isoformat(),
                }


def make_withdrawal_handler(
    deployment: ProfileDeployment, authority: RemoteAuthority
) -> ControlHandler:
    """Pin control identity before any durable withdrawal or live drain."""
    if authority.deployment != deployment:
        raise LocalControlError("Local authority identity does not match.")

    async def handle(request: ControlRequest) -> dict[str, JsonValue]:
        if (
            not isinstance(request, RevokeRequest)
            or request.deployment_digest != deployment.identity_digest
        ):
            raise LocalControlError("Local authority identity does not match.")
        await authority.revoke(request.grant_id)
        return {"withdrawn": True, "deployment_digest": deployment.identity_digest}

    return handle
