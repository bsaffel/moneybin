"""One live authority boundary for remote dispatch, commit and transport send."""

from __future__ import annotations

import asyncio
import math
import secrets
import threading
import time
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from moneybin.config import MAX_REMOTE_UNLOCK_LEASE_SECONDS, RemoteMCPConfig
from moneybin.mcp.remote.observability import (
    record_approval,
    record_denial,
    record_owner_decision,
    record_revocation,
)
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.state import RemoteGrant, RemoteStateStore
from moneybin.services.request_lifetime import RequestLifetime

_MAX_DENIED_CONNECTIONS = 1000


class RemoteAccessDeniedError(RuntimeError):
    """Remote authority is absent, expired or invalidated."""


@dataclass(frozen=True)
class UnlockIntent:
    """An explicit owner action pinned to one live authority and lifecycle."""

    owner: object = field(repr=False)
    revision: int


@dataclass(frozen=True, repr=False)
class ClientObservation:
    """Only the latest authenticated discovery survives within an unlock."""

    connection: VerifiedConnection
    host: str
    observed_at: datetime


@dataclass(frozen=True, eq=False)
class RemoteRequest:
    """A request retains its original grant and local unlock generation."""

    grant: RemoteGrant
    operation: str
    lease_id: str
    lifetime: RequestLifetime = field(default_factory=RequestLifetime)


class RemoteAuthority:
    """Single-owner live state; all grant changes must pass this boundary."""

    def __init__(
        self,
        state: RemoteStateStore,
        config: RemoteMCPConfig,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
        session_healthy: Callable[[], bool] | None = None,
    ) -> None:
        """Start locked with no inherited monitor, lease or request authority."""
        self._state = state
        self._config = config
        self._now = now
        self._monotonic = monotonic
        self._session_healthy = session_healthy
        self._session_failed = False
        self._mutex = threading.RLock()
        self._administration = asyncio.Lock()
        self._heartbeat: float | None = None
        self._last_clock: tuple[datetime, float] | None = None
        self._lease_id: str | None = None
        self._lease_end: float | None = None
        self._lease_wall_end: datetime | None = None
        self._requests: set[RemoteRequest] = set()
        self._grants: dict[str, RemoteGrant] = {}
        self._revoked: set[str] = set()
        self._denied_connections: set[VerifiedConnection] = set()
        self._capacity_failed = False
        self._storage_failed = False
        self._draining = 0
        self._unlock_revision = 0
        self._activity: ClientObservation | None = None

    @property
    def deployment(self) -> ProfileDeployment:
        """Immutable identity of the owned authority store."""
        return self._state.deployment

    def _invalidate(self) -> None:
        self._unlock_revision += 1
        self._activity = None
        self._lease_id = None
        self._lease_end = None
        self._lease_wall_end = None
        for request in self._requests:
            request.lifetime.cancel()

    def _check_session(self) -> None:
        if self._session_healthy is None:
            return
        try:
            healthy = self._session_healthy() is True
        except Exception:
            healthy = False
        if not healthy or self._session_failed:
            self._session_failed = True
            self._invalidate()
            raise RemoteAccessDeniedError("Remote session is unavailable.")

    def _clock(self) -> tuple[datetime, float]:
        self._check_session()
        wall, ticks = self._now(), self._monotonic()
        if wall.tzinfo is None or wall.utcoffset() is None or not math.isfinite(ticks):
            self._invalidate()
            raise RemoteAccessDeniedError("Remote authority is unavailable.")
        if self._last_clock is not None:
            old_wall, old_ticks = self._last_clock
            elapsed = ticks - old_ticks
            if (
                elapsed < 0
                or wall < old_wall
                or abs((wall - old_wall).total_seconds() - elapsed)
                > self._config.heartbeat_max_age_seconds
            ):
                self._invalidate()
        self._last_clock = wall, ticks
        if self._heartbeat is not None and not (
            0 <= ticks - self._heartbeat < self._config.heartbeat_max_age_seconds
        ):
            self._heartbeat = None
            self._invalidate()
        if self._lease_id is not None and (
            self._heartbeat is None
            or (self._lease_end is not None and ticks >= self._lease_end)
            or (self._lease_wall_end is not None and wall >= self._lease_wall_end)
        ):
            self._invalidate()
        return wall, ticks

    def heartbeat(self) -> None:
        """Record monitor liveness after invalidating any stale prior lease."""
        with self._mutex:
            _, ticks = self._clock()
            self._heartbeat = ticks

    def monitor_failed(self) -> None:
        """Immediately invalidate authority when the native observer fails."""
        with self._mutex:
            self._invalidate()
            self._heartbeat = None

    def invalidate_unlock_intents(self) -> None:
        """Cancel pending positive authority without withdrawing an active lease."""
        with self._mutex:
            self._unlock_revision += 1

    def deny_now(self) -> None:
        """Withdraw live authority immediately while preserving monitor liveness."""
        with self._mutex:
            self._invalidate()

    def _unlock_available(self, ticks: float) -> bool:
        return (
            self._heartbeat is not None
            and 0 <= ticks - self._heartbeat < self._config.heartbeat_max_age_seconds
            and not self._draining
            and not self._capacity_failed
            and not self._storage_failed
            and self._state.is_available
        )

    def begin_unlock(self) -> UnlockIntent:
        """Snapshot lifecycle before potentially blocking credential verification."""
        with self._mutex:
            _, ticks = self._clock()
            if not self._unlock_available(ticks):
                raise RemoteAccessDeniedError(
                    "Remote lifecycle monitor is unavailable."
                )
            return UnlockIntent(self, self._unlock_revision)

    def status(self) -> tuple[bool, datetime | None, bool]:
        """Return lock, expiry and availability without exposing lease authority."""
        with self._mutex:
            _, ticks = self._clock()
            available = self._unlock_available(ticks)
            if not available and self._lease_id is not None:
                self._invalidate()
            return self._lease_id is None, self._lease_wall_end, available

    def unlock(self, duration: timedelta, *, intent: UnlockIntent | None = None) -> str:
        """Create a bounded lease after the operator verifies local key access."""
        seconds = duration.total_seconds()
        if not 0 < seconds <= MAX_REMOTE_UNLOCK_LEASE_SECONDS:
            raise ValueError("Remote unlock duration exceeds the allowed bound.")
        return self._activate(duration, intent)

    def resume(self, *, intent: UnlockIntent) -> str:
        """Resume only for the current continuously monitored Mac session."""
        return self._activate(None, intent)

    def _activate(self, duration: timedelta | None, intent: UnlockIntent | None) -> str:
        if duration is None and intent is None:
            raise RemoteAccessDeniedError("Local verification is unavailable.")
        with self._mutex:
            wall, ticks = self._clock()
            if not self._unlock_available(ticks) or (
                intent is not None
                and (
                    intent.owner is not self or intent.revision != self._unlock_revision
                )
            ):
                raise RemoteAccessDeniedError(
                    "Remote lifecycle monitor is unavailable."
                )
            self._invalidate()
            self._lease_id = secrets.token_urlsafe(24)
            self._lease_end = (
                None if duration is None else ticks + duration.total_seconds()
            )
            self._lease_wall_end = None if duration is None else wall + duration
            lease_id = self._lease_id
        record_owner_decision("remote.unlocked")
        return lease_id

    @property
    def unlock_revision(self) -> int:
        """Snapshot at HTTP ingress so delayed requests cannot cross Resume."""
        with self._mutex:
            return self._unlock_revision

    def observe_client(
        self, connection: VerifiedConnection, host: str, revision: int
    ) -> None:
        """Keep discovery independent of financial authorization and storage."""
        with self._mutex:
            wall, _ = self._clock()
            if self._lease_id is not None and revision == self._unlock_revision:
                self._activity = ClientObservation(connection, host, wall)

    def client_observation(
        self, connection: VerifiedConnection
    ) -> ClientObservation | None:
        """Return only a match on a live, monitored lease."""
        with self._mutex:
            if (
                self.status()[0]
                or self._activity is None
                or self._activity.connection != connection
                or connection in self._denied_connections
            ):
                return None
            return self._activity

    async def current_approval(
        self, observation: ClientObservation
    ) -> GrantApproval | None:
        """Recheck the observation and grant after reading the consent ledger."""
        async with self._administration:
            grant = await self._state.get_grant(observation.connection)
            with self._mutex:
                if (
                    self.client_observation(observation.connection) is not observation
                    or grant is None
                    or grant.revoked
                    or grant.id in self._revoked
                    or grant.approval.connection != observation.connection
                    or grant.approval.is_expired_at(self._now())
                ):
                    return None
                return grant.approval

    async def register_request(
        self, connection: VerifiedConnection, operation: str
    ) -> RemoteRequest:
        """Load durable delegation before admitting a request to the live lease."""
        async with self._administration:
            with self._mutex:
                self._check_session()
            try:
                grant = await self._state.get_grant(connection)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
            with self._mutex:
                wall, _ = self._clock()
                if (
                    self._lease_id is None
                    or self._capacity_failed
                    or self._storage_failed
                    or grant is None
                    or grant.revoked
                    or grant.id in self._revoked
                    or connection in self._denied_connections
                    or grant.approval.connection != connection
                    or operation not in grant.approval.operations
                    or grant.approval.is_expired_at(wall)
                ):
                    raise RemoteAccessDeniedError("Remote operation is not authorized.")
                previous = self._grants.get(grant.id)
                if previous is not None and previous != grant:
                    for request in self._requests:
                        if request.grant.id == grant.id:
                            request.lifetime.cancel()
                self._grants[grant.id] = grant
                request = RemoteRequest(grant, operation, self._lease_id)
                self._requests.add(request)
                return request

    def _check(self, request: RemoteRequest) -> None:
        wall, _ = self._clock()
        if not self._state.is_available:
            self._invalidate()
        if (
            self._lease_id is None
            or self._capacity_failed
            or self._storage_failed
            or request not in self._requests
            or request.lease_id != self._lease_id
            or request.grant.id in self._revoked
            or request.grant.approval.connection in self._denied_connections
            or self._grants.get(request.grant.id) != request.grant
            or request.grant.approval.is_expired_at(wall)
        ):
            request.lifetime.cancel()
            raise RemoteAccessDeniedError("Remote operation is no longer authorized.")
        request.lifetime.raise_if_cancelled()

    def check(self, request: RemoteRequest) -> None:
        """Recheck lease, monitor, grant and request cancellation together."""
        with self._mutex:
            self._check(request)

    @contextmanager
    def publication(self, request: RemoteRequest) -> Generator[None]:
        """Atomically check authority and enter a synchronous commit boundary."""
        boundary = request.lifetime.publication_barrier()
        with self._mutex:
            self._check(request)
            boundary.__enter__()
        try:
            yield
        finally:
            boundary.__exit__(None, None, None)

    @asynccontextmanager
    async def send_publication(self, request: RemoteRequest) -> AsyncGenerator[None]:
        """Keep revocation waiting through an entered asynchronous send."""
        with self.publication(request):
            yield

    async def finish_request(self, request: RemoteRequest) -> None:
        """Drain surviving workers before retiring their request from revocation."""
        with self._mutex:
            request.lifetime.cancel()
        try:
            await self._drain((request,))
        finally:
            # The shielded drain completes before propagating cancellation.
            with self._mutex:
                self._requests.discard(request)
                if not any(r.grant.id == request.grant.id for r in self._requests):
                    self._grants.pop(request.grant.id, None)
                    self._revoked.discard(request.grant.id)

    async def approve(
        self, approval: GrantApproval, *, require_unapproved: bool = False
    ) -> RemoteGrant:
        """Replace delegation only through a new explicit local approval."""
        if approval.remembered and not require_unapproved:
            raise RemoteAccessDeniedError("A fresh connection review is required.")
        async with self._administration:
            if require_unapproved:
                try:
                    existing = await self._state.get_grant_record(approval.connection)
                except (Exception, asyncio.CancelledError):
                    await self._deny_after_storage_failure()
                    raise
                if existing is not None:
                    raise RemoteAccessDeniedError(
                        "Connection review is no longer current."
                    )
            with self._mutex:
                self._clock()
                if (
                    require_unapproved
                    and approval.connection in self._denied_connections
                ):
                    raise RemoteAccessDeniedError("Connection has been withdrawn.")
                if self._capacity_failed or self._storage_failed:
                    raise RemoteAccessDeniedError("Remote authority is unavailable.")
                requests = tuple(
                    r
                    for r in self._requests
                    if r.grant.approval.connection == approval.connection
                )
                for request in requests:
                    request.lifetime.cancel()
                    self._revoked.add(request.grant.id)
            try:
                grant = await self._state.put_grant(approval)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
            else:
                record_approval(self.deployment, grant)
                with self._mutex:
                    if (
                        self._activity
                        and self._activity.connection == approval.connection
                    ):
                        self._activity = None
                    self._check_session()
                return grant
            finally:
                await self._drain(requests)

    @staticmethod
    async def _drain(requests: tuple[RemoteRequest, ...]) -> None:
        drain = asyncio.gather(
            *(asyncio.to_thread(r.lifetime.wait_for_publication) for r in requests)
        )
        cancelled = False
        while not drain.done():
            try:
                await asyncio.shield(drain)
            except asyncio.CancelledError:
                cancelled = True
        drain.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _deny_after_storage_failure(self) -> None:
        record_denial("storage")
        with self._mutex:
            self._storage_failed = True
            self._invalidate()
            self._draining += 1
            requests = tuple(self._requests)
        try:
            await self._drain(requests)
        finally:
            with self._mutex:
                self._draining -= 1

    async def lock(self) -> None:
        """Deny future admission immediately, then await entered boundaries."""
        with self._mutex:
            self._invalidate()
            self._draining += 1
            requests = tuple(self._requests)
        try:
            await self._drain(requests)
        finally:
            with self._mutex:
                self._draining -= 1
        record_owner_decision("remote.locked")

    async def revoke(self, grant_id: str | None) -> None:
        """Persist denial and drain in-flight boundaries before acknowledging."""
        async with self._administration:
            with self._mutex:
                requests = tuple(
                    r
                    for r in self._requests
                    if grant_id is None or r.grant.id == grant_id
                )
                if grant_id is None:
                    self._invalidate()
                    self._revoked.update(self._grants)
                    self._draining += 1
                elif requests:
                    self._revoked.add(grant_id)
                for request in requests:
                    request.lifetime.cancel()
            try:
                await self._state.revoke(grant_id)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
            finally:
                try:
                    await self._drain(requests)
                finally:
                    if grant_id is None:
                        with self._mutex:
                            self._draining -= 1
            record_revocation()

    async def revoke_connection(self, connection: VerifiedConnection) -> None:
        """Deny and drain the exact recipient even when its delegation expired."""
        async with self._administration:
            overflow = False
            with self._mutex:
                if connection not in self._denied_connections:
                    if len(self._denied_connections) < _MAX_DENIED_CONNECTIONS:
                        self._denied_connections.add(connection)
                    elif not self._capacity_failed:
                        # Never evict a revoked identity: restart locked on overflow.
                        self._capacity_failed = True
                        self._invalidate()
                        overflow = True
                requests = tuple(
                    request
                    for request in self._requests
                    if self._capacity_failed
                    or request.grant.approval.connection == connection
                )
                for request in requests:
                    request.lifetime.cancel()
                    self._revoked.add(request.grant.id)
            if overflow:
                record_denial("capacity")
            try:
                await self._state.revoke_connection(connection)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
            finally:
                await self._drain(requests)
            record_revocation()
