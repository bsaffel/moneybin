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
from moneybin.mcp.remote.models import GrantApproval
from moneybin.mcp.remote.state import RemoteGrant, RemoteStateStore
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.request_lifetime import RequestLifetime


class RemoteAccessDeniedError(RuntimeError):
    """Remote authority is absent, expired or invalidated."""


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
    ) -> None:
        """Start locked with no inherited monitor, lease or request authority."""
        self._state = state
        self._config = config
        self._now = now
        self._monotonic = monotonic
        self._mutex = threading.RLock()
        self._administration = asyncio.Lock()
        self._heartbeat: float | None = None
        self._last_clock: tuple[datetime, float] | None = None
        self._lease_id: str | None = None
        self._lease_end = 0.0
        self._lease_wall_end: datetime | None = None
        self._requests: set[RemoteRequest] = set()
        self._grants: dict[str, RemoteGrant] = {}
        self._revoked: set[str] = set()
        self._draining = 0

    def _invalidate(self) -> None:
        self._lease_id = None
        self._lease_wall_end = None
        for request in self._requests:
            request.lifetime.cancel()

    def _clock(self) -> tuple[datetime, float]:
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
        if (
            self._heartbeat is None
            or not 0 <= ticks - self._heartbeat < self._config.heartbeat_max_age_seconds
            or ticks >= self._lease_end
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

    def unlock(self, duration: timedelta) -> str:
        """Create a bounded lease after the operator verifies local key access."""
        seconds = duration.total_seconds()
        if not 0 < seconds <= MAX_REMOTE_UNLOCK_LEASE_SECONDS:
            raise ValueError("Remote unlock duration exceeds the allowed bound.")
        with self._mutex:
            wall, ticks = self._clock()
            if (
                self._heartbeat is None
                or ticks - self._heartbeat >= self._config.heartbeat_max_age_seconds
                or self._draining
                or not self._state.is_available
            ):
                raise RemoteAccessDeniedError(
                    "Remote lifecycle monitor is unavailable."
                )
            self._invalidate()
            self._lease_id = secrets.token_urlsafe(24)
            self._lease_end = ticks + seconds
            self._lease_wall_end = wall + duration
            return self._lease_id

    async def register_request(
        self, connection: VerifiedConnection, operation: str
    ) -> RemoteRequest:
        """Load durable delegation before admitting a request to the live lease."""
        async with self._administration:
            try:
                grant = await self._state.get_grant(connection)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
            with self._mutex:
                wall, _ = self._clock()
                if (
                    self._lease_id is None
                    or grant is None
                    or grant.revoked
                    or grant.id in self._revoked
                    or grant.approval.connection != connection
                    or operation not in grant.approval.operations
                    or wall >= grant.approval.expires_at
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
            or request not in self._requests
            or request.lease_id != self._lease_id
            or request.grant.id in self._revoked
            or self._grants.get(request.grant.id) != request.grant
            or wall >= request.grant.approval.expires_at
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
        await self._drain((request,))
        with self._mutex:
            self._requests.discard(request)

    async def approve(self, approval: GrantApproval) -> RemoteGrant:
        """Replace delegation only through a new explicit local approval."""
        async with self._administration:
            with self._mutex:
                requests = tuple(
                    r
                    for r in self._requests
                    if r.grant.approval.connection == approval.connection
                )
                for request in requests:
                    request.lifetime.cancel()
                    self._revoked.add(request.grant.id)
            try:
                return await self._state.put_grant(approval)
            except (Exception, asyncio.CancelledError):
                await self._deny_after_storage_failure()
                raise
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
        with self._mutex:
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
                else:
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
