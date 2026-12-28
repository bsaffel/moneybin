"""Bounded admission using the maintained FastMCP token bucket."""

import time
from dataclasses import dataclass

from fastmcp.server.middleware.rate_limiting import TokenBucketRateLimiter

from moneybin.config import RemoteMCPConfig

_MAX_TRACKED_GRANTS = 1000


class RemoteLimitError(RuntimeError):
    """A finite profile budget refused admission."""

    def __init__(self, message: str, *, reason: str) -> None:
        """Expose only a fixed limiter reason alongside the content-free message."""
        super().__init__(message)
        self.reason = reason


@dataclass(slots=True)
class _GrantBucket:
    limiter: TokenBucketRateLimiter
    touched: float


class RemoteLimits:
    """One event-loop-owned profile budget; only verified grants get buckets."""

    def __init__(self, config: RemoteMCPConfig) -> None:
        """Bind finite profile-wide concurrency and per-grant token budgets."""
        self._config = config
        self._anonymous = TokenBucketRateLimiter(
            config.anonymous_burst, config.anonymous_requests_per_minute / 60
        )
        self._grants: dict[str, _GrantBucket] = {}
        self._active = 0

    async def anonymous(self) -> bool:
        """Spend one profile-wide auth budget, regardless of claimed client IP."""
        return await self._anonymous.consume()

    async def acquire(self, grant_id: str) -> None:
        """Admit without queuing; keep the slot until the actual response ends."""
        if self._active >= self._config.max_concurrent_operations:
            raise RemoteLimitError(
                "Remote concurrency limit reached.", reason="concurrency"
            )
        now = time.monotonic()
        bucket = self._grants.get(grant_id)
        if bucket is None:
            refill_seconds = (
                60
                * self._config.protected_burst
                / self._config.protected_requests_per_minute
            )
            # Only a completely refilled idle bucket may disappear: eviction
            # must never let a connection replenish a depleted budget early.
            self._grants = {
                key: value
                for key, value in self._grants.items()
                if now - value.touched < refill_seconds
            }
            if len(self._grants) >= _MAX_TRACKED_GRANTS:
                raise RemoteLimitError(
                    "Remote rate cache capacity reached.", reason="capacity"
                )
            bucket = _GrantBucket(
                TokenBucketRateLimiter(
                    self._config.protected_burst,
                    self._config.protected_requests_per_minute / 60,
                ),
                now,
            )
            self._grants[grant_id] = bucket
        bucket.touched = now
        if not await bucket.limiter.consume():
            raise RemoteLimitError("Remote request rate limit reached.", reason="rate")
        if self._active >= self._config.max_concurrent_operations:
            raise RemoteLimitError(
                "Remote concurrency limit reached.", reason="concurrency"
            )
        self._active += 1

    def release(self) -> None:
        """Release exactly one admitted request on its owning event loop."""
        if self._active <= 0:
            raise RuntimeError("Remote concurrency release has no admission.")
        self._active -= 1
