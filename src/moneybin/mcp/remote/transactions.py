"""Bounded session-local OAuth transaction lifetimes over anchored storage."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any, SupportsFloat

from key_value.aio.protocols.key_value import AsyncKeyValue
from key_value.aio.wrappers.base import BaseWrapper

TRANSACTION_COLLECTION = "mcp-oauth-transactions"
_CODE_COLLECTION = "mcp-authorization-codes"
_GUARDED_COLLECTIONS = frozenset({TRANSACTION_COLLECTION, _CODE_COLLECTION})
_MAX_TOTAL_IDS = 10000
VOLATILE_OAUTH_COLLECTIONS = (
    TRANSACTION_COLLECTION,
    "mcp-consent-csrf-tokens",
    _CODE_COLLECTION,
)


class TransactionCapacityError(RuntimeError):
    """Pending or retired transaction capacity is exhausted without eviction."""


class TransactionExpiredError(RuntimeError):
    """Original lifetime or clock integrity no longer permits this transaction."""


class BoundedTransactionStore(BaseWrapper):
    """Session startup must clear volatile collections before this wrapper is used."""

    def __init__(
        self,
        key_value: AsyncKeyValue,
        *,
        max_pending: int,
        max_age: int,
        max_total_ids: int = _MAX_TOTAL_IDS,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        """Wrap explicit storage with finite transaction and retired-ID limits."""
        if not (
            type(max_pending) is int
            and 0 < max_pending <= 100
            and type(max_age) is int
            and 0 < max_age <= 300
            and type(max_total_ids) is int
            and 0 < max_total_ids <= _MAX_TOTAL_IDS
        ):
            raise ValueError("Invalid OAuth transaction bounds")
        self.key_value = key_value
        self._max_pending, self._max_age, self._max_total_ids = (
            max_pending,
            max_age,
            max_total_ids,
        )
        self._clock, self._monotonic = clock, monotonic
        self._lock = asyncio.Lock()
        self._records: dict[tuple[str | None, str], tuple[float, float, float]] = {}
        self._pending: set[tuple[str | None, str]] = set()
        self._last: tuple[float, float] | None = None
        self._clock_failed = False

    def _now(self) -> tuple[float, float]:
        wall, ticks = self._clock(), self._monotonic()
        if (
            self._clock_failed
            or not math.isfinite(wall)
            or not math.isfinite(ticks)
            or (
                self._last is not None
                and (wall < self._last[0] or ticks < self._last[1])
            )
        ):
            self._clock_failed = True
            raise TransactionExpiredError("OAuth transaction clock is unavailable")
        self._last = wall, ticks
        return wall, ticks

    async def _purge(self, wall: float, ticks: float) -> None:
        for key in tuple(self._pending):
            _, wall_end, ticks_end = self._records[key]
            if wall >= wall_end or ticks >= ticks_end:
                await self.key_value.delete(key[1], collection=key[0])
                self._pending.remove(key)

    async def check_admission(self) -> None:
        """Refuse capacity before starting a browser transaction."""
        async with self._lock:
            await self._purge(*self._now())
            if (
                len(self._pending) >= self._max_pending
                or len(self._records) >= self._max_total_ids
            ):
                raise TransactionCapacityError(
                    "OAuth transaction capacity is exhausted"
                )

    async def ttl(
        self, key: str, *, collection: str | None = None
    ) -> tuple[dict[str, Any] | None, float | None]:
        """Read only within the original wall and monotonic deadlines."""
        if collection not in _GUARDED_COLLECTIONS:
            return await super().ttl(key, collection=collection)
        async with self._lock:
            wall, ticks = self._now()
            await self._purge(wall, ticks)
            record_key = (collection, key)
            if record_key not in self._pending:
                return None, None
            value = await self.key_value.get(key, collection=collection)
            if value is None:
                self._pending.remove(record_key)
                return None, None
            # Storage IO counts against the original callback deadline too.
            wall, ticks = self._now()
            await self._purge(wall, ticks)
            if record_key not in self._pending:
                return None, None
            _, wall_end, ticks_end = self._records[record_key]
            return value, min(wall_end - wall, ticks_end - ticks)

    async def get(
        self, key: str, *, collection: str | None = None
    ) -> dict[str, Any] | None:
        """Read through the same absolute transaction lifetime check."""
        return (await self.ttl(key, collection=collection))[0]

    async def put(
        self,
        key: str,
        value: Mapping[str, Any],
        *,
        collection: str | None = None,
        ttl: SupportsFloat | None = None,
    ) -> None:
        """Preserve the first creation deadline and refuse admission without eviction."""
        if collection not in _GUARDED_COLLECTIONS:
            return await super().put(key, value, collection=collection, ttl=ttl)
        async with self._lock:
            wall, ticks = self._now()
            await self._purge(wall, ticks)
            created = value.get("created_at")
            if (
                isinstance(created, bool)
                or not isinstance(created, (int, float))
                or not math.isfinite(created)
                or not 0 <= wall - created < self._max_age
            ):
                raise TransactionExpiredError("OAuth transaction creation is invalid")
            record_key = (collection, key)
            old = self._records.get(record_key)
            if old is not None and (
                record_key not in self._pending or old[0] != created
            ):
                raise TransactionExpiredError("OAuth transaction cannot be restarted")
            if old is None and (
                len(self._pending) >= self._max_pending
                or len(self._records) >= self._max_total_ids
            ):
                raise TransactionCapacityError(
                    "OAuth transaction capacity is exhausted"
                )
            remaining = self._max_age - (wall - created)
            if ttl is not None:
                requested = float(ttl)
                if not math.isfinite(requested) or requested <= 0:
                    raise TransactionExpiredError(
                        "OAuth transaction lifetime is invalid"
                    )
                remaining = min(remaining, requested)
            wall_end, ticks_end = wall + remaining, ticks + remaining
            if old is not None:
                wall_end, ticks_end = min(wall_end, old[1]), min(ticks_end, old[2])
            await self.key_value.put(key, value, collection=collection, ttl=remaining)
            self._records[record_key] = created, wall_end, ticks_end
            self._pending.add(record_key)

    async def delete(self, key: str, *, collection: str | None = None) -> bool:
        """Retire a transaction without permitting its identifier to restart."""
        if collection not in _GUARDED_COLLECTIONS:
            return await super().delete(key, collection=collection)
        async with self._lock:
            result = await self.key_value.delete(key, collection=collection)
            self._pending.discard((collection, key))
            return result

    @staticmethod
    def _reject_batch(collection: str | None) -> None:
        if collection in _GUARDED_COLLECTIONS:
            raise NotImplementedError("OAuth transaction batches are not supported")

    async def get_many(
        self, keys: Sequence[str], *, collection: str | None = None
    ) -> list[dict[str, Any] | None]:
        """Preserve bulk reads only outside the guarded transaction collection."""
        self._reject_batch(collection)
        return await super().get_many(keys, collection=collection)

    async def ttl_many(
        self, keys: Sequence[str], *, collection: str | None = None
    ) -> list[tuple[dict[str, Any] | None, float | None]]:
        """Preserve bulk TTL reads only outside the guarded collection."""
        self._reject_batch(collection)
        return await super().ttl_many(keys, collection=collection)

    async def put_many(
        self,
        keys: Sequence[str],
        values: Sequence[Mapping[str, Any]],
        *,
        collection: str | None = None,
        ttl: SupportsFloat | None = None,
    ) -> None:
        """Reject bulk transaction writes that could bypass atomic admission."""
        self._reject_batch(collection)
        return await super().put_many(keys, values, collection=collection, ttl=ttl)

    async def delete_many(
        self, keys: Sequence[str], *, collection: str | None = None
    ) -> int:
        """Preserve bulk deletion only outside the guarded collection."""
        self._reject_batch(collection)
        return await super().delete_many(keys, collection=collection)
