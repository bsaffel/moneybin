"""OAuth transaction limits preserve original deadlines and refuse eviction."""

from dataclasses import dataclass
from typing import Any
from unittest.mock import patch

import pytest
from key_value.aio.stores.memory import MemoryStore


@dataclass
class Clock:
    """Advance wall and monotonic time independently of the test runtime."""

    wall: float = 1000.0
    ticks: float = 100.0

    def advance(self, seconds: float) -> None:
        self.wall += seconds
        self.ticks += seconds


def bounded(clock: Clock, *, pending: int = 100, total: int = 10000):
    from moneybin.mcp.remote.transactions import BoundedTransactionStore

    return BoundedTransactionStore(
        MemoryStore(),
        max_pending=pending,
        max_age=300,
        max_total_ids=total,
        clock=lambda: clock.wall,
        monotonic=lambda: clock.ticks,
    )


async def test_pending_capacity_refuses_without_eviction() -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        TransactionCapacityError,
    )

    clock = Clock()
    store = bounded(clock, pending=2)
    for key in ("a", "b"):
        await store.put(
            key, {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION
        )
    with pytest.raises(TransactionCapacityError):
        await store.put(
            "c", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION
        )
    assert await store.get("a", collection=TRANSACTION_COLLECTION) is not None
    with pytest.raises(TransactionCapacityError):
        await store.check_admission()
    clock.advance(300)
    await store.check_admission()


async def test_update_and_shorter_ttl_cannot_extend_first_deadline() -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        TransactionExpiredError,
    )

    clock = Clock()
    store = bounded(clock)
    value = {"created_at": clock.wall}
    await store.put("a", value, collection=TRANSACTION_COLLECTION, ttl=5)
    clock.advance(4)
    await store.put("a", value, collection=TRANSACTION_COLLECTION, ttl=300)
    assert (await store.ttl("a", collection=TRANSACTION_COLLECTION))[1] == 1
    clock.advance(1)
    assert await store.get("a", collection=TRANSACTION_COLLECTION) is None
    with pytest.raises(TransactionExpiredError):
        await store.put(
            "a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION
        )


async def test_retired_ids_are_bounded_without_reusing_old_ids() -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        TransactionCapacityError,
        TransactionExpiredError,
    )

    clock = Clock()
    store = bounded(clock, total=2)
    await store.put("a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION)
    await store.delete("a", collection=TRANSACTION_COLLECTION)
    with pytest.raises(TransactionExpiredError):
        await store.put(
            "a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION
        )
    await store.put("b", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION)
    with pytest.raises(TransactionCapacityError):
        await store.put(
            "c", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION
        )
    assert await store.get("b", collection=TRANSACTION_COLLECTION) is not None


@pytest.mark.parametrize(
    "created", [None, True, "1000", 1001, 700, float("nan"), float("inf")]
)
async def test_invalid_creation_instants_deny(created: object) -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        TransactionExpiredError,
    )

    store = bounded(Clock())
    with pytest.raises(TransactionExpiredError):
        await store.put("a", {"created_at": created}, collection=TRANSACTION_COLLECTION)


@pytest.mark.parametrize(
    "field,value",
    [("wall", 999), ("ticks", 99), ("wall", float("nan")), ("ticks", float("inf"))],
)
async def test_clock_failure_remains_denied_after_clock_recovers(
    field: str, value: float
) -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        TransactionExpiredError,
    )

    clock = Clock()
    store = bounded(clock)
    await store.put("a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION)
    setattr(clock, field, value)
    with pytest.raises(TransactionExpiredError):
        await store.get("a", collection=TRANSACTION_COLLECTION)
    clock.wall, clock.ticks = 1001, 101
    with pytest.raises(TransactionExpiredError):
        await store.get("a", collection=TRANSACTION_COLLECTION)


async def test_monotonic_expiry_survives_slow_wall_clock() -> None:
    from moneybin.mcp.remote.transactions import TRANSACTION_COLLECTION

    clock = Clock()
    store = bounded(clock)
    await store.put("a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION)
    clock.ticks += 300
    assert await store.get("a", collection=TRANSACTION_COLLECTION) is None


@pytest.mark.parametrize(
    "method,args",
    [
        ("get_many", (["a"],)),
        ("put_many", (["a"], [{"created_at": 1000}])),
        ("ttl_many", (["a"],)),
        ("delete_many", (["a"],)),
    ],
)
async def test_transaction_batch_api_cannot_bypass_limits(
    method: str, args: tuple[object, ...]
) -> None:
    from moneybin.mcp.remote.transactions import TRANSACTION_COLLECTION

    store = bounded(Clock())
    with pytest.raises(NotImplementedError):
        await getattr(store, method)(*args, collection=TRANSACTION_COLLECTION)


async def test_other_collections_preserve_public_storage_api() -> None:
    store = bounded(Clock())
    await store.put_many(["a", "b"], [{"v": 1}, {"v": 2}], collection="clients")
    assert await store.get_many(["a", "b"], collection="clients") == [
        {"v": 1},
        {"v": 2},
    ]
    assert await store.delete_many(["a", "b"], collection="clients") == 2


async def test_authorization_codes_share_pending_capacity_and_absolute_deadline() -> (
    None
):
    from moneybin.mcp.remote.transactions import (
        BoundedTransactionStore,
        TransactionCapacityError,
    )

    clock = Clock()
    store = BoundedTransactionStore(
        MemoryStore(),
        max_pending=1,
        max_age=5,
        clock=lambda: clock.wall,
        monotonic=lambda: clock.ticks,
    )
    await store.put(
        "code",
        {"created_at": clock.wall, "expires_at": clock.wall + 300},
        collection="mcp-authorization-codes",
        ttl=300,
    )
    with pytest.raises(TransactionCapacityError):
        await store.check_admission()
    clock.advance(5)
    assert await store.get("code", collection="mcp-authorization-codes") is None
    await store.check_admission()


async def test_slow_storage_cannot_release_a_transaction_after_its_deadline() -> None:
    from moneybin.mcp.remote.transactions import (
        TRANSACTION_COLLECTION,
        BoundedTransactionStore,
    )

    clock = Clock()
    backend = MemoryStore()
    store = BoundedTransactionStore(
        backend,
        max_pending=100,
        max_age=300,
        clock=lambda: clock.wall,
        monotonic=lambda: clock.ticks,
    )
    await store.put("a", {"created_at": clock.wall}, collection=TRANSACTION_COLLECTION)
    read = backend.get

    async def slow_read(
        key: str, *, collection: str | None = None
    ) -> dict[str, Any] | None:
        clock.advance(300)
        return await read(key, collection=collection)

    with patch.object(backend, "get", slow_read):
        assert await store.get("a", collection=TRANSACTION_COLLECTION) is None
