"""Revocation coordinates dispatch, synchronous commits and asynchronous sends."""

import asyncio
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, PropertyMock, create_autospec, patch

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.models import GrantApproval
from moneybin.mcp.remote.state import RemoteGrant, RemoteStateError, RemoteStateStore
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.request_lifetime import PublicationCancelledError


@dataclass
class Clock:
    """Advance wall and monotonic clocks independently of real time."""

    wall: datetime = datetime(2026, 11, 8, tzinfo=UTC)
    ticks: float = 100.0

    def advance(self, seconds: float) -> None:
        self.wall += timedelta(seconds=seconds)
        self.ticks += seconds

    def now(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.ticks


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def connection() -> VerifiedConnection:
    return VerifiedConnection(
        issuer="https://identity.example.test",
        subject="synthetic-owner",
        client_id="synthetic-client",
        connection_id="synthetic-connection",
        resource="https://remote.example.test/mcp",
    )


@pytest.fixture
def grant(connection: VerifiedConnection, clock: Clock) -> RemoteGrant:
    return RemoteGrant(
        id="synthetic-grant",
        approval=GrantApproval(
            connection=connection,
            operations=frozenset({"reports.read"}),
            classes=frozenset({DataClass.AGGREGATE}),
            purpose="Synthetic test",
            expires_at=clock.wall + timedelta(hours=1),
            policy_version="1",
        ),
        revision=1,
        revoked=False,
        epoch="synthetic-epoch",
    )


@pytest.fixture
def state(grant: RemoteGrant) -> RemoteStateStore:
    store = create_autospec(RemoteStateStore, instance=True)
    store.get_grant = AsyncMock(return_value=grant)
    store.revoke = AsyncMock(return_value=1)
    return store


@pytest.fixture
def authority(state: RemoteStateStore, clock: Clock) -> RemoteAuthority:
    return RemoteAuthority(
        state,
        RemoteMCPConfig(),
        now=clock.now,
        monotonic=clock.monotonic,
    )


def activate(authority: RemoteAuthority) -> str:
    authority.heartbeat()
    return authority.unlock(timedelta(minutes=10))


async def test_restart_requires_explicit_local_unlock(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    authority.heartbeat()
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    authority.check(request)
    await authority.finish_request(request)
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)


def test_unlock_requires_healthy_monitor(authority: RemoteAuthority) -> None:
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(minutes=1))


@pytest.mark.parametrize("seconds", [0, -1, 28801])
def test_unlock_rejects_unbounded_duration(
    authority: RemoteAuthority, seconds: int
) -> None:
    authority.heartbeat()
    with pytest.raises(ValueError):
        authority.unlock(timedelta(seconds=seconds))


async def test_unknown_operation_denies_before_dispatch(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "profile.delete")


async def test_missing_or_revoked_grant_denies(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
) -> None:
    activate(authority)
    state.get_grant = AsyncMock(return_value=None)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


async def test_expired_lease_cannot_commit(
    authority: RemoteAuthority, connection: VerifiedConnection, clock: Clock
) -> None:
    authority.heartbeat()
    authority.unlock(timedelta(seconds=2))
    request = await authority.register_request(connection, "reports.read")
    clock.advance(2)
    authority.heartbeat()
    with pytest.raises(RemoteAccessDeniedError), authority.publication(request):
        pytest.fail("Expired lease entered commit")


async def test_stale_monitor_cannot_be_refreshed_into_old_authority(
    authority: RemoteAuthority, connection: VerifiedConnection, clock: Clock
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    clock.advance(3)
    authority.heartbeat()
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


@pytest.mark.parametrize("skew", [-10, 10])
async def test_clock_discontinuity_invalidates_lease(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    clock: Clock,
    skew: int,
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    clock.wall += timedelta(seconds=skew)
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)


async def test_revoke_waits_for_entered_boundary(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered = threading.Event()
    release = threading.Event()

    def commit() -> None:
        with authority.publication(request):
            entered.set()
            assert release.wait(5)

    worker = asyncio.create_task(asyncio.to_thread(commit))
    assert await asyncio.to_thread(entered.wait, 5)
    revoke = asyncio.create_task(authority.revoke(request.grant.id))
    await asyncio.sleep(0)
    assert not revoke.done()
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)
    release.set()
    await asyncio.wait_for(asyncio.gather(worker, revoke), 5)
    with pytest.raises(RemoteAccessDeniedError), authority.publication(request):
        pytest.fail("Revoked request entered a new commit")


async def test_revoke_waits_for_entered_async_send(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    revoke = asyncio.create_task(authority.revoke(request.grant.id))
    await asyncio.sleep(0)
    assert not revoke.done()
    release.set()
    await asyncio.wait_for(asyncio.gather(sender, revoke), 5)
    with pytest.raises(RemoteAccessDeniedError):
        async with authority.send_publication(request):
            pytest.fail("Revoked request entered a new send")


async def test_failed_durable_revoke_keeps_live_access_denied(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    state.revoke = AsyncMock(side_effect=OSError("synthetic storage failure"))
    with pytest.raises(OSError):
        await authority.revoke(request.grant.id)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)


@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_failed_revocation_stays_denied_after_retirement_and_reunlock(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
    failure: type[BaseException],
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    state.revoke = AsyncMock(side_effect=failure)
    with pytest.raises(failure):
        await authority.revoke(request.grant.id)
    await authority.finish_request(request)
    with pytest.raises(RemoteAccessDeniedError):
        activate(authority)
    state.put_grant = AsyncMock(return_value=grant)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.approve(grant.approval)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


async def test_worker_cancelled_before_publication_cannot_commit(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    request.lifetime.cancel()
    with pytest.raises(PublicationCancelledError), authority.publication(request):
        pytest.fail("Cancelled request entered commit")


async def test_lock_invalidates_old_requests_after_explicit_reunlock(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    first = await authority.register_request(connection, "reports.read")
    await authority.lock()
    activate(authority)
    second = await authority.register_request(connection, "reports.read")
    authority.check(second)
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(first)


async def test_changed_approval_invalidates_existing_requests(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
) -> None:
    activate(authority)
    first = await authority.register_request(connection, "reports.read")
    changed = grant.model_copy(update={"revision": 2})
    state.get_grant = AsyncMock(return_value=changed)
    second = await authority.register_request(connection, "reports.read")
    authority.check(second)
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(first)


async def test_retirement_waits_for_worker_before_forgetting_request(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    finish = asyncio.create_task(authority.finish_request(request))
    await asyncio.sleep(0)
    assert not finish.done()
    revoke = asyncio.create_task(authority.revoke(request.grant.id))
    await asyncio.sleep(0)
    assert not revoke.done()
    release.set()
    await asyncio.wait_for(asyncio.gather(sender, finish, revoke), 5)


async def test_cancelled_retirement_forgets_request_only_after_publication_drains(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    finish = asyncio.create_task(authority.finish_request(request))
    await asyncio.sleep(0)
    finish.cancel()
    await asyncio.sleep(0)
    try:
        assert not finish.done()
        assert request in authority._requests  # pyright: ignore[reportPrivateUsage]  # cancellation must retain revocation tracking until drain
        revoke = asyncio.create_task(authority.revoke(request.grant.id))
        await asyncio.sleep(0)
        assert not revoke.done()
    finally:
        release.set()
        await asyncio.wait_for(sender, 5)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(finish, 5)
    await asyncio.wait_for(revoke, 5)
    assert request not in authority._requests  # pyright: ignore[reportPrivateUsage]  # drained cancelled cleanup must release its retained request


async def test_retired_replacements_do_not_retain_grant_history(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
) -> None:
    activate(authority)
    for revision in range(1, 101):
        replacement = grant.model_copy(
            update={"id": f"synthetic-grant-{revision}", "revision": revision}
        )
        state.put_grant = AsyncMock(return_value=replacement)
        state.get_grant = AsyncMock(return_value=replacement)
        await authority.approve(replacement.approval)
        request = await authority.register_request(connection, "reports.read")
        authority.check(request)
        await authority.finish_request(request)
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(request)
    assert not authority._grants  # pyright: ignore[reportPrivateUsage]  # cache must track live requests, not approval history
    assert not authority._revoked  # pyright: ignore[reportPrivateUsage]  # retired requests cannot retain denial cache entries


async def test_retiring_one_request_preserves_shared_active_grant(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    first = await authority.register_request(connection, "reports.read")
    second = await authority.register_request(connection, "reports.read")
    await authority.finish_request(first)
    authority.check(second)
    await authority.finish_request(second)
    assert not authority._grants  # pyright: ignore[reportPrivateUsage]  # only the last request retirement releases a shared grant


async def test_pruning_other_retirement_preserves_revoked_publication_until_drain(
    authority: RemoteAuthority, connection: VerifiedConnection
) -> None:
    activate(authority)
    first = await authority.register_request(connection, "reports.read")
    second = await authority.register_request(connection, "reports.read")
    entered, release = asyncio.Event(), asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(first):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    revoking = asyncio.create_task(authority.revoke(first.grant.id))
    await asyncio.sleep(0)
    try:
        await authority.finish_request(second)
        assert not revoking.done()
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(first)
        assert first.grant.id in authority._revoked  # pyright: ignore[reportPrivateUsage]  # an entered request retains its denial until retirement
    finally:
        release.set()
        await asyncio.wait_for(sender, 5)
    await asyncio.wait_for(revoking, 5)
    await authority.finish_request(first)
    assert not authority._grants  # pyright: ignore[reportPrivateUsage]  # fully drained retirement releases the last grant snapshot
    assert not authority._revoked  # pyright: ignore[reportPrivateUsage]  # no registered request remains to protect with a live denial


@pytest.mark.parametrize("scope", ["grant", "connection", "all"])
async def test_retired_revocations_do_not_retain_grant_history(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
    scope: str,
) -> None:
    for revision in range(1, 41):
        recipient = connection.model_copy(
            update={"connection_id": f"synthetic-connection-{revision}"}
        )
        current = grant.model_copy(
            update={
                "id": f"synthetic-grant-{revision}",
                "revision": revision,
                "approval": grant.approval.model_copy(update={"connection": recipient}),
            }
        )
        state.get_grant = AsyncMock(return_value=current)
        activate(authority)
        request = await authority.register_request(recipient, "reports.read")
        if scope == "connection":
            await authority.revoke_connection(recipient)
        else:
            await authority.revoke(None if scope == "all" else current.id)
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(request)
        await authority.finish_request(request)
    assert not authority._grants  # pyright: ignore[reportPrivateUsage]  # completed revocations cannot accumulate cached snapshots
    assert not authority._revoked  # pyright: ignore[reportPrivateUsage]  # durable revocation controls future admission after retirement


async def test_revoking_unknown_grants_does_not_accumulate_live_denials(
    authority: RemoteAuthority,
) -> None:
    for revision in range(100):
        await authority.revoke(f"synthetic-unknown-{revision}")
    assert not authority._revoked  # pyright: ignore[reportPrivateUsage]  # no live request needs these durable-only revocations


async def test_pruning_retired_grants_preserves_connection_tombstone(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    await authority.revoke_connection(connection)
    await authority.finish_request(request)
    replacement = grant.model_copy(update={"id": "synthetic-reapproval", "revision": 2})
    state.put_grant = AsyncMock(return_value=replacement)
    state.get_grant = AsyncMock(return_value=replacement)
    await authority.approve(replacement.approval)
    activate(authority)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


async def test_connection_tombstone_overflow_denies_all_and_drains_before_ack(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from prometheus_client import REGISTRY

    before = (
        REGISTRY.get_sample_value(
            "moneybin_remote_denials_total",
            {"reason": "capacity", "operation": "unknown"},
        )
        or 0
    )
    monkeypatch.setattr("moneybin.mcp.remote.authority._MAX_DENIED_CONNECTIONS", 2)
    for index in range(2):
        await authority.revoke_connection(
            connection.model_copy(
                update={"connection_id": f"synthetic-retired-{index}"}
            )
        )
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered, release = asyncio.Event(), asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    overflow = asyncio.create_task(
        authority.revoke_connection(
            connection.model_copy(update={"connection_id": "synthetic-overflow"})
        )
    )
    await asyncio.sleep(0)
    try:
        assert not overflow.done()
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(request)
    finally:
        release.set()
        await asyncio.wait_for(sender, 5)
    await asyncio.wait_for(overflow, 5)
    await authority.finish_request(request)
    for index in range(10):
        await authority.revoke_connection(
            connection.model_copy(update={"connection_id": f"synthetic-later-{index}"})
        )
    assert len(authority._denied_connections) == 2  # pyright: ignore[reportPrivateUsage]  # a full tombstone cache cannot grow or evict old identities
    assert (
        REGISTRY.get_sample_value(
            "moneybin_remote_denials_total",
            {"reason": "capacity", "operation": "unknown"},
        )
        == before + 1
    )
    with pytest.raises(RemoteAccessDeniedError):
        activate(authority)
    state.put_grant = AsyncMock(return_value=grant)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.approve(grant.approval)
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


async def test_new_approval_cancels_prior_requests_before_persisting(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
) -> None:
    activate(authority)
    first = await authority.register_request(connection, "reports.read")

    async def save(approval: GrantApproval) -> RemoteGrant:
        assert approval == grant.approval
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(first)
        return grant.model_copy(update={"id": "new-grant", "revision": 2})

    state.put_grant = AsyncMock(side_effect=save)
    approved = await authority.approve(grant.approval)
    assert approved.id == "new-grant"


@pytest.mark.parametrize("failure", ["lookup", "approval", "revocation"])
async def test_storage_failure_invalidates_all_existing_authority(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
    failure: str,
) -> None:
    activate(authority)
    old = await authority.register_request(connection, "reports.read")
    broken = AsyncMock(side_effect=RemoteStateError("Synthetic authority unavailable"))
    with pytest.raises(RemoteStateError):
        if failure == "lookup":
            state.get_grant = broken
            await authority.register_request(connection, "reports.read")
        elif failure == "approval":
            state.put_grant = broken
            other = connection.model_copy(update={"connection_id": "other-connection"})
            await authority.approve(
                grant.approval.model_copy(update={"connection": other})
            )
        else:
            state.revoke = broken
            await authority.revoke("another-grant")
    with pytest.raises(RemoteAccessDeniedError), authority.publication(old):
        pytest.fail("Unusable durable authority permitted a commit")
    with pytest.raises(RemoteAccessDeniedError):
        async with authority.send_publication(old):
            pytest.fail("Unusable durable authority permitted a send")


@pytest.mark.parametrize("cancel_lock", [False, True])
async def test_unlock_cannot_overtake_lock_draining_an_entered_send(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    cancel_lock: bool,
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    locking = asyncio.create_task(authority.lock())
    await asyncio.sleep(0)
    if cancel_lock:
        locking.cancel()
        await asyncio.sleep(0)
    with pytest.raises(RemoteAccessDeniedError):
        activate(authority)
    assert not locking.done()
    release.set()
    await sender
    if cancel_lock:
        with pytest.raises(asyncio.CancelledError):
            await locking
    else:
        await locking
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")


async def test_detected_store_failure_elsewhere_denies_existing_publication(
    authority: RemoteAuthority, connection: VerifiedConnection, state: RemoteStateStore
) -> None:
    activate(authority)
    request = await authority.register_request(connection, "reports.read")
    with patch.object(
        type(state), "is_available", new_callable=PropertyMock, create=True
    ) as available:
        available.return_value = False
        with pytest.raises(RemoteAccessDeniedError), authority.publication(request):
            pytest.fail("Failed or closed storage retained live authority")


async def test_connection_revocation_drains_expired_grant_send(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    state: RemoteStateStore,
    grant: RemoteGrant,
    clock: Clock,
) -> None:
    activate(authority)
    short = grant.model_copy(
        update={
            "approval": grant.approval.model_copy(
                update={"expires_at": clock.wall + timedelta(seconds=1)}
            )
        }
    )
    state.get_grant = AsyncMock(return_value=short)
    request = await authority.register_request(connection, "reports.read")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def send() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    sender = asyncio.create_task(send())
    await entered.wait()
    clock.advance(2)
    state.get_grant = AsyncMock(return_value=None)
    state.revoke_connection = AsyncMock(return_value=1)
    revoking = asyncio.create_task(authority.revoke_connection(connection))
    await asyncio.sleep(0)
    assert not revoking.done()
    release.set()
    await asyncio.wait_for(asyncio.gather(sender, revoking), 5)
    state.revoke_connection.assert_awaited_once_with(connection)
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)


@pytest.mark.parametrize("scope", ["all", "grant", "connection"])
async def test_owner_revocation_records_one_completed_event(
    authority: RemoteAuthority, connection: VerifiedConnection, scope: str
) -> None:
    from prometheus_client import REGISTRY

    before = (
        REGISTRY.get_sample_value(
            "moneybin_remote_revocations_total", {"reason": "owner"}
        )
        or 0
    )
    if scope == "connection":
        await authority.revoke_connection(connection)
    else:
        await authority.revoke(None if scope == "all" else "synthetic-grant")
    assert (
        REGISTRY.get_sample_value(
            "moneybin_remote_revocations_total", {"reason": "owner"}
        )
        == before + 1
    )


async def test_failed_durable_revocation_is_not_recorded_as_completed(
    authority: RemoteAuthority, state: RemoteStateStore
) -> None:
    from prometheus_client import REGISTRY

    before = (
        REGISTRY.get_sample_value(
            "moneybin_remote_revocations_total", {"reason": "owner"}
        )
        or 0
    )
    state.revoke = AsyncMock(side_effect=OSError("synthetic storage error"))
    with pytest.raises(OSError):
        await authority.revoke(None)
    assert (
        REGISTRY.get_sample_value(
            "moneybin_remote_revocations_total", {"reason": "owner"}
        )
        or 0
    ) == before
