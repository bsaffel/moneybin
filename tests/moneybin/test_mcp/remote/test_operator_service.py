"""Local owner commands verify identity and lifecycle before granting authority."""

import asyncio
import importlib
import threading
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from pathlib import Path

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.control import (
    ApproveRequest,
    LocalControlError,
    LockRequest,
    RevokeRequest,
    StatusRequest,
    StopRequest,
    UnlockRequest,
)
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)

pytestmark = pytest.mark.unit


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[RemoteStateStore]:
    state = await RemoteStateStore.initialize(
        make_deployment(tmp_path), MemorySecrets(), max_size_bytes=67108864
    )
    try:
        yield state
    finally:
        await state.close()


def service(
    store: RemoteStateStore,
    verify_key: Callable[[Path, SecretStore], None] | None = None,
    *,
    healthy: Callable[[], bool] = lambda: True,
    known: bool = True,
    generation: str | None = None,
    stop_requested: Callable[[], None] | None = None,
):
    module = importlib.import_module("moneybin.mcp.remote.operator")
    authority = RemoteAuthority(store, RemoteMCPConfig())
    authority.heartbeat()

    async def verified(connection: VerifiedConnection) -> bool:
        return known and connection == make_connection(store.deployment)

    return authority, module.LocalOperator(
        store.deployment,
        authority,
        database_path=store.deployment.state_dir.parent / "synthetic.duckdb",
        session_healthy=healthy,
        verified_connection=verified,
        generation=generation,
        verify_key=verify_key,
        stop_requested=stop_requested,
    )


@pytest.mark.parametrize("generation", [None, "b" * 32])
async def test_review_approval_requires_same_worker_generation(
    store: RemoteStateStore, generation: str | None
) -> None:
    _, owner = service(store, generation=generation)
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"reports.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    request = ApproveRequest(
        deployment_digest=store.deployment.identity_digest,
        approval=approval,
        expected_generation="a" * 32,
        require_unapproved=True,
    )
    with pytest.raises(LocalControlError):
        await owner.handle(request)
    assert await store.get_grant_record(approval.connection) is None


async def test_review_approval_cannot_replace_or_restore_a_grant(
    store: RemoteStateStore,
) -> None:
    _, owner = service(store, generation="a" * 32)
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"reports.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    request = ApproveRequest(
        deployment_digest=store.deployment.identity_digest,
        approval=approval,
        expected_generation="a" * 32,
        require_unapproved=True,
    )
    outcomes = await asyncio.gather(
        owner.handle(request), owner.handle(request), return_exceptions=True
    )
    assert sum(isinstance(result, dict) for result in outcomes) == 1
    assert sum(isinstance(result, RemoteAccessDeniedError) for result in outcomes) == 1
    grant = await store.get_grant(approval.connection)
    assert grant is not None
    await owner.handle(
        RevokeRequest(
            deployment_digest=store.deployment.identity_digest, grant_id=grant.id
        )
    )
    with pytest.raises(RemoteAccessDeniedError):
        await owner.handle(request)
    revoked = await store.get_grant_record(approval.connection)
    assert revoked is not None and revoked.revoked and revoked.id == grant.id


async def test_safe_commands_never_verify_key_or_unlock(
    store: RemoteStateStore,
) -> None:
    def forbidden(path: Path, secrets: SecretStore) -> None:
        pytest.fail("Only explicit unlock may verify financial database access")

    authority, owner = service(store, forbidden)
    deployment = store.deployment
    digest = deployment.identity_digest
    approval = make_approval(deployment).model_copy(
        update={
            "operations": frozenset({"reports.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    status = await owner.handle(StatusRequest(deployment_digest=digest))
    assert status == {
        "deployment_digest": digest,
        "profile": "alpha",
        "resource": "https://mcp-alpha.example.test/mcp",
        "issuer": "https://id-alpha.example.test",
        "locked": True,
        "expires_at": None,
        "available": True,
    }
    approved = await owner.handle(
        ApproveRequest(approval=approval, deployment_digest=digest)
    )
    grant = await store.get_grant(approval.connection)
    assert grant is not None
    assert approval.expires_at is not None
    assert approved == {
        "deployment_digest": digest,
        "grant_id": grant.id,
        "expires_at": approval.expires_at.isoformat(),
    }
    await owner.handle(LockRequest(deployment_digest=digest))
    assert await store.get_grant(approval.connection) == grant
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(approval.connection, "reports.read")
    reply = await owner.handle(RevokeRequest(deployment_digest=digest))
    assert reply == {"withdrawn": True, "deployment_digest": digest}
    assert await store.get_grant(approval.connection) is None


@pytest.mark.parametrize("digest", [None, "0" * 64])
@pytest.mark.parametrize(
    "command", ["status", "lock", "stop", "revoke", "unlock", "approve"]
)
async def test_wrong_deployment_has_no_effect(
    store: RemoteStateStore, digest: str | None, command: str
) -> None:
    def forbidden(path: Path, secrets: SecretStore) -> None:
        pytest.fail("Wrong deployment reached key verification")

    authority, owner = service(store, forbidden)
    approval = make_approval(store.deployment)
    grant = await store.put_grant(approval)
    authority.unlock(timedelta(minutes=1))
    request = await authority.register_request(approval.connection, "reports_get")
    requests = {
        "status": StatusRequest(deployment_digest=digest),
        "lock": LockRequest(deployment_digest=digest),
        "stop": StopRequest(deployment_digest=digest),
        "revoke": RevokeRequest(deployment_digest=digest),
        "unlock": UnlockRequest(duration_seconds=60, deployment_digest=digest),
        "approve": ApproveRequest(approval=approval, deployment_digest=digest),
    }
    with pytest.raises(LocalControlError):
        await owner.handle(requests[command])
    authority.check(request)
    assert await store.get_grant(approval.connection) == grant
    await authority.finish_request(request)


async def test_known_oauth_connection_without_assistant_proof_cannot_be_remembered(
    store: RemoteStateStore,
) -> None:
    from tests.moneybin.test_mcp.remote.test_state import make_remembered_approval

    _, owner = service(store, generation="a" * 32)
    approval = make_remembered_approval(store.deployment)
    with pytest.raises(LocalControlError):
        await owner.handle(
            ApproveRequest(
                deployment_digest=store.deployment.identity_digest,
                approval=approval,
                expected_generation="a" * 32,
                require_unapproved=True,
            )
        )
    assert await store.get_grant_record(approval.connection) is None


async def test_resume_verifies_key_and_generation(store: RemoteStateStore) -> None:
    from moneybin.services.remote_access.control import ResumeRequest

    calls: list[Path] = []
    authority, owner = service(
        store, lambda path, _: calls.append(path), generation="a" * 32
    )
    digest = store.deployment.identity_digest
    with pytest.raises(LocalControlError):
        await owner.handle(
            ResumeRequest(deployment_digest=digest, expected_generation="b" * 32)
        )
    assert not calls
    reply = await owner.handle(
        ResumeRequest(deployment_digest=digest, expected_generation="a" * 32)
    )
    assert calls == [store.deployment.state_dir.parent / "synthetic.duckdb"]
    assert reply["generation"] == "a" * 32
    assert reply["session_bound"] is True
    assert authority.status() == (False, None, True)


async def test_only_explicit_unlock_verifies_pinned_key_off_event_loop(
    store: RemoteStateStore,
) -> None:
    main_thread = threading.get_ident()
    calls: list[Path] = []

    def verify(path: Path, secrets: SecretStore) -> None:
        assert threading.get_ident() != main_thread
        assert secrets.profile == "alpha"
        calls.append(path)

    authority, owner = service(store, verify)
    reply = await owner.handle(
        UnlockRequest(
            duration_seconds=60, deployment_digest=store.deployment.identity_digest
        )
    )
    assert calls == [store.deployment.state_dir.parent / "synthetic.duckdb"]
    assert reply["locked"] is False
    assert isinstance(reply["expires_at"], str)
    assert "lease_id" not in reply
    authority.heartbeat()
    assert await owner.handle(
        StatusRequest(deployment_digest=store.deployment.identity_digest)
    ) == {
        "deployment_digest": store.deployment.identity_digest,
        "profile": "alpha",
        "resource": store.deployment.resource_url,
        "issuer": store.deployment.identity_issuer,
        "locked": False,
        "expires_at": reply["expires_at"],
        "available": True,
    }


@pytest.mark.parametrize(
    "interruption", ["failure", "cancel", "lock", "revoke", "monitor", "session"]
)
async def test_interrupted_key_verification_never_creates_lease(
    store: RemoteStateStore, interruption: str
) -> None:
    entered, release = threading.Event(), threading.Event()
    healthy = [True]

    def verify(path: Path, secrets: SecretStore) -> None:
        entered.set()
        assert release.wait(5)
        if interruption == "failure":
            raise OSError("Synthetic credential denial")

    authority, owner = service(store, verify, healthy=lambda: healthy[0])
    digest = store.deployment.identity_digest
    unlocking = asyncio.create_task(
        owner.handle(UnlockRequest(duration_seconds=60, deployment_digest=digest))
    )
    assert await asyncio.to_thread(entered.wait, 5)
    pending = None
    try:
        if interruption == "cancel":
            unlocking.cancel()
        elif interruption == "lock":
            pending = asyncio.create_task(
                owner.handle(LockRequest(deployment_digest=digest))
            )
        elif interruption == "revoke":
            pending = asyncio.create_task(
                owner.handle(RevokeRequest(deployment_digest=digest))
            )
        elif interruption == "monitor":
            authority.monitor_failed()
            authority.heartbeat()
        elif interruption == "session":
            healthy[0] = False
        await asyncio.sleep(0)
    finally:
        release.set()
    with pytest.raises((
        LocalControlError,
        RemoteAccessDeniedError,
        asyncio.CancelledError,
    )):
        await unlocking
    if pending is not None:
        await pending
    status = await owner.handle(StatusRequest(deployment_digest=digest))
    assert status["locked"] is True


@pytest.mark.parametrize(
    "invalid",
    [
        "unknown",
        "policy",
        "operation",
        "empty",
        "unresolved",
        "internal",
        "floored",
        "foreign",
    ],
)
async def test_approval_rejects_unverified_or_unbounded_terms(
    store: RemoteStateStore, invalid: str
) -> None:
    from moneybin.privacy.taxonomy import DataClass

    _, owner = service(store, known=invalid != "unknown")
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"reports.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    if invalid == "policy":
        approval = approval.model_copy(update={"policy_version": "obsolete"})
    elif invalid == "operation":
        approval = approval.model_copy(
            update={"operations": frozenset({"admin.delete"})}
        )
    elif invalid == "empty":
        approval = approval.model_copy(update={"operations": frozenset()})
    elif invalid in {"unresolved", "internal", "floored"}:
        approval = approval.model_copy(
            update={
                "classes": frozenset({
                    invalid if invalid == "floored" else DataClass(invalid)
                })
            }
        )
    elif invalid == "foreign":
        approval = approval.model_copy(
            update={
                "connection": approval.connection.model_copy(
                    update={"resource": "https://foreign.example.test/mcp"}
                )
            }
        )
    with pytest.raises(LocalControlError):
        await owner.handle(
            ApproveRequest(
                approval=approval, deployment_digest=store.deployment.identity_digest
            )
        )
    assert await store.get_grant(make_connection(store.deployment)) is None


def test_intent_survives_healthy_locked_heartbeat(store: RemoteStateStore) -> None:
    authority, _ = service(store)
    intent = authority.begin_unlock()
    authority.heartbeat()
    authority.unlock(timedelta(seconds=60), intent=intent)


async def test_explicit_lock_invalidates_even_already_locked_intent(
    store: RemoteStateStore,
) -> None:
    authority, _ = service(store)
    intent = authority.begin_unlock()
    await authority.lock()
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(seconds=60), intent=intent)


async def test_session_loss_during_verified_connection_lookup_cannot_approve(
    store: RemoteStateStore,
) -> None:
    module = importlib.import_module("moneybin.mcp.remote.operator")
    healthy = [True]
    authority = RemoteAuthority(store, RemoteMCPConfig())

    async def verified(connection: VerifiedConnection) -> bool:
        healthy[0] = False
        return True

    owner = module.LocalOperator(
        store.deployment,
        authority,
        database_path=store.deployment.state_dir.parent / "synthetic.duckdb",
        session_healthy=lambda: healthy[0],
        verified_connection=verified,
    )
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"reports.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    with pytest.raises(LocalControlError):
        await owner.handle(
            ApproveRequest(
                approval=approval, deployment_digest=store.deployment.identity_digest
            )
        )
    assert await store.get_grant(approval.connection) is None


@pytest.mark.parametrize(
    "interruption", ["monitor", "stale", "clock", "lock", "revoke"]
)
async def test_unlock_intent_is_single_authority_and_lifecycle_bound(
    store: RemoteStateStore, interruption: str
) -> None:
    from tests.moneybin.test_mcp.remote.test_authority import Clock

    clock = Clock()
    authority = RemoteAuthority(
        store, RemoteMCPConfig(), now=clock.now, monotonic=clock.monotonic
    )
    authority.heartbeat()
    intent = authority.begin_unlock()
    other = RemoteAuthority(
        store, RemoteMCPConfig(), now=clock.now, monotonic=clock.monotonic
    )
    other.heartbeat()
    with pytest.raises(RemoteAccessDeniedError):
        other.unlock(timedelta(seconds=60), intent=intent)
    if interruption == "monitor":
        authority.monitor_failed()
    elif interruption == "stale":
        clock.advance(300)
    elif interruption == "clock":
        clock.wall += timedelta(seconds=300)
    elif interruption == "lock":
        await authority.lock()
    else:
        await authority.revoke(None)
    authority.heartbeat()
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(seconds=60), intent=intent)


async def test_default_verifier_uses_explicit_store_without_remote_env_restriction(
    store: RemoteStateStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin import database

    verified: list[Path] = []

    def verify(path: Path, *, secret_store: SecretStore) -> None:
        assert secret_store.profile == "alpha"
        assert secret_store._allow_env_fallback  # pyright: ignore[reportPrivateUsage]  # existing local recovery must remain usable
        verified.append(path)

    monkeypatch.setattr(database, "verify_database_key", verify)
    _, owner = service(store)
    await owner.handle(
        UnlockRequest(
            duration_seconds=60, deployment_digest=store.deployment.identity_digest
        )
    )
    assert verified == [store.deployment.state_dir.parent / "synthetic.duckdb"]


async def test_lock_drops_existing_database_key_cache_without_revoking_grants(
    store: RemoteStateStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin import database

    monkeypatch.setattr(database, "_cached_encryption_key", ("alpha", "synthetic-key"))
    _, owner = service(store)
    approval = make_approval(store.deployment)
    grant = await store.put_grant(approval)
    await owner.handle(LockRequest(deployment_digest=store.deployment.identity_digest))
    assert database._cached_encryption_key is None  # pyright: ignore[reportPrivateUsage]  # lock must discard pre-existing worker key references
    assert await store.get_grant(approval.connection) == grant


async def test_unlock_deadline_never_creates_a_late_lease(
    store: RemoteStateStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("moneybin.mcp.remote.operator")
    release, finished = threading.Event(), threading.Event()

    def verify(path: Path, secrets: SecretStore) -> None:
        try:
            assert release.wait(5)
        finally:
            finished.set()

    monkeypatch.setattr(module, "CONTROL_DEADLINE_SECONDS", 0.05)
    _, owner = service(store, verify)
    digest = store.deployment.identity_digest
    try:
        with pytest.raises(TimeoutError):
            await owner.handle(
                UnlockRequest(duration_seconds=60, deployment_digest=digest)
            )
    finally:
        release.set()
    assert await asyncio.to_thread(finished.wait, 5)
    assert (await owner.handle(StatusRequest(deployment_digest=digest)))[
        "locked"
    ] is True


async def test_unhealthy_session_refuses_before_verifying_database_key(
    store: RemoteStateStore,
) -> None:
    def forbidden(path: Path, secrets: SecretStore) -> None:
        pytest.fail("Unhealthy session reached financial database verification")

    _, owner = service(store, forbidden, healthy=lambda: False)
    with pytest.raises(LocalControlError):
        await owner.handle(
            UnlockRequest(
                duration_seconds=60, deployment_digest=store.deployment.identity_digest
            )
        )


@pytest.mark.parametrize("command", ["lock", "revoke", "stop"])
async def test_queued_denial_cancels_active_lease_before_key_verification_finishes(
    store: RemoteStateStore, command: str
) -> None:
    key_entered, key_release = threading.Event(), threading.Event()
    send_entered, send_release = asyncio.Event(), asyncio.Event()

    def verify(path: Path, secrets: SecretStore) -> None:
        key_entered.set()
        assert key_release.wait(5)

    authority, owner = service(store, verify, stop_requested=lambda: None)
    approval = make_approval(store.deployment)
    await store.put_grant(approval)
    authority.unlock(timedelta(seconds=60))
    request = await authority.register_request(approval.connection, "reports_get")

    async def send() -> None:
        async with authority.send_publication(request):
            send_entered.set()
            await send_release.wait()

    sending = asyncio.create_task(send())
    await send_entered.wait()
    digest = store.deployment.identity_digest
    unlocking = asyncio.create_task(
        owner.handle(UnlockRequest(duration_seconds=60, deployment_digest=digest))
    )
    assert await asyncio.to_thread(key_entered.wait, 5)
    denial = (
        LockRequest(deployment_digest=digest)
        if command == "lock"
        else StopRequest(deployment_digest=digest)
        if command == "stop"
        else RevokeRequest(deployment_digest=digest)
    )
    denying = asyncio.create_task(owner.handle(denial))
    try:
        await asyncio.sleep(0)
        assert not denying.done()
        assert not unlocking.done()
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(request)
        with pytest.raises(RemoteAccessDeniedError):
            await authority.register_request(approval.connection, "reports_get")
        with pytest.raises(RemoteAccessDeniedError), authority.publication(request):
            pytest.fail("Queued local denial allowed a fresh commit")
        with pytest.raises(RemoteAccessDeniedError):
            async with authority.send_publication(request):
                pytest.fail("Queued local denial allowed a fresh send")
        key_release.set()
        with pytest.raises(LocalControlError):
            await unlocking
        await asyncio.sleep(0)
        assert not denying.done()
        assert not sending.done()
        send_release.set()
        await sending
        await denying
        status = await owner.handle(StatusRequest(deployment_digest=digest))
        assert status["locked"] is True
        assert status["available"] is True
        authority.unlock(timedelta(seconds=60), intent=authority.begin_unlock())
    finally:
        key_release.set()
        send_release.set()
        await asyncio.gather(unlocking, denying, sending, return_exceptions=True)
        await authority.finish_request(request)


async def test_grant_specific_revoke_cancels_pending_unlock_and_preserves_other_lease(
    store: RemoteStateStore,
) -> None:
    key_entered, key_release = threading.Event(), threading.Event()

    def verify(path: Path, secrets: SecretStore) -> None:
        key_entered.set()
        assert key_release.wait(5)

    authority, owner = service(store, verify)
    approval = make_approval(store.deployment)
    revoked = await store.put_grant(approval)
    other = approval.model_copy(
        update={
            "connection": approval.connection.model_copy(
                update={"connection_id": "unrelated-connection"}
            )
        }
    )
    kept = await store.put_grant(other)
    authority.unlock(timedelta(seconds=60))
    expiry = authority.status()[1]
    request = await authority.register_request(other.connection, "reports_get")
    digest = store.deployment.identity_digest
    unlocking = asyncio.create_task(
        owner.handle(UnlockRequest(duration_seconds=120, deployment_digest=digest))
    )
    assert await asyncio.to_thread(key_entered.wait, 5)
    revoking = asyncio.create_task(
        owner.handle(RevokeRequest(grant_id=revoked.id, deployment_digest=digest))
    )
    try:
        await asyncio.sleep(0)
        authority.check(request)
        key_release.set()
        with pytest.raises(LocalControlError):
            await unlocking
        await revoking
        authority.check(request)
        assert authority.status() == (False, expiry, True)
        assert await store.get_grant(approval.connection) is None
        assert await store.get_grant(other.connection) == kept
    finally:
        key_release.set()
        await asyncio.gather(unlocking, revoking, return_exceptions=True)
        await authority.finish_request(request)


async def test_stop_denies_before_draining_and_signals_after_cache_clear(
    store: RemoteStateStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("moneybin.mcp.remote.operator")
    control = importlib.import_module("moneybin.services.remote_access.control")
    assert hasattr(control, "StopRequest"), "Typed stop request is missing"
    cleared: list[bool] = []
    monkeypatch.setattr(
        "moneybin.database.invalidate_encryption_key_cache",
        lambda: cleared.append(True),
    )
    authority, _ = service(store)
    stopped = asyncio.Event()

    def stop() -> None:
        assert cleared == [True]
        stopped.set()

    async def verified(connection: VerifiedConnection) -> bool:
        return True

    def forbidden(path: Path, secrets: SecretStore) -> None:
        pytest.fail("Stop reached financial key verification")

    owner = module.LocalOperator(
        store.deployment,
        authority,
        database_path=store.deployment.state_dir.parent / "synthetic.duckdb",
        session_healthy=lambda: True,
        verified_connection=verified,
        verify_key=forbidden,
        stop_requested=stop,
    )
    approval = make_approval(store.deployment)
    await store.put_grant(approval)
    authority.unlock(timedelta(seconds=60))
    intent = authority.begin_unlock()
    request = await authority.register_request(approval.connection, "reports_get")
    entered, release = asyncio.Event(), asyncio.Event()

    async def publish() -> None:
        async with authority.send_publication(request):
            entered.set()
            await release.wait()

    publishing = asyncio.create_task(publish())
    await entered.wait()
    stopping = asyncio.create_task(
        owner.handle(
            control.StopRequest(deployment_digest=store.deployment.identity_digest)
        )
    )
    try:
        await asyncio.sleep(0)
        assert not stopping.done()
        assert not stopped.is_set()
        with pytest.raises(RemoteAccessDeniedError):
            authority.check(request)
        with pytest.raises(RemoteAccessDeniedError):
            authority.unlock(timedelta(seconds=60), intent=intent)
        release.set()
        await publishing
        assert await stopping == {
            "stopping": True,
            "deployment_digest": store.deployment.identity_digest,
        }
        assert stopped.is_set()
        with pytest.raises(LocalControlError):
            await owner.handle(
                UnlockRequest(
                    duration_seconds=60,
                    deployment_digest=store.deployment.identity_digest,
                )
            )
    finally:
        release.set()
        await asyncio.gather(publishing, stopping, return_exceptions=True)
        await authority.finish_request(request)


async def test_stop_without_lifecycle_callback_is_unsupported(
    store: RemoteStateStore,
) -> None:
    control = importlib.import_module("moneybin.services.remote_access.control")
    assert hasattr(control, "StopRequest"), "Typed stop request is missing"
    authority, owner = service(store)
    authority.unlock(timedelta(seconds=60))
    with pytest.raises(LocalControlError):
        await owner.handle(
            control.StopRequest(deployment_digest=store.deployment.identity_digest)
        )
    assert authority.status()[0] is False
