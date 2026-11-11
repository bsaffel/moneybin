"""Verified request authority follows workers and confirmation bindings."""

import asyncio
from collections.abc import AsyncGenerator
from datetime import timedelta
from pathlib import Path

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import (
    RemoteAccessDeniedError,
    RemoteAuthority,
    RemoteRequest,
)
from moneybin.mcp.remote.context import confirmation_context, remote_request_scope
from moneybin.privacy.authorization import (
    DISCLOSURE_POLICY_VERSION,
    DisclosureDeniedError,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.request_lifetime import (
    current_request_lifetime,
    has_publication_authority,
    publication_barrier,
)
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)


@pytest.fixture
async def active_request(
    tmp_path: Path,
) -> AsyncGenerator[tuple[RemoteAuthority, RemoteRequest]]:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=67108864
    )
    approval = make_approval(deployment).model_copy(
        update={"policy_version": DISCLOSURE_POLICY_VERSION}
    )
    await state.put_grant(approval)
    authority = RemoteAuthority(state, RemoteMCPConfig())
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    request = await authority.register_request(
        make_connection(deployment), "reports_get"
    )
    yield authority, request
    await authority.lock()
    await state.close()


def test_local_confirmation_context_stays_explicit() -> None:
    assert confirmation_context() == "local-profile"


async def test_request_scope_propagates_to_synchronous_workers(
    active_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = active_request
    assert has_publication_authority() is False
    with remote_request_scope(authority, request, profile_id="alpha"):
        assert has_publication_authority() is True
        assert await asyncio.to_thread(has_publication_authority) is True
        expected = confirmation_context()
        assert expected.startswith("remote:")
        assert await asyncio.to_thread(confirmation_context) == expected
        assert await asyncio.to_thread(current_request_lifetime) is request.lifetime
    assert confirmation_context() == "local-profile"
    assert has_publication_authority() is False


async def test_new_lease_changes_confirmation_context(
    active_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = active_request
    with remote_request_scope(authority, request, profile_id="alpha"):
        first = confirmation_context()
    await authority.lock()
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    second = await authority.register_request(
        request.grant.approval.connection, request.operation
    )
    with remote_request_scope(authority, second, profile_id="alpha"):
        assert confirmation_context() != first


async def test_remote_publication_hook_rechecks_live_authority(
    active_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = active_request
    with remote_request_scope(authority, request, profile_id="alpha"):
        with publication_barrier(current_request_lifetime()):
            pass
        await authority.lock()
        with (
            pytest.raises(RemoteAccessDeniedError),
            publication_barrier(current_request_lifetime()),
        ):
            pytest.fail("Service publication ignored remote invalidation")


async def test_request_uses_shared_disclosure_policy(
    active_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = active_request
    with remote_request_scope(authority, request, profile_id="alpha") as context:
        context.authorize_disclosure(frozenset({DataClass.CURRENCY}))
        with pytest.raises(DisclosureDeniedError):
            context.authorize_disclosure(frozenset({DataClass.DESCRIPTION}))
