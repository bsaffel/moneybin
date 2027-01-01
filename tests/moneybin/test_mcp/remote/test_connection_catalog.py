"""Verified OAuth identity is the sole source of bounded owner connection pages."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest

from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.models import ConnectionPage, GrantApproval
from moneybin.services.remote_access.state import RemoteStateError
from tests.moneybin.test_mcp.remote.test_auth import harness as harness

pytestmark = pytest.mark.unit


async def identity(proxy: Any, token: str) -> VerifiedConnection:
    verified = await proxy.load_access_token(token)
    assert verified is not None
    return VerifiedConnection(
        issuer=verified.claims["iss"],
        subject=verified.claims["sub"],
        resource=verified.claims["resource"],
        client_id=verified.client_id,
        connection_id=verified.claims["connection_id"],
    )


def approval(connection: VerifiedConnection) -> GrantApproval:
    return GrantApproval(
        connection=connection,
        operations=frozenset({"reports.read"}),
        classes=frozenset({DataClass.AGGREGATE}),
        purpose="Synthetic owner approval",
        policy_version=DISCLOSURE_POLICY_VERSION,
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )


async def test_known_connection_requires_durable_exact_verified_binding(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, *_ = harness
    connection = await identity(proxy, (await issue()).access_token)
    assert await proxy.is_known_connection(connection)
    assert not await proxy.is_known_connection(connection, require_verified_host=True)
    for field, value in [
        ("connection_id", "fabricated"),
        ("client_id", "fabricated"),
        ("subject", "another-owner"),
        ("issuer", "https://other.test"),
        ("resource", "https://other.test/mcp"),
    ]:
        assert not await proxy.is_known_connection(
            connection.model_copy(update={field: value})
        )
    await state.close()
    assert not await proxy.is_known_connection(connection)


async def test_grant_revocation_permanently_retires_old_oauth_connection(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, authority, *_ = harness
    tokens = await issue()
    old = await identity(proxy, tokens.access_token)
    grant = await authority.approve(approval(old))
    await authority.revoke(grant.id)
    assert not await proxy.is_known_connection(old)
    assert await proxy.load_access_token(tokens.access_token) is None
    record = await state.get_grant_record(old)
    assert record is not None and record.revoked
    fresh = await identity(proxy, (await issue()).access_token)
    assert fresh != old and await proxy.is_known_connection(fresh)
    assert (await authority.approve(approval(fresh))).approval.connection == fresh


async def test_catalog_pages_preserve_every_verified_row_and_only_safe_fields(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, authority, *_ = harness
    connections = [
        await identity(proxy, (await issue()).access_token) for _ in range(7)
    ]
    grant = await authority.approve(approval(connections[0]))
    await authority.revoke(grant.id)
    # Unverified registration metadata cannot become a connection catalog row.
    await proxy.transactions.put(
        "synthetic-registration",
        {"client_name": "Unverified", "client_secret": "do-not-export"},
        collection="mcp-oauth-clients",
    )
    seen: list[VerifiedConnection] = []
    after = None
    while True:
        page: ConnectionPage = await proxy.connections(limit=5, after=after)
        assert 0 < len(page.items) <= 5
        assert len(page.model_dump_json().encode()) <= 12 * 1024
        for row in page.items:
            assert set(row.model_dump()) == {
                "connection",
                "verified_host",
                "approval",
                "grant_id",
                "revoked",
                "expired",
            }
            seen.append(row.connection)
            if row.connection == connections[0]:
                assert (
                    row.revoked
                    and row.grant_id == grant.id
                    and row.approval == grant.approval
                )
        text = page.model_dump_json()
        assert all(
            secret not in text
            for secret in [
                "access_hash",
                "refresh_hash",
                "do-not-export",
                "synthetic-upstream-access",
                str(state.deployment.state_dir),
            ]
        )
        after = page.next_cursor
        if after is None:
            break
    assert len(seen) == 7 and set(seen) == set(connections)
    with pytest.raises(ValueError, match="Connection catalog is unavailable"):
        await proxy.connections(after="unknown")
    for limit in (0, 6):
        with pytest.raises(ValueError):
            await proxy.connections(limit=limit)


async def test_catalog_reports_expired_approval_without_admitting_it(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, authority, *_ = harness
    connection = await identity(proxy, (await issue()).access_token)
    grant = await authority.approve(approval(connection))
    with patch("moneybin.mcp.remote.auth.datetime") as clock:
        clock.now.return_value = grant.approval.expires_at
        page: ConnectionPage = await proxy.connections()
    assert page.items[0].expired and page.items[0].approval == grant.approval
    assert await proxy.is_known_connection(connection)
    await state.close()
    with pytest.raises((ValueError, RemoteStateError)):
        await proxy.connections()


async def test_operator_catalog_and_approval_use_real_provider_and_exact_digest(
    harness: tuple[Any, ...],
) -> None:
    from moneybin.mcp.remote.operator import LocalOperator
    from moneybin.services.remote_access import control

    proxy, _, issue, _, state, authority, *_ = harness
    connection = await identity(proxy, (await issue()).access_token)

    def forbidden(*args: Any) -> None:
        pytest.fail("Connection inspection opened the financial database")

    owner = LocalOperator(
        state.deployment,
        authority,
        database_path=state.deployment.state_dir.parent / "synthetic.duckdb",
        session_healthy=lambda: True,
        verified_connection=proxy.is_known_connection,
        connection_catalog=proxy.connections,
        verify_key=forbidden,
    )
    digest = state.deployment.identity_digest
    request = control.ConnectionsRequest(deployment_digest=digest)
    result = await owner.handle(request)
    assert result["deployment_digest"] == digest
    result_page = ConnectionPage.model_validate({
        key: value for key, value in result.items() if key != "deployment_digest"
    })
    assert result_page.items[0].connection.connection_id == connection.connection_id
    await owner.handle(
        control.ApproveRequest(deployment_digest=digest, approval=approval(connection))
    )
    grant = await state.get_grant(connection)
    assert grant is not None
    await owner.handle(
        control.RevokeRequest(deployment_digest=digest, grant_id=grant.id)
    )
    with pytest.raises(control.LocalControlError):
        await owner.handle(
            control.ApproveRequest(
                deployment_digest=digest, approval=approval(connection)
            )
        )
    for changed in (None, "0" * 64):
        with pytest.raises(control.LocalControlError):
            await owner.handle(control.ConnectionsRequest(deployment_digest=changed))


async def test_catalog_long_complete_terms_reduce_page_without_skipping(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, _, authority, *_ = harness
    connections = [
        await identity(proxy, (await issue()).access_token) for _ in range(4)
    ]
    purpose = "界" * 1024
    for connection in connections:
        await authority.approve(
            approval(connection).model_copy(update={"purpose": purpose})
        )
    seen: list[VerifiedConnection] = []
    after = None
    while True:
        page: ConnectionPage = await proxy.connections(after=after)
        assert len(page.model_dump_json().encode()) <= 12 * 1024
        for row in page.items:
            assert row.approval is not None and row.approval.purpose == purpose
            seen.append(row.connection)
        after = page.next_cursor
        if after is None:
            break
    assert len(seen) == 4 and set(seen) == set(connections)


async def test_catalog_oversize_single_terms_fail_instead_of_silent_truncation(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, _, _, authority, *_ = harness
    client = client.model_copy(update={"client_id": "界" * 2048})
    await proxy.register_client(client)
    # Bind with the maintained verifier path; only external code redemption is synthetic.
    tokens = await issue(client)
    connection = await identity(proxy, tokens.access_token)
    await authority.approve(
        approval(connection).model_copy(update={"purpose": "界" * 1024})
    )
    with pytest.raises(ValueError, match="Connection catalog is unavailable"):
        await proxy.connections()


async def test_catalog_wire_budget_accounts_for_json_escaping_and_digest(
    harness: tuple[Any, ...],
) -> None:
    import json

    proxy, _, issue, _, _, authority, *_ = harness
    for _ in range(5):
        connection = await identity(proxy, (await issue()).access_token)
        await authority.approve(
            approval(connection).model_copy(update={"purpose": "界" * 1024})
        )
    page = await proxy.connections()
    result = {**page.model_dump(mode="json"), "deployment_digest": "0" * 64}
    assert len(json.dumps(result, separators=(",", ":")).encode()) <= 12 * 1024


async def test_owner_refuses_catalog_from_another_deployment(
    harness: tuple[Any, ...],
) -> None:
    from moneybin.mcp.remote.operator import LocalOperator
    from moneybin.services.remote_access.control import (
        ConnectionsRequest,
        LocalControlError,
    )
    from moneybin.services.remote_access.models import ConnectionPage, ConnectionSummary

    proxy, _, issue, _, state, authority, *_ = harness
    connection = await identity(proxy, (await issue()).access_token)

    async def foreign(*, limit: int, after: str | None) -> ConnectionPage:
        return ConnectionPage(
            items=(
                ConnectionSummary(
                    connection=connection.model_copy(update={"subject": "other-owner"})
                ),
            )
        )

    owner = LocalOperator(
        state.deployment,
        authority,
        database_path=state.deployment.state_dir.parent / "synthetic.duckdb",
        session_healthy=lambda: True,
        verified_connection=proxy.is_known_connection,
        connection_catalog=foreign,
    )
    with pytest.raises(LocalControlError):
        await owner.handle(
            ConnectionsRequest(deployment_digest=state.deployment.identity_digest)
        )


async def test_remembered_report_permission_follows_refresh_not_new_login(
    harness: tuple[Any, ...],
) -> None:
    from pydantic import AnyUrl

    from tests.moneybin.test_mcp.remote.test_auth import CLAUDE_CALLBACK
    from tests.moneybin.test_mcp.remote.test_state import make_remembered_approval

    proxy, client, issue, _, state, authority, *_ = harness
    registered = client.model_copy(
        update={"client_id": "app-client", "redirect_uris": [AnyUrl(CLAUDE_CALLBACK)]}
    )
    await proxy.register_client(registered)
    first = await issue(registered, redirect=CLAUDE_CALLBACK)
    connection = await identity(proxy, first.access_token)
    assert await proxy.is_known_connection(connection, require_verified_host=True)
    terms = make_remembered_approval(state.deployment).model_copy(
        update={"connection": connection}
    )
    grant = await authority.approve(terms, require_unapproved=True)
    refresh = await proxy.load_refresh_token(registered, first.refresh_token)
    assert refresh is not None
    renewed = await proxy.exchange_refresh_token(registered, refresh, ["openid"])
    assert await identity(proxy, renewed.access_token) == connection
    assert await state.get_grant(connection) == grant
    row = (await proxy.connections()).items[0]
    assert row.verified_host == "claude-ai" and row.approval == terms
    assert not row.expired and not row.revoked

    fresh = await issue(registered, redirect=CLAUDE_CALLBACK)
    different = await identity(proxy, fresh.access_token)
    assert different != connection
    assert await state.get_grant(different) is None
    await authority.revoke(grant.id)
    assert await proxy.load_access_token(renewed.access_token) is None
    assert not await proxy.is_known_connection(connection, require_verified_host=True)
