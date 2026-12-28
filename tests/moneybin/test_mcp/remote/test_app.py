"""The unserved HTTP factory admits only verified bounded remote requests."""

from typing import Any
from unittest.mock import patch

import httpx2
import pytest

from moneybin.mcp.remote.app import create_remote_app
from tests.moneybin.test_mcp.remote.test_auth import harness as _auth_harness

remote_harness = _auth_harness


async def test_factory_requires_selected_profile_without_opening_financial_database(
    remote_harness: tuple[Any, ...],
) -> None:
    proxy, _, _, _, _, authority, _, deployment, config, *_ = remote_harness
    with (
        patch(
            "moneybin.mcp.remote.app.get_current_profile",
            return_value=deployment.profile_id,
        ) as current,
        patch(
            "moneybin.database.Database.__init__",
            side_effect=AssertionError("financial database opened"),
        ),
    ):
        app = create_remote_app(deployment, config, authority, proxy)
        assert len(await app.server.list_tools()) == 50
        current.assert_called_once_with(auto_resolve=False)
    with patch(
        "moneybin.mcp.remote.app.get_current_profile", return_value="other-profile"
    ):
        with pytest.raises(ValueError, match="profile"):
            create_remote_app(deployment, config, authority, proxy)


async def test_actual_stateless_json_transport_auth_discovery_and_denial(
    remote_harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, _, authority, _, deployment, config, *_ = remote_harness
    tokens = await issue()
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    headers = {
        "accept": "application/json, text/event-stream",
        "authorization": f"Bearer {tokens.access_token}",
    }
    async with app.http_app.router.lifespan_context(app.http_app):
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app),
            base_url=deployment.resource_url.removesuffix("/mcp"),
        ) as client:
            denied = await client.post(
                "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            )
            assert denied.status_code == 401
            assert (
                deployment.resource_url.removesuffix("/mcp")
                in denied.headers["www-authenticate"]
            )
            discovered = await client.get("/.well-known/oauth-protected-resource/mcp")
            assert discovered.status_code == 200
            assert discovered.json()["resource"] == deployment.resource_url
            response = await client.post(
                "/mcp",
                headers=headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {},
                        "clientInfo": {"name": "synthetic", "version": "1"},
                    },
                },
            )
            assert response.status_code == 200, response.text
            assert "mcp-session-id" not in response.headers
            tools = await client.post(
                "/mcp",
                headers=headers,
                json={"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
            )
            assert len(tools.json()["result"]["tools"]) == 50
            replay = await client.get("/mcp", headers=headers)
            assert replay.status_code == 405
            invalid = await client.post(
                "/mcp",
                headers=headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "profile_set",
                        "arguments": {"home_currency": "PATH-SENTINEL"},
                    },
                },
            )
            assert "PATH-SENTINEL" not in invalid.text
            assert "data" not in invalid.text


async def test_actual_bearer_read_uses_original_grant_through_final_send(
    remote_harness: tuple[Any, ...],
) -> None:
    from datetime import UTC, datetime, timedelta

    from moneybin.mcp._registration import register
    from moneybin.mcp.remote.context import current_remote_context
    from moneybin.privacy.authorization import (
        DISCLOSURE_POLICY_VERSION,
        VerifiedConnection,
    )
    from moneybin.privacy.taxonomy import DataClass
    from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
    from moneybin.services.remote_access.models import GrantApproval
    from tests.moneybin.test_mcp.remote.test_egress import SafePayload

    proxy, _, issue, _, _, authority, _, deployment, config, *_ = remote_harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    connection = VerifiedConnection(
        issuer=identity.claims["iss"],
        subject=identity.claims["sub"],
        client_id=identity.client_id,
        connection_id=identity.claims["connection_id"],
        resource=identity.claims["resource"],
    )
    await authority.approve(
        GrantApproval(
            connection=connection,
            operations=frozenset({"reports.read"}),
            classes=frozenset({DataClass.AGGREGATE}),
            purpose="Synthetic read",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version=DISCLOSURE_POLICY_VERSION,
        )
    )
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    observed: list[Any] = []

    async def synthetic_read() -> ResponseEnvelope[SafePayload]:
        context = current_remote_context()
        assert context is not None
        assert app._limits._active == 1  # pyright: ignore[reportPrivateUsage]  # integration observes held admission
        observed.append(context.request)
        assert context.request.grant.approval.connection == connection
        return build_envelope(data=SafePayload("synthetic-record"))

    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
        register(app.server, synthetic_read, "reports", "Synthetic classified read")
        async with app.http_app.router.lifespan_context(app.http_app):
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url=deployment.resource_url.removesuffix("/mcp"),
            ) as client:
                headers = {
                    "accept": "application/json, text/event-stream",
                    "authorization": f"Bearer {tokens.access_token}",
                    "x-forwarded-user": "ATTACKER",
                    "x-client-id": "ATTACKER",
                }
                response = await client.post(
                    "/mcp",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": "reports", "arguments": {}},
                    },
                )
                assert response.status_code == 200, response.text
                result = response.json()["result"]
                assert result["structuredContent"]["data"] == {
                    "record_id": "synthetic-record"
                }
                assert len(observed) == 1
                assert app._limits._active == 0  # pyright: ignore[reportPrivateUsage]  # final send released admission
                task_request = await client.post(
                    "/mcp",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "tools/call",
                        "params": {"name": "reports", "arguments": {}, "task": {}},
                    },
                )
                assert task_request.status_code == 400
                assert len(observed) == 1
                from moneybin.services.request_lifetime import PublicationCancelledError

                with pytest.raises(PublicationCancelledError):
                    observed[0].lifetime.raise_if_cancelled()
                for method, params in [
                    ("resources/read", {"uri": "moneybin://schema"}),
                    (
                        "prompts/get",
                        {
                            "name": "monthly_review",
                            "arguments": {"private": "SENTINEL"},
                        },
                    ),
                    (
                        "tools/call",
                        {"name": "profile_set", "arguments": {"private": "SENTINEL"}},
                    ),
                ]:
                    denial = await client.post(
                        "/mcp",
                        headers=headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": method,
                            "params": params,
                        },
                    )
                    assert denial.status_code == 403
                    assert "SENTINEL" not in denial.text
                overflow = await client.post(
                    "/mcp",
                    headers=headers,
                    content=b"x" * (config.max_request_bytes + 1),
                )
                assert overflow.status_code == 413


async def test_registration_body_is_bounded_before_oauth_json_parsing(
    remote_harness: tuple[Any, ...],
) -> None:
    proxy, _, _, _, _, authority, _, deployment, config, *_ = remote_harness
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url=deployment.resource_url.removesuffix("/mcp"),
    ) as client:
        response = await client.post(
            "/register",
            content=b"x" * (config.max_request_bytes + 1),
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 413


async def test_registration_uses_profile_rate_budget_despite_forwarded_headers(
    remote_harness: tuple[Any, ...],
) -> None:
    proxy, _, _, _, _, authority, _, deployment, config, *_ = remote_harness
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url=deployment.resource_url.removesuffix("/mcp"),
    ) as client:
        for number in range(config.anonymous_burst):
            response = await client.post(
                "/register", json={}, headers={"x-forwarded-for": f"192.0.2.{number}"}
            )
            assert response.status_code != 429
        refused = await client.post(
            "/register", json={}, headers={"x-forwarded-for": "198.51.100.1"}
        )
        assert refused.status_code == 429
        assert refused.json() == {"error": "invalid_remote_request"}


async def test_invalid_bearer_uses_anonymous_budget_but_verified_rpc_bypasses_it(
    remote_harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, _, authority, _, deployment, config, *_ = remote_harness
    from prometheus_client import REGISTRY

    tokens = await issue()
    before = (
        REGISTRY.get_sample_value(
            "moneybin_remote_denials_total", {"reason": "rate", "operation": "unknown"}
        )
        or 0
    )
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    async with app.http_app.router.lifespan_context(app.http_app):
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app),
            base_url=deployment.resource_url.removesuffix("/mcp"),
        ) as client:
            for number in range(config.anonymous_burst):
                response = await client.post(
                    "/mcp",
                    json={"jsonrpc": "2.0", "id": number, "method": "tools/list"},
                    headers={
                        "authorization": "Bearer INVALID-SYNTHETIC",
                        "x-forwarded-for": f"192.0.2.{number}",
                    },
                )
                assert response.status_code == 401
            response = await client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "id": 99, "method": "tools/list"},
                headers={"authorization": "Bearer INVALID-SYNTHETIC"},
            )
            assert response.status_code == 429
            assert (
                REGISTRY.get_sample_value(
                    "moneybin_remote_denials_total",
                    {"reason": "rate", "operation": "unknown"},
                )
                == before + 1
            )
            verified = await client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 100,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {},
                        "clientInfo": {"name": "synthetic", "version": "1"},
                    },
                },
                headers={
                    "authorization": f"Bearer {tokens.access_token}",
                    "accept": "application/json, text/event-stream",
                },
            )
            assert verified.status_code == 200
            assert "result" in verified.json()


@pytest.mark.parametrize(
    "path, count", [("/mcp", 8), ("/token", 4), ("/register", 4), ("/discovery", 8)]
)
async def test_http_cap_precedes_body_and_app_and_releases_on_cancel(
    remote_harness: tuple[Any, ...], path: str, count: int
) -> None:
    import asyncio

    from starlette.types import Message, Receive, Scope, Send

    proxy, _, _, _, _, authority, _, deployment, config, *_ = remote_harness
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    app._config = config.model_copy(update={"max_http_concurrency": count})  # pyright: ignore[reportPrivateUsage]  # lower admission cap
    entered = asyncio.Queue[None]()
    hold = asyncio.Event()
    downstream_calls = 0
    body_reads = 0

    async def receive() -> Message:
        nonlocal body_reads
        body_reads += 1
        entered.put_nowait(None)
        await hold.wait()
        return {"type": "http.request", "body": b"{}"}

    async def downstream(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal downstream_calls
        downstream_calls += 1

    async def discard(message: Message) -> None:
        pass

    app._app = downstream  # pyright: ignore[reportPrivateUsage]  # observe boundary before auth
    scope: Scope = {"type": "http", "method": "POST", "path": path}
    active = [
        asyncio.create_task(app(dict(scope), receive, discard)) for _ in range(count)
    ]
    try:
        async with asyncio.timeout(2):
            for _ in range(count):
                await entered.get()
        refused: list[Message] = []

        async def record(message: Message) -> None:
            refused.append(message)

        await asyncio.wait_for(app(dict(scope), receive, record), 1)
        assert refused[0]["status"] == 503
        assert refused[-1]["body"] == b'{"error":"invalid_remote_request"}'
        assert body_reads == count
        assert downstream_calls == 0
        await app({"type": "lifespan"}, receive, discard)
        assert downstream_calls == 1
        active[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await active[0]
        replacement = asyncio.create_task(app(dict(scope), receive, discard))
        active.append(replacement)
        await asyncio.wait_for(entered.get(), 1)
        assert body_reads == count + 1
    finally:
        for task in active:
            task.cancel()
        await asyncio.gather(*active, return_exceptions=True)


async def test_http_cap_holds_until_final_send_and_bounds_rejection_send(
    remote_harness: tuple[Any, ...],
) -> None:
    import asyncio

    from starlette.types import Message, Receive, Scope, Send

    proxy, _, _, _, _, authority, _, deployment, config, *_ = remote_harness
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
    app._config = config.model_copy(update={"send_timeout_seconds": 0.01})  # pyright: ignore[reportPrivateUsage]  # fast bounded send test
    sending = asyncio.Queue[None]()
    release = asyncio.Event()

    async def receive() -> Message:
        raise AssertionError("GET must not read a body")

    async def blocked_send(message: Message) -> None:
        sending.put_nowait(None)
        await release.wait()

    async def downstream(scope: Scope, receive: Receive, send: Send) -> None:
        await send({"type": "http.response.body", "body": b"synthetic"})

    app._app = downstream  # pyright: ignore[reportPrivateUsage]  # simulate final transport drain
    scope: Scope = {"type": "http", "method": "GET", "path": "/discovery"}
    active = [
        asyncio.create_task(app(dict(scope), receive, blocked_send)) for _ in range(8)
    ]
    try:
        async with asyncio.timeout(2):
            for _ in range(8):
                await sending.get()
        async with asyncio.timeout(1):
            with pytest.raises(TimeoutError):
                await app(dict(scope), receive, blocked_send)
        assert all(not task.done() for task in active)
        release.set()
        await asyncio.gather(*active)
        emitted: list[Message] = []

        async def record(message: Message) -> None:
            emitted.append(message)

        await app(dict(scope), receive, record)
        assert emitted[-1]["body"] == b"synthetic"
    finally:
        release.set()
        await asyncio.gather(*active, return_exceptions=True)
