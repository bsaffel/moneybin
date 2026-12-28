"""Synthetic OIDC issuance preserves durable recipient and grant boundaries."""

from __future__ import annotations

import asyncio
import base64
import json
import secrets as random_secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs

import httpx2
import pytest
from fastmcp import FastMCP
from fastmcp.server.auth.oauth_proxy.models import ClientCode
from joserfc import jwt
from joserfc.jwk import RSAKey
from mcp.server.auth.provider import TokenError
from mcp.shared.auth import OAuthClientInformationFull
from pydantic import AnyUrl, SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.metadata import BoundedMetadataClient
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.secrets import REMOTE_MCP_OIDC_CLIENT_SECRET
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    save_remote_oidc_credential,
)
from moneybin.services.remote_access.models import GrantApproval
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets, make_deployment

FIXTURE_RECORD_ID = "11111111-1111-4111-8111-111111111111"

CALLBACK = "https://client.example.test/callback"
CLAUDE_CALLBACK = "https://claude.ai/api/mcp/auth_callback"
OPENAI_SHARED = "https://chatgpt.com/connector_platform_oauth_redirect"
OPENAI_SPECIFIC = "https://chatgpt.com/connector/oauth/synthetic-connector"


@pytest.fixture
async def harness(tmp_path: Path) -> AsyncGenerator[tuple[Any, ...]]:
    from moneybin.mcp.remote.auth import create_remote_auth

    deployment = make_deployment(tmp_path)
    secret_store = MemorySecrets()
    save_remote_oidc_credential(
        secret_store,
        profile=deployment.profile_id,
        credential=RemoteOIDCCredential(
            client_id="upstream-app",
            secret_id=FIXTURE_RECORD_ID,
            secret=SecretStr("synthetic-client-secret"),
        ),
    )
    config = RemoteMCPConfig(upstream_client_id="upstream-app")
    state = await RemoteStateStore.initialize(
        deployment, secret_store, max_size_bytes=config.max_auth_storage_bytes
    )
    authority = RemoteAuthority(state, config)
    key = RSAKey.generate_key(2048, parameters={"kid": "synthetic-key"})
    issuer = deployment.identity_issuer
    discovery = issuer + "/.well-known/openid-configuration"
    jwks = issuer + "/jwks"
    metadata = {
        "issuer": issuer,
        "authorization_endpoint": issuer + "/authorize",
        "token_endpoint": issuer + "/token",
        "jwks_uri": jwks,
        "response_types_supported": ["code"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["RS256"],
        "scopes_supported": ["openid"],
        "code_challenge_methods_supported": ["S256"],
    }

    class MetadataStream(httpx2.AsyncByteStream):
        def __init__(self, value: object) -> None:
            self.body = json.dumps(value).encode()

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield self.body

    def metadata_response(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            stream=MetadataStream(
                {"keys": [key.as_dict()]} if str(request.url) == jwks else metadata
            ),
        )

    http = BoundedMetadataClient(
        allowed_urls=[discovery, jwks],
        config=config,
        transport=httpx2.MockTransport(metadata_response),
    )
    proxy = await create_remote_auth(
        deployment,
        config,
        secret_store,
        state,
        authority,
        approved_redirect_uris=(
            CALLBACK,
            CLAUDE_CALLBACK,
            OPENAI_SHARED,
            OPENAI_SPECIFIC,
        ),
        metadata_client=http,
    )
    client = OAuthClientInformationFull(
        client_id="synthetic-client",
        redirect_uris=[AnyUrl(CALLBACK)],
        application_type="web",
        grant_types=["authorization_code", "refresh_token"],
        response_types=["code"],
        token_endpoint_auth_method="none",  # noqa: S106  # OAuth method, not a secret
        scope="openid",
    )
    await proxy.register_client(client)
    upstream_calls: list[bool] = []
    owner = {"subject": deployment.owner_subject, "host": "claude-ai"}

    def upstream_tokens() -> dict[str, Any]:
        now = int(time.time())
        id_token = jwt.encode(
            {"alg": "RS256", "kid": "synthetic-key"},
            {
                "iss": owner.get("issuer", issuer),
                "sub": owner["subject"],
                "moneybin_verified_host": owner["host"],
                "aud": "upstream-app",
                "iat": now,
                "exp": now + 3600,
            },
            key,
        )
        return {
            "access_token": "synthetic-upstream-access",
            "id_token": id_token,
            "refresh_token": random_secrets.token_urlsafe(32),
            "expires_in": 3600,
            "scope": "openid",
            "token_type": "Bearer",
        }

    class Upstream:
        async def refresh_token(self, **kwargs: Any) -> dict[str, Any]:
            upstream_calls.append(True)
            return upstream_tokens()

    @asynccontextmanager
    async def upstream_client() -> AsyncGenerator[Upstream]:
        yield Upstream()

    async def issue(
        client_info: OAuthClientInformationFull | None = None,
        *,
        redirect: str = CALLBACK,
        mismatched_client: bool = False,
    ):
        issued_client = client_info or client
        now = time.time()
        code = random_secrets.token_urlsafe(32)
        await proxy.transactions.put(
            key=code,
            value=ClientCode(
                code=code,
                client_id=issued_client.client_id,
                redirect_uri=redirect,
                code_challenge="A" * 43,
                code_challenge_method="S256",
                scopes=["openid"],
                created_at=now,
                expires_at=now + 300,
                idp_tokens=upstream_tokens(),
            ).model_dump(),
            collection="mcp-authorization-codes",
        )
        authorization = await proxy.load_authorization_code(issued_client, code)
        assert authorization is not None
        if mismatched_client:
            authorization = authorization.model_copy(
                update={"client_id": "other-client"}
            )
        return await proxy.exchange_authorization_code(issued_client, authorization)

    with patch.object(proxy, "_upstream_oauth_client", upstream_client):
        yield (
            proxy,
            client,
            issue,
            upstream_calls,
            state,
            authority,
            owner,
            deployment,
            config,
            secret_store,
            http,
        )
    await http.aclose()
    await state.close()


async def approve(
    proxy: Any, token: str, authority: RemoteAuthority
) -> VerifiedConnection:
    identity = await proxy.load_access_token(token)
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
            purpose="Synthetic approval",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version="1",
        )
    )
    return connection


async def test_initial_authentication_is_identity_only_and_connections_are_distinct(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, calls, state, *_ = harness
    first, second = await issue(), await issue()
    a, b = (
        await proxy.load_access_token(first.access_token),
        await proxy.load_access_token(second.access_token),
    )
    assert a is not None and b is not None
    assert a.client_id == b.client_id == client.client_id
    assert a.claims["connection_id"] != b.claims["connection_id"]
    assert a.claims["resource"] == "https://mcp-alpha.example.test/mcp"
    assert (
        await state.get_grant(
            VerifiedConnection(
                issuer=a.claims["iss"],
                subject=a.claims["sub"],
                client_id=a.client_id,
                connection_id=a.claims["connection_id"],
                resource=a.claims["resource"],
            )
        )
        is None
    )
    assert calls == []


async def test_app_binding_requires_exact_deployment_config_and_authority(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, _, _, state, authority, _, deployment, config, *_ = harness
    assert proxy.bound_to(deployment, config, authority)
    assert not proxy.bound_to(
        deployment.model_copy(update={"profile_id": "different-profile"}),
        config,
        authority,
    )
    assert not proxy.bound_to(
        deployment, config.model_copy(update={"metadata_timeout_seconds": 1}), authority
    )
    assert not proxy.bound_to(deployment, config, RemoteAuthority(state, config))


@pytest.mark.parametrize(
    ("callbacks", "redirect", "mismatch", "expected"),
    [
        ((CLAUDE_CALLBACK,), CLAUDE_CALLBACK, False, "claude-ai"),
        ((CALLBACK,), CALLBACK, False, None),
        # Registration permits sign-in but the URL alone does not distinguish
        # ChatGPT from other OpenAI clients or attest a specific connector.
        ((OPENAI_SHARED,), OPENAI_SHARED, False, None),
        ((OPENAI_SPECIFIC,), OPENAI_SPECIFIC, False, None),
        ((CLAUDE_CALLBACK, CALLBACK), CLAUDE_CALLBACK, False, None),
        ((CLAUDE_CALLBACK,), CALLBACK, False, None),
        ((CLAUDE_CALLBACK,), CLAUDE_CALLBACK, True, None),
    ],
)
async def test_verified_host_comes_only_from_exchange_and_survives_refresh(
    harness: tuple[Any, ...],
    callbacks: tuple[str, ...],
    redirect: str,
    mismatch: bool,
    expected: str | None,
) -> None:
    proxy, client, issue, _, _, authority, owner, *_ = harness
    if expected:
        owner["host"] = "spoofed"
    registered = client.model_copy(
        update={
            "client_id": "app-client",
            "client_name": "Claude",
            "redirect_uris": [AnyUrl(uri) for uri in callbacks],
        }
    )
    await proxy.register_client(registered)
    first = await issue(registered, redirect=redirect, mismatched_client=mismatch)
    identity = await proxy.load_access_token(first.access_token)
    assert identity is not None
    assert identity.claims["moneybin_verified_host"] == expected
    assert (await proxy.connections()).items[0].verified_host == expected

    await approve(proxy, first.access_token, authority)
    refresh_client = registered.model_copy(
        update={"redirect_uris": [AnyUrl(CALLBACK if expected else CLAUDE_CALLBACK)]}
    )
    refresh = await proxy.load_refresh_token(refresh_client, first.refresh_token)
    assert refresh is not None
    second = await proxy.exchange_refresh_token(refresh_client, refresh, ["openid"])
    renewed = await proxy.load_access_token(second.access_token)
    assert renewed is not None
    assert renewed.claims["moneybin_verified_host"] == expected


async def test_claimed_callback_cannot_replace_the_stored_registration(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, *_ = harness
    claimed = client.model_copy(update={"redirect_uris": [AnyUrl(CLAUDE_CALLBACK)]})
    tokens = await issue(claimed, redirect=CLAUDE_CALLBACK)
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    assert identity.claims["moneybin_verified_host"] is None


async def test_existing_binding_without_host_proof_stays_unknown(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, *_ = harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    connection_id = identity.claims["connection_id"]
    store = state.oauth_storage()
    record = await store.get(connection_id, collection="moneybin-remote-connections")
    record.pop("verified_host", None)
    await store.put(connection_id, record, collection="moneybin-remote-connections")
    restored = await proxy.load_access_token(tokens.access_token)
    assert restored is not None
    assert restored.claims["moneybin_verified_host"] is None


async def test_refresh_requires_current_grant_before_upstream_and_preserves_connection(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, calls, _, authority, *_ = harness
    first = await issue()
    assert await proxy.load_refresh_token(client, first.refresh_token) is None
    assert calls == []
    connection = await approve(proxy, first.access_token, authority)
    refresh = await proxy.load_refresh_token(client, first.refresh_token)
    assert refresh is not None
    second = await proxy.exchange_refresh_token(client, refresh, ["openid"])
    identity = await proxy.load_access_token(second.access_token)
    assert (
        identity is not None
        and identity.claims["connection_id"] == connection.connection_id
    )
    assert len(calls) == 1
    assert await proxy.load_access_token(first.access_token) is None
    assert await proxy.load_refresh_token(client, first.refresh_token) is None


async def test_reference_cleanup_failure_withholds_replacement_tokens(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, _, state, authority, *_ = harness
    first = await issue()
    await approve(proxy, first.access_token, authority)
    refresh = await proxy.load_refresh_token(client, first.refresh_token)
    assert refresh is not None
    delete = state.delete_oauth_entry
    attempted = False

    async def fail_cleanup(collection: str, key: str) -> bool:
        nonlocal attempted
        if collection == "moneybin-remote-token-bindings":
            attempted = True
            raise RuntimeError("Synthetic cleanup failure")
        return await delete(collection, key)

    with patch.object(state, "delete_oauth_entry", side_effect=fail_cleanup):
        with pytest.raises(TokenError):
            await proxy.exchange_refresh_token(client, refresh, ["openid"])
    assert attempted
    assert await proxy.load_access_token(first.access_token) is None
    assert await proxy.load_refresh_token(client, first.refresh_token) is None


async def test_concurrent_refresh_consumes_old_token_only_once(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, calls, _, authority, *_ = harness
    first = await issue()
    await approve(proxy, first.access_token, authority)
    refresh = await proxy.load_refresh_token(client, first.refresh_token)
    assert refresh is not None
    results = await asyncio.gather(
        proxy.exchange_refresh_token(client, refresh, ["openid"]),
        proxy.exchange_refresh_token(client, refresh, ["openid"]),
        return_exceptions=True,
    )
    assert sum(isinstance(result, TokenError) for result in results) == 1
    assert len(calls) == 1


async def test_revocation_denies_access_and_refresh_before_upstream_cleanup(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, calls, state, authority, *_ = harness
    first = await issue()
    connection = await approve(proxy, first.access_token, authority)
    refresh = await proxy.load_refresh_token(client, first.refresh_token)
    assert refresh is not None
    await proxy.revoke_connection(connection.connection_id)
    assert await state.get_grant(connection) is None
    assert await proxy.load_access_token(first.access_token) is None
    with pytest.raises(TokenError):
        await proxy.exchange_refresh_token(client, refresh, ["openid"])
    assert calls == []


async def test_owner_change_during_refresh_returns_no_tokens(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, _, _, authority, owner, *_ = harness
    first = await issue()
    await approve(proxy, first.access_token, authority)
    refresh = await proxy.load_refresh_token(client, first.refresh_token)
    assert refresh is not None
    owner["subject"] = "other-owner"
    with pytest.raises(TokenError):
        await proxy.exchange_refresh_token(client, refresh, ["openid"])


async def test_binding_write_failure_returns_no_tokens(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, *_ = harness
    with patch.object(
        proxy, "_persist_binding", side_effect=RuntimeError("Synthetic storage refusal")
    ):
        with pytest.raises(TokenError):
            await issue()


async def test_factory_restart_preserves_bindings_but_invalidates_codes(
    harness: tuple[Any, ...],
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    (
        proxy,
        client,
        issue,
        _,
        state,
        authority,
        _,
        deployment,
        config,
        secret_store,
        http,
    ) = harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    await state.oauth_storage().put(
        "stale", {"created_at": time.time()}, collection="mcp-oauth-transactions"
    )
    replacement = await create_remote_auth(
        deployment,
        config,
        secret_store,
        state,
        authority,
        approved_redirect_uris=(CALLBACK,),
        metadata_client=http,
    )
    restored = await replacement.load_access_token(tokens.access_token)
    assert (
        restored is not None
        and restored.claims is not None
        and identity.claims is not None
    )
    assert (
        restored is not None
        and restored.claims["connection_id"] == identity.claims["connection_id"]
    )
    assert await replacement.get_client(client.client_id) is not None
    assert (
        await state.oauth_storage().get("stale", collection="mcp-oauth-transactions")
        is None
    )


@pytest.mark.parametrize(
    "redirects",
    [
        (),
        (CALLBACK, CALLBACK),
        ("https://*.example.test/callback",),
        ("https://user:pass@client.test/callback",),
        ("http://localhost:9876/callback",),
    ],
)
async def test_factory_rejects_unapproved_redirect_patterns(
    harness: tuple[Any, ...], redirects: tuple[str, ...]
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    _, _, _, _, state, authority, _, deployment, config, secret_store, http = harness
    with pytest.raises(ValueError):
        await create_remote_auth(
            deployment,
            config,
            secret_store,
            state,
            authority,
            approved_redirect_uris=redirects,
            metadata_client=http,
        )


async def test_registered_redirects_and_fallback_upstream_client_are_not_authority(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, *_ = harness
    from mcp.server.auth.provider import RegistrationError

    other = client.model_copy(
        update={
            "client_id": "other-client",
            "redirect_uris": ["https://other.example.test/callback"],
        }
    )
    with pytest.raises(RegistrationError):
        await proxy.register_client(other)
    assert await proxy.get_client("upstream-app") is None


async def test_synthetic_asgi_discovery_and_registration(
    harness: tuple[Any, ...],
) -> None:
    proxy, *_ = harness
    app = FastMCP("synthetic-auth", auth=proxy).http_app()
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url="https://mcp-alpha.example.test",
    ) as client:
        discovery = await client.get("/.well-known/oauth-authorization-server")
        assert discovery.status_code == 200
        assert discovery.json()["authorization_endpoint"].startswith(
            "https://mcp-alpha.example.test/"
        )
        result = await client.post(
            "/register",
            json={
                "redirect_uris": ["https://other.example.test/callback"],
                "token_endpoint_auth_method": "none",
            },
        )
        assert result.status_code == 400


async def test_missing_binding_and_forged_downstream_token_cannot_establish_identity(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, _, state, *_ = harness
    tokens = await issue()
    head, payload, signature = tokens.access_token.split(".")
    forged = ".".join((
        head,
        payload,
        ("A" if signature[0] != "A" else "B") + signature[1:],
    ))
    assert await proxy.load_access_token(forged) is None
    await state.clear_collections(("moneybin-remote-token-bindings",))
    assert await proxy.load_access_token(tokens.access_token) is None


async def test_client_mismatch_and_stale_grant_prevent_any_upstream_refresh(
    harness: tuple[Any, ...],
) -> None:
    proxy, client, issue, calls, state, authority, *_ = harness
    tokens = await issue()
    connection = await approve(proxy, tokens.access_token, authority)
    refresh = await proxy.load_refresh_token(client, tokens.refresh_token)
    assert refresh is not None
    with pytest.raises(TokenError):
        await proxy.exchange_refresh_token(
            client.model_copy(update={"client_id": "other-client"}), refresh, ["openid"]
        )
    grant = await state.get_grant(connection)
    assert grant is not None
    await authority.revoke(grant.id)
    with pytest.raises(TokenError):
        await proxy.exchange_refresh_token(client, refresh, ["openid"])
    assert calls == []


async def test_provider_issuer_spelling_must_match_the_pin_exactly(
    harness: tuple[Any, ...],
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    _, _, issue, _, state, authority, owner, deployment, config, secrets, http = harness
    other = deployment.identity_issuer + "/"
    owner["issuer"] = other
    with pytest.raises(TokenError):
        await issue()
    with pytest.raises(ValueError, match="discovery issuer"):
        await create_remote_auth(
            deployment.model_copy(update={"identity_issuer": other}),
            config,
            secrets,
            state,
            authority,
            approved_redirect_uris=(CALLBACK,),
            metadata_client=http,
        )


async def test_initial_wrong_owner_does_not_establish_connection(
    harness: tuple[Any, ...],
) -> None:
    _, _, issue, _, _, _, owner, *_ = harness
    owner["subject"] = "other-owner"
    with pytest.raises(TokenError):
        await issue()


async def test_factory_requires_explicit_upstream_client_and_secret(
    harness: tuple[Any, ...],
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth
    from moneybin.secrets import REMOTE_MCP_SIGNING_KEY, SecretNotFoundError

    _, _, _, _, state, authority, _, deployment, config, secret_store, http = harness
    with pytest.raises(ValueError):
        await create_remote_auth(
            deployment,
            RemoteMCPConfig(),
            secret_store,
            state,
            authority,
            approved_redirect_uris=(CALLBACK,),
            metadata_client=http,
        )
    secret_store.values.pop(REMOTE_MCP_SIGNING_KEY)
    with pytest.raises(SecretNotFoundError):
        await create_remote_auth(
            deployment,
            config,
            secret_store,
            state,
            authority,
            approved_redirect_uris=(CALLBACK,),
            metadata_client=http,
        )


async def test_access_verification_never_transparently_refreshes_upstream(
    harness: tuple[Any, ...],
) -> None:
    proxy, _, issue, calls, state, *_ = harness
    tokens = await issue()
    claims = proxy.jwt_issuer.verify_token(tokens.access_token)
    store = state.oauth_storage()
    mapping = await store.get(claims["jti"], collection="mcp-jti-mappings")
    assert mapping is not None
    upstream = await store.get(
        mapping["upstream_token_id"], collection="mcp-upstream-tokens"
    )
    assert upstream is not None
    upstream["expires_at"] = 0
    await store.put(
        mapping["upstream_token_id"], upstream, collection="mcp-upstream-tokens"
    )
    with patch.object(
        proxy, "_token_validator", AsyncMock(verify_token=AsyncMock(return_value=None))
    ):
        assert await proxy.load_access_token(tokens.access_token) is None
    assert calls == []


@pytest.mark.parametrize(
    "field",
    ["authorization_endpoint", "token_endpoint", "jwks_uri", "revocation_endpoint"],
)
async def test_discovery_cannot_move_credential_endpoints_off_pinned_origin(
    harness: tuple[Any, ...], field: str
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    proxy, _, _, _, state, authority, _, deployment, config, secret_store, http = (
        harness
    )
    document = proxy.oidc_config.model_dump(mode="json")
    document[field] = "https://other.example.test/endpoint"
    with patch.object(
        http, "get", AsyncMock(return_value=httpx2.Response(200, json=document))
    ):
        with pytest.raises(ValueError):
            await create_remote_auth(
                deployment,
                config,
                secret_store,
                state,
                authority,
                approved_redirect_uris=(CALLBACK,),
                metadata_client=http,
            )


@pytest.mark.parametrize("mutation", ["connection_id", "revoked"])
async def test_semantically_corrupt_binding_denies_identity(
    harness: tuple[Any, ...], mutation: str
) -> None:
    proxy, _, issue, _, state, *_ = harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    connection_id = identity.claims["connection_id"]
    store = state.oauth_storage()
    record = await store.get(connection_id, collection="moneybin-remote-connections")
    assert record is not None
    if mutation == "connection_id":
        record["connection"] = {
            **record["connection"],
            "connection_id": "different-connection",
        }
    else:
        record["revoked"] = "false"
    await store.put(connection_id, record, collection="moneybin-remote-connections")
    assert await proxy.load_access_token(tokens.access_token) is None


@pytest.mark.parametrize("method", ["fetch_token", "refresh_token"])
async def test_maintained_upstream_oauth_wire_and_environment_isolation(
    method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.auth import RemoteOAuthClient

    monkeypatch.setenv("HTTPS_PROXY", "http://untrusted-proxy.example.test:8080")
    monkeypatch.setattr(
        "httpx2._client.get_environment_proxies",
        lambda: (_ for _ in ()).throw(AssertionError("Ambient proxy lookup")),
    )
    seen: list[httpx2.Request] = []

    def response(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(
            200,
            json={
                "access_token": "synthetic-access",
                "token_type": "Bearer",
                "expires_in": 60,
            },
        )

    client = RemoteOAuthClient(
        client_id="upstream-app",
        client_secret="synthetic-secret",  # noqa: S106  # synthetic test credential
        token_endpoint_auth_method="client_secret_basic",  # noqa: S106  # OAuth method
        config=RemoteMCPConfig(),
        transport=httpx2.MockTransport(response),
    )
    try:
        token = await getattr(client, method)(
            url="https://id.example.test/token",
            **(
                {"code": "synthetic-code", "redirect_uri": CALLBACK}
                if method == "fetch_token"
                else {"refresh_token": "synthetic-refresh", "scope": "openid"}
            ),
        )
    finally:
        await client.aclose()
    assert token["access_token"] == "synthetic-access"  # noqa: S105  # synthetic fixture
    form = parse_qs(seen[0].content.decode())
    assert form["grant_type"] == [
        "authorization_code" if method == "fetch_token" else "refresh_token"
    ]
    assert seen[0].headers["authorization"].startswith("Basic ")
    assert "client_secret" not in form
    if method == "refresh_token":
        assert token["refresh_token"] == "synthetic-refresh"  # noqa: S105  # synthetic fixture


async def test_untested_fastmcp_version_fails_closed(harness: tuple[Any, ...]) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    _, _, _, _, state, authority, _, deployment, config, secret_store, http = harness
    with patch("moneybin.mcp.remote.auth.package_version", return_value="4.1.7"):
        with pytest.raises(ValueError, match="version"):
            await create_remote_auth(
                deployment,
                config,
                secret_store,
                state,
                authority,
                approved_redirect_uris=(CALLBACK,),
                metadata_client=http,
            )


class OwnedTokenTransport(httpx2.AsyncBaseTransport):
    """Record synthetic OAuth wire requests and expose owned cleanup behavior."""

    def __init__(self, failure: str | None = None) -> None:
        """Optionally stall token IO or cleanup to exercise the adapter deadline."""
        self.failure = failure
        self.requests: list[httpx2.Request] = []
        self.started = asyncio.Event()
        self.close_started = False
        self.closed = False

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        if self.closed:
            raise httpx2.TransportError("Synthetic transport is closed")
        self.requests.append(request)
        self.started.set()
        if self.failure in {"timeout", "cancellation"}:
            await asyncio.Event().wait()
        return httpx2.Response(
            500 if self.failure == "status" else 200,
            json={
                "access_token": "synthetic-access",
                "token_type": "Bearer",
                "expires_in": 60,
            },
            request=request,
        )

    async def aclose(self) -> None:
        self.close_started = True
        if self.failure == "cleanup_timeout":
            await asyncio.Event().wait()
        self.closed = True


@pytest.mark.parametrize("method", ["fetch_token", "refresh_token"])
async def test_factory_owns_fresh_transport_for_each_maintained_token_request(
    harness: tuple[Any, ...], method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.auth import RemoteOIDCProxy, create_remote_auth

    _, _, _, _, state, authority, _, deployment, config, secret_store, http = harness
    transports: list[OwnedTokenTransport] = []

    def transport_factory() -> OwnedTokenTransport:
        transport = OwnedTokenTransport()
        transports.append(transport)
        return transport

    monkeypatch.setenv("HTTPS_PROXY", "http://untrusted-proxy.example.test:8080")
    monkeypatch.setattr(
        "httpx2._client.get_environment_proxies",
        lambda: (_ for _ in ()).throw(AssertionError("Ambient proxy lookup")),
    )
    proxy = await create_remote_auth(
        deployment,
        config,
        secret_store,
        state,
        authority,
        approved_redirect_uris=(CALLBACK,),
        metadata_client=http,
        upstream_transport_factory=transport_factory,
    )
    assert transports == []
    context = RemoteOIDCProxy._upstream_oauth_client  # pyright: ignore[reportPrivateUsage]  # pinned maintained extension seam
    for index in range(2):
        async with context(proxy) as upstream:
            token = await getattr(upstream, method)(
                url=str(proxy.oidc_config.token_endpoint),
                **(
                    {"code": "synthetic-code", "redirect_uri": CALLBACK}
                    if method == "fetch_token"
                    else {"refresh_token": "synthetic-refresh", "scope": "openid"}
                ),
            )
            assert token["access_token"] == "synthetic-access"  # noqa: S105  # synthetic fixture
            assert not transports[index].closed
        assert transports[index].closed
    assert len(transports) == 2 and transports[0] is not transports[1]
    for transport in transports:
        assert len(transport.requests) == 1
        request = transport.requests[0]
        assert request.method == "POST"
        assert str(request.url) == "https://id-alpha.example.test/token"
        assert request.headers["authorization"] == "Basic " + base64.b64encode(
            b"upstream-app:synthetic-client-secret"
        ).decode("ascii")
        assert parse_qs(request.content.decode()) == (
            {
                "grant_type": ["authorization_code"],
                "code": ["synthetic-code"],
                "redirect_uri": [CALLBACK],
            }
            if method == "fetch_token"
            else {
                "grant_type": ["refresh_token"],
                "refresh_token": ["synthetic-refresh"],
                "scope": ["openid"],
            }
        )


@pytest.mark.parametrize(
    "failure", ["timeout", "status", "cancellation", "cleanup_timeout"]
)
async def test_factory_owned_transport_cleanup_is_bounded_on_failure(
    harness: tuple[Any, ...], failure: str
) -> None:
    from moneybin.mcp.remote.auth import RemoteOIDCProxy, create_remote_auth

    _, _, _, _, state, authority, _, deployment, _, secret_store, http = harness
    config = RemoteMCPConfig(
        upstream_client_id="upstream-app", metadata_timeout_seconds=0.02
    )
    transport = OwnedTokenTransport(failure)
    proxy = await create_remote_auth(
        deployment,
        config,
        secret_store,
        state,
        authority,
        approved_redirect_uris=(CALLBACK,),
        metadata_client=http,
        upstream_transport_factory=lambda: transport,
    )
    context = RemoteOIDCProxy._upstream_oauth_client  # pyright: ignore[reportPrivateUsage]  # pinned maintained extension seam

    async def request_token() -> None:
        async with context(proxy) as upstream:
            await upstream.fetch_token(
                url=str(proxy.oidc_config.token_endpoint), code="synthetic-code"
            )

    started = asyncio.get_running_loop().time()
    task = asyncio.create_task(request_token())
    if failure == "cancellation":
        await transport.started.wait()
        task.cancel()
    error = (
        asyncio.CancelledError
        if failure == "cancellation"
        else httpx2.HTTPStatusError
        if failure == "status"
        else TimeoutError
    )
    with pytest.raises(error):
        await task
    assert asyncio.get_running_loop().time() - started < 0.5
    assert transport.close_started
    assert transport.closed is (failure != "cleanup_timeout")


@pytest.mark.parametrize("failure", ["timeout", "status"])
async def test_upstream_operation_has_total_deadline_and_closes_on_failure(
    harness: tuple[Any, ...], failure: str
) -> None:
    from moneybin.mcp.remote.auth import RemoteOAuthClient, RemoteOIDCProxy

    proxy, *_ = harness
    config = RemoteMCPConfig(metadata_timeout_seconds=0.01)

    class Transport(httpx2.AsyncBaseTransport):
        closed = False

        async def handle_async_request(
            self, request: httpx2.Request
        ) -> httpx2.Response:
            if failure == "timeout":
                await asyncio.Event().wait()
            return httpx2.Response(500, request=request)

        async def aclose(self) -> None:
            self.closed = True

    transport = Transport()
    client = RemoteOAuthClient(
        client_id="upstream-app",
        client_secret="synthetic-secret",  # noqa: S106  # synthetic test credential
        token_endpoint_auth_method="client_secret_basic",  # noqa: S106  # OAuth method
        config=config,
        transport=transport,
    )
    started = asyncio.get_running_loop().time()
    with (
        patch.object(proxy, "_config", config),
        patch.object(proxy, "_create_upstream_oauth_client", return_value=client),
    ):
        with pytest.raises(
            TimeoutError if failure == "timeout" else httpx2.HTTPStatusError
        ):
            context = RemoteOIDCProxy._upstream_oauth_client  # pyright: ignore[reportPrivateUsage]  # pinned maintained extension seam
            async with context(proxy) as upstream:
                await upstream.fetch_token(
                    url="https://id.example.test/token", code="synthetic-code"
                )
    assert asyncio.get_running_loop().time() - started < 0.5
    assert transport.closed


@pytest.mark.parametrize(
    "stored",
    [
        "legacy-secret-sentinel",
        '{"version":1,"client_id":"other-client","secret_id":"11111111-1111-4111-8111-111111111111","secret":"private-secret-sentinel"}',
        '{"version":2,"client_id":"upstream-app","secret_id":"11111111-1111-4111-8111-111111111111","secret":"private-secret-sentinel"}',
    ],
)
async def test_factory_refuses_unbound_credentials_before_provider_io(
    tmp_path: Path, stored: str
) -> None:
    from moneybin.mcp.remote.auth import create_remote_auth

    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    config = RemoteMCPConfig(upstream_client_id="upstream-app")
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=config.max_auth_storage_bytes
    )
    secrets.set_key(REMOTE_MCP_OIDC_CLIENT_SECRET, stored)

    def unexpected(request: httpx2.Request) -> httpx2.Response:
        raise AssertionError("Provider IO happened before credential validation")

    metadata = BoundedMetadataClient(
        allowed_urls=[deployment.identity_issuer + "/.well-known/openid-configuration"],
        config=config,
        transport=httpx2.MockTransport(unexpected),
    )
    try:
        with pytest.raises(ValueError, match="credential") as error:
            await create_remote_auth(
                deployment,
                config,
                secrets,
                state,
                RemoteAuthority(state, config),
                approved_redirect_uris=(CALLBACK,),
                metadata_client=metadata,
            )
        assert "sentinel" not in str(error.value)
    finally:
        await metadata.aclose()
        await state.close()
