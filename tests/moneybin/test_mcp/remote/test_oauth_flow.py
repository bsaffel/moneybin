"""Browser OAuth acceptance uses only in-memory HTTP and synthetic identities."""

from __future__ import annotations

import base64
import json
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx2
import pytest
import time_machine
from fastmcp import FastMCP
from joserfc import jwt
from joserfc.jwk import RSAKey
from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.auth import (
    RemoteOAuthClient,
    RemoteOIDCProxy,
    create_remote_auth,
)
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.metadata import BoundedMetadataClient
from moneybin.mcp.remote.protocol_guard import ExactResourceGuard
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    save_remote_oidc_credential,
)
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets, make_deployment

FIXTURE_RECORD_ID = "11111111-1111-4111-8111-111111111111"

_CALLBACK = "https://client.example.test/callback"
_VERIFIER = "synthetic-downstream-verifier-" + "a" * 43


def _challenge(verifier: str) -> str:
    return (
        base64
        .urlsafe_b64encode(sha256(verifier.encode()).digest())
        .decode()
        .rstrip("=")
    )


class _Form(HTMLParser):
    def __init__(self, html: str) -> None:
        super().__init__()
        self.fields: dict[str, str] = {}
        self.feed(html)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag == "input" and values.get("type") == "hidden":
            name, value = values.get("name"), values.get("value")
            if name is not None and value is not None:
                self.fields[name] = value


class _JSONStream(httpx2.AsyncByteStream):
    def __init__(self, value: object) -> None:
        self.body = json.dumps(value).encode()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self.body


@dataclass
class _Flow:
    deployment: ProfileDeployment
    config: RemoteMCPConfig
    secrets: MemorySecrets
    state: RemoteStateStore
    authority: RemoteAuthority
    metadata: BoundedMetadataClient
    key: RSAKey
    monkeypatch: pytest.MonkeyPatch
    token_forms: list[dict[str, list[str]]] = field(default_factory=list)
    codes: dict[str, dict[str, list[str]]] = field(default_factory=dict)

    def upstream(self, request: httpx2.Request) -> httpx2.Response:
        """A synthetic Pocket IdP checks the maintained OAuth client's wire format."""
        issuer = self.deployment.identity_issuer
        if str(request.url).startswith(issuer + "/authorize?"):
            fields = parse_qs(request.url.query.decode())
            assert fields["client_id"] == ["synthetic-upstream"]
            assert fields["response_type"] == ["code"]
            assert fields["redirect_uri"] == [
                self.deployment.resource_url.removesuffix("/mcp") + "/auth/callback"
            ]
            assert fields["code_challenge_method"] == ["S256"]
            code = secrets.token_urlsafe(24)
            self.codes[code] = fields
            location = (
                fields["redirect_uri"][0]
                + "?"
                + urlencode({
                    "state": fields["state"][0],
                    "code": code,
                })
            )
            return httpx2.Response(302, headers={"location": location})
        assert str(request.url) == issuer + "/token"
        assert request.method == "POST"
        expected_basic = base64.b64encode(
            b"synthetic-upstream:synthetic-client-secret"
        ).decode()
        assert request.headers["authorization"] == "Basic " + expected_basic
        form = parse_qs(request.content.decode())
        self.token_forms.append(form)
        assert "resource" not in form
        if form["grant_type"] == ["authorization_code"]:
            authorization = self.codes.pop(form["code"][0], None)
            if authorization is None:
                return httpx2.Response(400, json={"error": "invalid_grant"})
            assert form["redirect_uri"] == authorization["redirect_uri"]
            assert [_challenge(form["code_verifier"][0])] == authorization[
                "code_challenge"
            ]
        else:
            assert form["grant_type"] == ["refresh_token"]
            assert form["refresh_token"][0].startswith("synthetic-refresh-")
        now = int(time.time())
        signed = jwt.encode(
            {"alg": "RS256", "kid": "synthetic-key"},
            {
                "iss": issuer,
                "sub": self.deployment.owner_subject,
                "aud": "synthetic-upstream",
                "iat": now,
                "exp": now + 3600,
            },
            self.key,
        )
        return httpx2.Response(
            200,
            json={
                "access_token": "synthetic-upstream-access",
                "refresh_token": "synthetic-refresh-" + secrets.token_urlsafe(24),
                "id_token": signed,
                "token_type": "Bearer",
                "expires_in": 3600,
                "scope": "openid",
            },
        )

    @asynccontextmanager
    async def browser(
        self,
    ) -> AsyncGenerator[tuple[RemoteOIDCProxy, httpx2.AsyncClient]]:
        proxy = await create_remote_auth(
            self.deployment,
            self.config,
            self.secrets,
            self.state,
            self.authority,
            approved_redirect_uris=(_CALLBACK,),
            metadata_client=self.metadata,
        )

        def upstream_client() -> RemoteOAuthClient:
            return RemoteOAuthClient(
                client_id="synthetic-upstream",
                client_secret="synthetic-client-secret",  # noqa: S106  # fixture only
                token_endpoint_auth_method="client_secret_basic",  # noqa: S106  # method
                config=self.config,
                transport=httpx2.MockTransport(self.upstream),
            )

        self.monkeypatch.setattr(
            proxy, "_create_upstream_oauth_client", upstream_client
        )
        server = FastMCP("Synthetic OAuth protocol acceptance", auth=proxy)

        @server.tool
        def synthetic_probe() -> dict[str, bool]:
            return {"synthetic": True}

        app = server.http_app(path="/mcp", stateless_http=True, json_response=True)
        guarded = ExactResourceGuard(
            app, resource=self.deployment.resource_url, config=self.config
        )
        async with (
            app.router.lifespan_context(app),
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=guarded),
                base_url=self.deployment.resource_url.removesuffix("/mcp"),
                follow_redirects=False,
                trust_env=False,
            ) as browser,
        ):
            yield proxy, browser


@pytest.fixture
async def flow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[_Flow]:
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(upstream_client_id="synthetic-upstream")
    store = MemorySecrets()
    save_remote_oidc_credential(
        store,
        profile=deployment.profile_id,
        credential=RemoteOIDCCredential(
            client_id="synthetic-upstream",
            secret_id=FIXTURE_RECORD_ID,
            secret=SecretStr("synthetic-client-secret"),
        ),
    )
    state = await RemoteStateStore.initialize(
        deployment, store, max_size_bytes=config.max_auth_storage_bytes
    )
    key = RSAKey.generate_key(2048, parameters={"kid": "synthetic-key"})
    issuer = deployment.identity_issuer
    discovery = issuer + "/.well-known/openid-configuration"
    jwks = issuer + "/jwks"

    def metadata(request: httpx2.Request) -> httpx2.Response:
        assert str(request.url) in {discovery, jwks}
        document = (
            {"keys": [key.as_dict(private=False)]}
            if str(request.url) == jwks
            else {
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
        )
        return httpx2.Response(200, stream=_JSONStream(document))

    http = BoundedMetadataClient(
        allowed_urls=[discovery, jwks],
        config=config,
        transport=httpx2.MockTransport(metadata),
    )
    harness = _Flow(
        deployment,
        config,
        store,
        state,
        RemoteAuthority(state, config),
        http,
        key,
        monkeypatch,
    )
    try:
        yield harness
    finally:
        await http.aclose()
        await harness.state.close()


async def _register(browser: httpx2.AsyncClient) -> str:
    response = await browser.post(
        "/register",
        json={
            "client_name": "Synthetic protocol client",
            "redirect_uris": [_CALLBACK],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "scope": "openid",
        },
    )
    assert response.status_code == 201, response.text
    return str(response.json()["client_id"])


async def _consent(
    flow: _Flow, browser: httpx2.AsyncClient, client_id: str
) -> tuple[str, dict[str, str]]:
    response = await browser.get(
        "/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": _CALLBACK,
            "response_type": "code",
            "scope": "openid",
            "state": "synthetic-downstream-state",
            "code_challenge": _challenge(_VERIFIER),
            "code_challenge_method": "S256",
            "resource": flow.deployment.resource_url,
        },
    )
    assert response.status_code == 302, response.text
    location = response.headers["location"]
    assert urlsplit(location).path == "/consent"
    page = await browser.get(location)
    assert page.status_code == 200
    assert "set-cookie" in page.headers
    form = _Form(page.text).fields
    assert form["csrf_token"] and form["txn_id"]
    return location, {**form, "action": "approve"}


async def _callback(flow: _Flow, browser: httpx2.AsyncClient, client_id: str) -> str:
    location, fields = await _consent(flow, browser, client_id)
    approved = await browser.post(location, data=fields)
    assert approved.status_code == 302, approved.text
    async with httpx2.AsyncClient(
        transport=httpx2.MockTransport(flow.upstream), trust_env=False
    ) as upstream_browser:
        authorized = await upstream_browser.get(approved.headers["location"])
    assert authorized.status_code == 302
    callback = await browser.get(authorized.headers["location"])
    assert callback.status_code == 302, callback.text
    target = urlsplit(callback.headers["location"])
    assert target.scheme + "://" + target.netloc + target.path == _CALLBACK
    query = parse_qs(target.query)
    assert query["state"] == ["synthetic-downstream-state"]
    replay = await browser.get(authorized.headers["location"])
    assert replay.status_code == 400
    return query["code"][0]


async def _exchange(
    flow: _Flow,
    browser: httpx2.AsyncClient,
    client_id: str,
    code: str,
    *,
    verifier: str = _VERIFIER,
) -> httpx2.Response:
    return await browser.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "client_id": client_id,
            "redirect_uri": _CALLBACK,
            "code": code,
            "code_verifier": verifier,
            "resource": flow.deployment.resource_url,
        },
    )


async def _refresh(
    flow: _Flow, browser: httpx2.AsyncClient, client_id: str, token: str
) -> httpx2.Response:
    return await browser.post(
        "/token",
        data={
            "grant_type": "refresh_token",
            "client_id": client_id,
            "refresh_token": token,
            "resource": flow.deployment.resource_url,
        },
    )


async def _connection(proxy: RemoteOIDCProxy, access: str) -> VerifiedConnection:
    identity = await proxy.load_access_token(access)
    assert identity is not None
    assert identity.claims is not None
    return VerifiedConnection(
        issuer=identity.claims["iss"],
        subject=identity.claims["sub"],
        client_id=identity.client_id,
        connection_id=identity.claims["connection_id"],
        resource=identity.claims["resource"],
    )


async def _approve(flow: _Flow, connection: VerifiedConnection) -> None:
    await flow.authority.approve(
        GrantApproval(
            connection=connection,
            operations=frozenset({"reports.read"}),
            classes=frozenset({DataClass.AGGREGATE}),
            purpose="Synthetic protocol acceptance",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version="1",
        )
    )
    flow.authority.heartbeat()
    flow.authority.unlock(timedelta(minutes=5))


async def _probe(browser: httpx2.AsyncClient, access: str) -> httpx2.Response:
    headers = {
        "authorization": "Bearer " + access,
        "accept": "application/json, text/event-stream",
    }
    initialized = await browser.post(
        "/mcp",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "synthetic-oauth-flow", "version": "1"},
            },
        },
    )
    if initialized.status_code != 200:
        return initialized
    assert "capabilities" in initialized.json()["result"]
    return await browser.post(
        "/mcp",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "synthetic_probe", "arguments": {}},
        },
    )


async def test_browser_consent_pkce_identity_approval_refresh_and_revocation(
    flow: _Flow,
) -> None:
    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        response = await _exchange(flow, browser, client_id, code)
        assert response.status_code == 200, response.text
        token: dict[str, Any] = response.json()
        connection = await _connection(proxy, token["access_token"])
        assert await flow.state.get_grant(connection) is None
        with pytest.raises(RemoteAccessDeniedError):
            await flow.authority.register_request(connection, "reports.read")
        denied = await _refresh(flow, browser, client_id, token["refresh_token"])
        assert denied.status_code == 401, denied.text
        assert denied.json()["error"] == "invalid_grant"
        assert len(flow.token_forms) == 1
        # This constant-only server proves authenticated MCP transport, not finance.
        probe = await _probe(browser, token["access_token"])
        assert probe.status_code == 200, probe.text
        assert probe.json()["result"]["structuredContent"] == {"synthetic": True}
        await _approve(flow, connection)
        request = await flow.authority.register_request(connection, "reports.read")
        flow.authority.check(request)
        await flow.authority.finish_request(request)
        refreshed = await _refresh(flow, browser, client_id, token["refresh_token"])
        assert refreshed.status_code == 200, refreshed.text
        current = refreshed.json()
        assert current["refresh_token"] != token["refresh_token"]
        assert await _connection(proxy, current["access_token"]) == connection
        replay = await _refresh(flow, browser, client_id, token["refresh_token"])
        assert replay.status_code == 401
        assert replay.json()["error"] == "invalid_grant"
        assert len(flow.token_forms) == 2
        await proxy.revoke_connection(connection.connection_id)
        assert await flow.state.get_grant(connection) is None
        assert (await _probe(browser, current["access_token"])).status_code == 401
        assert (
            await _refresh(flow, browser, client_id, current["refresh_token"])
        ).status_code == 401


async def test_browser_csrf_and_callback_binding_require_the_original_cookie(
    flow: _Flow,
) -> None:
    async with flow.browser() as (_, browser):
        client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        cookies = httpx2.Cookies(browser.cookies)
        browser.cookies.clear()
        denied = await browser.post(location, data=fields)
        assert denied.status_code == 403
        browser.cookies.update(cookies)
        bad_csrf = await browser.post(
            location, data={**fields, "csrf_token": "invalid"}
        )
        assert bad_csrf.status_code == 400
        approved = await browser.post(location, data=fields)
        assert approved.status_code == 302
        state = parse_qs(urlsplit(approved.headers["location"]).query)["state"][0]
        browser.cookies.clear()
        callback = await browser.get(
            "/auth/callback", params={"code": "synthetic", "state": state}
        )
        assert callback.status_code == 403
        assert flow.token_forms == []
        unknown = await browser.get(
            "/auth/callback", params={"code": "synthetic", "state": "unknown"}
        )
        assert unknown.status_code == 400


async def test_browser_pkce_wrong_verifier_code_reuse_and_wrong_resource_are_denied(
    flow: _Flow,
) -> None:
    async with flow.browser() as (_, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        denied = await _exchange(flow, browser, client_id, code, verifier="wrong" * 12)
        assert denied.status_code == 401, denied.text
        assert denied.json()["error"] == "invalid_grant"
        good = await _exchange(flow, browser, client_id, code)
        assert good.status_code == 200, good.text
        repeated = await _exchange(flow, browser, client_id, code)
        assert repeated.status_code == 401
        assert repeated.json()["error"] == "invalid_grant"
        wrong_resource = await browser.post(
            "/token",
            data={
                "grant_type": "refresh_token",
                "client_id": client_id,
                "refresh_token": good.json()["refresh_token"],
                "resource": "https://other.example.test/mcp",
            },
        )
        assert wrong_resource.status_code == 400
        assert wrong_resource.json()["error"] == "invalid_target"


async def test_browser_tokens_and_client_survive_restart_but_local_unlock_does_not(
    flow: _Flow,
) -> None:
    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        response = await _exchange(flow, browser, client_id, code)
        assert response.status_code == 200, response.text
        token = response.json()
        connection = await _connection(proxy, token["access_token"])
        await _approve(flow, connection)
    await flow.authority.lock()
    await flow.state.close()
    flow.state = await RemoteStateStore.open(
        flow.deployment, flow.secrets, max_size_bytes=flow.config.max_auth_storage_bytes
    )
    flow.authority = RemoteAuthority(flow.state, flow.config)
    async with flow.browser() as (proxy, browser):
        assert await _connection(proxy, token["access_token"]) == connection
        assert (await _probe(browser, token["access_token"])).status_code == 200
        with pytest.raises(RemoteAccessDeniedError):
            await flow.authority.register_request(connection, "reports.read")
        assert await flow.state.get_grant(connection) is not None
        refreshed = await _refresh(flow, browser, client_id, token["refresh_token"])
        assert refreshed.status_code == 200, refreshed.text
        flow.authority.heartbeat()
        flow.authority.unlock(timedelta(minutes=5))
        request = await flow.authority.register_request(connection, "reports.read")
        await flow.authority.finish_request(request)


async def test_browser_callback_expires_at_the_original_transaction_deadline(
    flow: _Flow,
) -> None:
    async with flow.browser() as (_, browser):
        client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        approved = await browser.post(location, data=fields)
        assert approved.status_code == 302
        state = parse_qs(urlsplit(approved.headers["location"]).query)["state"][0]
        future = datetime.now(UTC) + timedelta(
            seconds=flow.config.authorization_seconds + 1
        )
        with time_machine.travel(future, tick=False):
            callback = await browser.get(
                "/auth/callback", params={"code": "synthetic", "state": state}
            )
        assert callback.status_code == 400
        assert flow.token_forms == []
