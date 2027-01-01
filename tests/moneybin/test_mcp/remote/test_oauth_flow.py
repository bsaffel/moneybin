"""Browser OAuth acceptance uses only in-memory HTTP and synthetic identities."""

from __future__ import annotations

import base64
import json
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable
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
    RemoteOIDCProxy,
    create_remote_auth,
)
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.metadata import BoundedMetadataClient
from moneybin.mcp.remote.protocol_guard import ExactResourceGuard
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    save_remote_oidc_credential,
)
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.test_mcp.remote.test_egress import SensitivePayload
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
    secrets: SecretStore
    state: RemoteStateStore
    authority: RemoteAuthority
    metadata: BoundedMetadataClient
    key: RSAKey
    monkeypatch: pytest.MonkeyPatch
    upstream_id: str
    upstream_secret: SecretStr
    token_forms: list[dict[str, list[str]]] = field(default_factory=list)
    codes: dict[str, dict[str, list[str]]] = field(default_factory=dict)

    def upstream(self, request: httpx2.Request) -> httpx2.Response:
        """A synthetic Pocket IdP checks the maintained OAuth client's wire format."""
        issuer = self.deployment.identity_issuer
        if str(request.url).startswith(issuer + "/authorize?"):
            fields = parse_qs(request.url.query.decode())
            assert fields["client_id"] == [self.upstream_id]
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
            f"{self.upstream_id}:{self.upstream_secret.get_secret_value()}".encode()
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
                "aud": self.upstream_id,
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
        *,
        signed_chatgpt: bool = False,
    ) -> AsyncGenerator[tuple[RemoteOIDCProxy, httpx2.AsyncClient]]:
        proxy = await create_remote_auth(
            self.deployment,
            self.config,
            self.secrets,
            self.state,
            self.authority,
            approved_redirect_uris=(_CALLBACK,),
            signed_chatgpt=signed_chatgpt,
            metadata_client=self.metadata,
            upstream_transport_factory=lambda: httpx2.MockTransport(self.upstream),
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
    async with profile_flow(tmp_path, monkeypatch, "alpha") as harness:
        yield harness


@asynccontextmanager
async def profile_flow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, profile: str
) -> AsyncGenerator[_Flow]:
    deployment = make_deployment(tmp_path, profile)
    config = RemoteMCPConfig(upstream_client_id="synthetic-upstream")
    store = MemorySecrets(profile)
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
    async with oauth_flow(
        deployment,
        config,
        store,
        state,
        monkeypatch,
        upstream_id="synthetic-upstream",
        upstream_secret=SecretStr("synthetic-client-secret"),
    ) as harness:
        yield harness


@asynccontextmanager
async def oauth_flow(
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    store: SecretStore,
    state: RemoteStateStore,
    monkeypatch: pytest.MonkeyPatch,
    *,
    upstream_id: str,
    upstream_secret: SecretStr,
) -> AsyncGenerator[_Flow]:
    """Exercise OAuth against the given authority and expected provider credentials."""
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
        upstream_id,
        upstream_secret,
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
    return await _complete_callback(flow, browser, location, fields)


async def _complete_callback(
    flow: _Flow,
    browser: httpx2.AsyncClient,
    location: str,
    fields: dict[str, str],
    *,
    check_replay: bool = True,
) -> str:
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
    if target.hostname == "chatgpt.com":
        metadata = (await browser.get("/.well-known/oauth-authorization-server")).json()
        assert query["iss"] == [metadata["issuer"]]
    assert query["state"] == ["synthetic-downstream-state"]
    if check_replay:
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
    assertion: dict[str, str] | None = None,
) -> httpx2.Response:
    return await browser.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "client_id": client_id,
            "redirect_uri": _CALLBACK,
            "code": code,
            "code_verifier": verifier,
            **(assertion or {}),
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


async def _login(
    flow: _Flow, browser: httpx2.AsyncClient, client_id: str
) -> tuple[str, str]:
    code = await _callback(flow, browser, client_id)
    response = await _exchange(flow, browser, client_id, code)
    assert response.status_code == 200
    tokens = response.json()
    return tokens["access_token"], tokens["refresh_token"]


async def test_stopping_one_profile_preserves_other_login_refresh_and_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with (
        profile_flow(tmp_path, monkeypatch, "alpha") as alpha,
        alpha.browser() as (proxy, browser),
    ):
        client = await _register(browser)
        access, refresh = await _login(alpha, browser, client)
        connection = await _connection(proxy, access)
        await _approve(alpha, connection)
        async with (
            profile_flow(tmp_path, monkeypatch, "beta") as beta,
            beta.browser() as (_, peer),
        ):
            other, _ = await _login(beta, peer, await _register(peer))
            assert (await _probe(peer, other)).status_code == 200
            assert (await _probe(peer, access)).status_code == 401
            assert (await _probe(browser, other)).status_code == 401

        renewed = await _refresh(alpha, browser, client, refresh)
        assert renewed.status_code == 200
        current = renewed.json()["access_token"]
        assert await _connection(proxy, current) == connection
        request = await alpha.authority.register_request(connection, "reports.read")
        try:
            alpha.authority.check(request)
        finally:
            await alpha.authority.finish_request(request)
        assert (await _probe(browser, current)).status_code == 200
        fresh, _ = await _login(alpha, browser, client)
        assert (await _probe(browser, fresh)).status_code == 200


async def test_unattended_workload_grant_is_not_advertised_or_dispatched(
    flow: _Flow, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import AsyncMock

    grant_type = "urn:ietf:params:oauth:grant-type:jwt-bearer"
    async with flow.browser() as (proxy, browser):
        metadata = await browser.get("/.well-known/oauth-authorization-server")
        assert metadata.status_code == 200
        assert set(metadata.json()["grant_types_supported"]) == {
            "authorization_code",
            "refresh_token",
        }
        exchange = AsyncMock(wraps=proxy.exchange_workload_grant)
        monkeypatch.setattr(proxy, "exchange_workload_grant", exchange)
        assertion = jwt.encode(
            {"typ": "oauth-wag+jwt", "alg": "RS256", "kid": "synthetic-key"},
            {
                "iss": flow.deployment.identity_issuer,
                "sub": "synthetic-workload",
                "aud": flow.deployment.resource_url,
                "exp": int(time.time()) + 60,
            },
            flow.key,
        )
        for client_id in (None, await _register(browser)):
            form = {
                "grant_type": grant_type,
                "assertion": assertion,
                "resource": flow.deployment.resource_url,
            }
            if client_id is not None:
                form["client_id"] = client_id
            response = await browser.post("/token", data=form)
            assert response.status_code in {400, 401}
            assert "access_token" not in response.json()
            assert "refresh_token" not in response.json()
            exchange.assert_not_called()
        assert not flow.token_forms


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


async def test_refresh_retires_only_superseded_token_references(flow: _Flow) -> None:
    from moneybin.mcp.remote.pairing import fingerprint

    collection = "moneybin-remote-token-bindings"
    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        token = (await _exchange(flow, browser, client_id, code)).json()
        connection = await _connection(proxy, token["access_token"])
        await _approve(flow, connection)
        retired: set[str] = set()
        for _ in range(2):
            retired.update(
                fingerprint(token[k]) for k in ("access_token", "refresh_token")
            )
            response = await _refresh(flow, browser, client_id, token["refresh_token"])
            assert response.status_code == 200
            token = response.json()
            assert await _connection(proxy, token["access_token"]) == connection
        for key in ("access_token", "refresh_token"):
            digest = fingerprint(token[key])
            assert digest not in retired
            assert await flow.state.oauth_storage().get(
                digest, collection=collection
            ) == {"connection_id": connection.connection_id}
        for digest in retired:
            assert (
                await flow.state.oauth_storage().get(digest, collection=collection)
                is None
            )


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


@pytest.mark.parametrize("remembered", [False, True])
async def test_browser_tokens_and_client_survive_restart_but_local_unlock_does_not(
    flow: _Flow, remembered: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.moneybin.test_mcp.remote.test_state import make_remembered_approval

    if remembered:
        monkeypatch.setitem(
            globals(), "_CALLBACK", "https://claude.ai/api/mcp/auth_callback"
        )
    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        response = await _exchange(flow, browser, client_id, code)
        assert response.status_code == 200, response.text
        token = response.json()
        connection = await _connection(proxy, token["access_token"])
        if remembered:
            assert await proxy.is_known_connection(
                connection, require_verified_host=True
            )
            terms = make_remembered_approval(flow.deployment).model_copy(
                update={"connection": connection}
            )
            await flow.authority.approve(terms, require_unapproved=True)
            flow.authority.heartbeat()
            flow.authority.unlock(timedelta(minutes=5))
        else:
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
        grant = await flow.state.get_grant(connection)
        assert grant is not None and grant.approval.remembered is remembered
        refreshed = await _refresh(flow, browser, client_id, token["refresh_token"])
        assert refreshed.status_code == 200, refreshed.text
        flow.authority.heartbeat()
        flow.authority.unlock(timedelta(minutes=5))
        request = await flow.authority.register_request(connection, "reports.read")
        assert request.grant == grant
        await flow.authority.finish_request(request)
        await flow.authority.revoke(grant.id)
        assert await proxy.load_access_token(refreshed.json()["access_token"]) is None
        with pytest.raises(RemoteAccessDeniedError):
            await flow.authority.register_request(connection, "reports.read")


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


async def test_verified_callback_requires_current_sharing_grant_on_real_transport(
    flow: _Flow, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Drive real SDK exchange and the guarded ASGI app without a network listener."""
    from unittest.mock import Mock

    from moneybin import database
    from moneybin.mcp._registration import register
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.mcp.remote.app import create_remote_app
    from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION
    from moneybin.privacy.disclosure import remote_host_for_recipient_name
    from moneybin.repositories.consent_repo import ConsentRepo
    from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService

    monkeypatch.setitem(
        globals(), "_CALLBACK", "https://claude.ai/api/mcp/auth_callback"
    )
    monkeypatch.setattr(
        "moneybin.mcp.remote.app.get_current_profile",
        Mock(return_value=flow.deployment.profile_id),
    )
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    monkeypatch.setattr("moneybin.services.consent_service.write_privacy_event", Mock())
    # This in-memory flow has no macOS observer. Freeze both lease clocks together.
    now = datetime.now(UTC)
    flow.authority = RemoteAuthority(
        flow.state, flow.config, now=lambda: now, monotonic=lambda: 1.0
    )
    path = tmp_path / "sharing.duckdb"
    store = Mock()
    store.get_key.return_value = "synthetic-sharing-key"
    with database.Database(
        path, read_only=False, secret_store=store, no_auto_upgrade=False
    ):
        pass
    settings = Mock()
    settings.database.path = path
    settings.database.no_auto_upgrade = False
    monkeypatch.setattr(database, "get_settings", lambda: settings)
    monkeypatch.setattr(database, "SecretStore", lambda: store)
    monkeypatch.setattr(database, "_cached_encryption_key", None)
    monkeypatch.setattr(database, "_migration_check_done", set[Path]())
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None and host.recipient_key
    calls: list[str] = []

    @mcp_tool()
    async def synthetic_report() -> ResponseEnvelope[SensitivePayload]:
        calls.append("read")
        return build_envelope(data=SensitivePayload("SYNTHETIC-AMOUNT"))

    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        code = await _callback(flow, browser, client_id)
        token = (await _exchange(flow, browser, client_id, code)).json()
        connection = await _connection(proxy, token["access_token"])
        assert (await proxy.connections()).items[0].verified_host == "claude-ai"
        await flow.authority.approve(
            GrantApproval(
                connection=connection,
                operations=frozenset({"reports.read"}),
                classes=frozenset({DataClass.TXN_AMOUNT, DataClass.AGGREGATE}),
                purpose="Synthetic sharing check",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
                policy_version=DISCLOSURE_POLICY_VERSION,
            )
        )
        flow.authority.heartbeat()
        flow.authority.unlock(timedelta(minutes=5))
        app = create_remote_app(flow.deployment, flow.config, flow.authority, proxy)
        register(app.server, synthetic_report, "reports", "Synthetic classified read")
        async with (
            app.http_app.router.lifespan_context(app.http_app),
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url=flow.deployment.resource_url.removesuffix("/mcp"),
                trust_env=False,
            ) as client,
        ):

            async def read(access: str) -> httpx2.Response:
                flow.authority.heartbeat()
                return await client.post(
                    "/mcp",
                    headers={
                        "accept": "application/json, text/event-stream",
                        "authorization": f"Bearer {access}",
                    },
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": "reports", "arguments": {}},
                    },
                )

            denied = await read(token["access_token"])
            assert "SYNTHETIC-AMOUNT" not in denied.text
            assert not calls
            with database.Database(
                path, read_only=False, secret_store=store, assume_initialized=True
            ) as db:
                ConsentService(db).grant_host_consent(
                    host=host,
                    approved_via="cli_prompt",
                    actor="test",
                    category=SHARING_CATEGORY,
                )
            refreshed = (
                await _refresh(flow, browser, client_id, token["refresh_token"])
            ).json()
            allowed = await read(refreshed["access_token"])
            assert "SYNTHETIC-AMOUNT" in allowed.text, allowed.text
            # Change only the ledger so connection revocation cannot mask a missing gate.
            with database.Database(
                path, read_only=False, secret_store=store, assume_initialized=True
            ) as db:
                assert (
                    ConsentRepo(db).revoke(
                        feature_category=SHARING_CATEGORY,
                        backend=host.recipient_key,
                        actor="test",
                        recipient_kind="ai_host",
                    )
                    == 1
                )
            revoked = await read(refreshed["access_token"])
            assert "SYNTHETIC-AMOUNT" not in revoked.text
            assert calls == ["read"]


@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "parallel",
        "expired",
        "wrong-client",
        "chatgpt",
        "bad-pkce",
        "cancelled",
        "clock-rollback",
    ],
)
async def test_only_bound_oauth_transaction_can_finish_browser_review(
    flow: _Flow, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from moneybin.services.remote_access.control import LocalControlError

    callback = (
        "https://chatgpt.com/connector_platform_oauth_redirect"
        if case == "chatgpt"
        else "https://claude.ai/api/mcp/auth_callback"
    )
    monkeypatch.setitem(globals(), "_CALLBACK", callback)
    async with flow.browser() as (proxy, browser):
        client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        attempt = secrets.token_urlsafe(32)
        txn = fields["txn_id"]
        if case in {"wrong-client", "chatgpt"}:
            with pytest.raises(LocalControlError):
                await proxy.bind_review_transaction(
                    attempt=attempt,
                    txn_id=txn,
                    client_id="another" if case == "wrong-client" else client_id,
                )
            return
        await proxy.bind_review_transaction(
            attempt=attempt, txn_id=txn, client_id=client_id
        )
        with pytest.raises(LocalControlError):
            await proxy.bind_review_transaction(
                attempt=secrets.token_urlsafe(32), txn_id=txn, client_id=client_id
            )
        if case == "cancelled":
            denied = await browser.get(
                "/auth/callback", params={"error": "access_denied", "state": txn}
            )
            assert denied.status_code == 302
            with pytest.raises(LocalControlError):
                proxy.take_review_connection(attempt)
            return
        if case == "clock-rollback":
            with time_machine.travel(datetime.now(UTC) - timedelta(seconds=30)):
                with pytest.raises(LocalControlError):
                    proxy.take_review_connection(attempt)
            with pytest.raises(LocalControlError):
                proxy.take_review_connection(attempt)
            return
        if case == "parallel":
            other = await _callback(flow, browser, client_id)
            other_token = await _exchange(flow, browser, client_id, other)
            assert other_token.status_code == 200
            assert proxy.take_review_connection(attempt) is None
        code = await _complete_callback(flow, browser, location, fields)
        assert proxy.take_review_connection(attempt) is None
        if case == "expired":
            with time_machine.travel(datetime.now(UTC) + timedelta(seconds=301)):
                with pytest.raises(LocalControlError):
                    proxy.take_review_connection(attempt)
            return
        response = await _exchange(
            flow,
            browser,
            client_id,
            code,
            verifier="x" * 50 if case == "bad-pkce" else _VERIFIER,
        )
        if case == "bad-pkce":
            assert response.status_code != 200
            assert proxy.take_review_connection(attempt) is None
            return
        assert response.status_code == 200
        connection = await _connection(proxy, response.json()["access_token"])
        with pytest.raises(LocalControlError):
            proxy.take_review_connection(secrets.token_urlsafe(32))
        assert proxy.take_review_connection(attempt) == connection
        assert await flow.state.get_grant(connection) is None
        with pytest.raises(LocalControlError):
            proxy.take_review_connection(attempt)


@pytest.mark.parametrize("automatic", [False, True])
async def test_bound_review_receipt_is_private_generation_scoped_and_one_use(
    flow: _Flow, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, automatic: bool
) -> None:
    from pydantic import TypeAdapter

    from moneybin.mcp.remote.operator import LocalOperator
    from moneybin.services.remote_access import control_client
    from moneybin.services.remote_access.control import (
        ControlReply,
        ControlRequest,
        LocalControlError,
    )

    monkeypatch.setitem(
        globals(), "_CALLBACK", "https://claude.ai/api/mcp/auth_callback"
    )
    async with _pair_browser(flow) if automatic else flow.browser() as (proxy, browser):
        attempt = secrets.token_urlsafe(32)
        generation = "a" * 32
        healthy = True
        operator = LocalOperator(
            flow.deployment,
            flow.authority,
            database_path=tmp_path / "unused.duckdb",
            session_healthy=lambda: healthy,
            verified_connection=proxy.is_known_connection,
            verified_assistant=lambda connection: proxy.is_known_connection(
                connection, require_verified_host=True
            ),
            generation=generation,
            take_review_connection=proxy.take_review_connection,
            begin_pairing=proxy.begin_pairing,
            cancel_pairing=proxy.cancel_pairing,
        )

        async def exchange(directory: Path, payload: bytes) -> ControlReply:
            assert directory == flow.deployment.state_dir
            codec: TypeAdapter[ControlRequest] = TypeAdapter(ControlRequest)
            request = codec.validate_json(payload)
            assert attempt not in repr(request)
            result = await operator.handle(request)
            assert attempt not in str(result)
            reply = ControlReply(ok=True, result=result)
            return ControlReply.model_validate_json(reply.model_dump_json())

        monkeypatch.setattr(control_client, "_exchange", exchange)
        client = control_client.RemoteOperatorClient(flow.deployment)
        if automatic:
            proof = await client.begin_pairing(
                attempt=attempt, generation=generation, origin=_WIZARD
            )
            assert (
                await browser.post(
                    _PAIR, headers={"origin": _WIZARD}, data={"proof": proof}
                )
            ).status_code == 204
        client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        if not automatic:
            await proxy.bind_review_transaction(
                attempt=attempt, txn_id=fields["txn_id"], client_id=client_id
            )
        assert (
            await client.take_review_connection(attempt=attempt, generation=generation)
            is None
        )
        code = await _complete_callback(
            flow, browser, location, fields, check_replay=not automatic
        )
        token = await _exchange(flow, browser, client_id, code)
        connection = await _connection(proxy, token.json()["access_token"])
        with pytest.raises(LocalControlError):
            await client.take_review_connection(attempt=attempt, generation="b" * 32)
        healthy = False
        with pytest.raises(LocalControlError):
            await client.take_review_connection(attempt=attempt, generation=generation)
        healthy = True
        assert (
            await client.take_review_connection(attempt=attempt, generation=generation)
            == connection
        )
        with pytest.raises(LocalControlError):
            await client.take_review_connection(attempt=attempt, generation=generation)
        assert await flow.state.get_grant(connection) is None


_WIZARD = "http://127.0.0.1:58113"
_PAIR = "/setup/pair"


@asynccontextmanager
async def _pair_browser(
    flow: _Flow,
) -> AsyncGenerator[tuple[RemoteOIDCProxy, httpx2.AsyncClient]]:
    from unittest.mock import Mock

    from moneybin.mcp.remote.app import create_remote_app

    flow.monkeypatch.setitem(
        globals(), "_CALLBACK", "https://claude.ai/api/mcp/auth_callback"
    )
    flow.monkeypatch.setattr(
        "moneybin.mcp.remote.app.get_current_profile",
        Mock(return_value=flow.deployment.profile_id),
    )
    async with flow.browser(signed_chatgpt=True) as (proxy, _):
        app = create_remote_app(flow.deployment, flow.config, flow.authority, proxy)
        async with (
            app.http_app.router.lifespan_context(app.http_app),
            httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url=flow.deployment.resource_url.removesuffix("/mcp"),
                trust_env=False,
            ) as browser,
        ):
            yield proxy, browser


async def test_signed_client_discovery_requires_explicit_registration_policy(
    flow: _Flow,
) -> None:
    async with flow.browser() as (_, browser):
        meta = (await browser.get("/.well-known/oauth-authorization-server")).json()
        assert not meta.get("client_id_metadata_document_supported")
    async with _pair_browser(flow) as (_, browser):
        meta = (await browser.get("/.well-known/oauth-authorization-server")).json()
        assert meta["client_id_metadata_document_supported"]
        assert meta["authorization_response_iss_parameter_supported"] is True
        assert "private_key_jwt" in meta["token_endpoint_auth_methods_supported"]
        assert set(meta["grant_types_supported"]) == {
            "authorization_code",
            "refresh_token",
        }
        response = await browser.post(
            "/register",
            json={
                "client_name": "ChatGPT",
                "redirect_uris": [
                    "https://chatgpt.com/connector_platform_oauth_redirect"
                ],
                "token_endpoint_auth_method": "none",
            },
        )
        assert response.status_code == 400


def synthetic_chatgpt(
    flow: _Flow, browser: httpx2.AsyncClient, case: str = "valid"
) -> tuple[str, Callable[[], dict[str, str]]]:
    """Serve synthetic client metadata and sign only for this test exchange."""
    client_id = "https://chatgpt.com/oauth/client.json"
    callback = "https://chatgpt.com/connector_platform_oauth_redirect"
    if case == "callback-specific":
        client_id = "https://chatgpt.com/oauth/test_123/client.json"
        callback = "https://chatgpt.com/connector/oauth/test_123"
    jwks = "https://chatgpt.com/oauth/jwks.json"
    key = RSAKey.generate_key(2048, parameters={"kid": "synthetic"})

    original_get = BoundedMetadataClient.get

    async def fetch(self: BoundedMetadataClient, url: str) -> httpx2.Response:
        if self is flow.metadata:
            return await original_get(self, url)
        assert url in {client_id, jwks}
        if url == jwks:
            return httpx2.Response(200, json={"keys": [key.as_dict(private=False)]})
        return httpx2.Response(
            200,
            json={
                "client_id": client_id,
                "redirect_uris": ["https://chatgpt.com/connector/oauth/test_123"]
                if case == "mixed"
                else [callback + ("x" if case == "callback" else "")],
                "token_endpoint_auth_method": "none"
                if case == "unsigned"
                else "private_key_jwt",
                "jwks_uri": "https://other.example.test/keys"
                if case == "keys"
                else jwks,
            },
        )

    flow.monkeypatch.setattr(BoundedMetadataClient, "get", fetch)
    flow.monkeypatch.setitem(globals(), "_CALLBACK", callback)

    def signed() -> dict[str, str]:
        now = int(time.time()) - (600 if case == "expired" else 0)
        token = jwt.encode(
            {
                "alg": "RS256",
                "kid": "unknown" if case == "bad-kid" else "synthetic",
            },
            {
                "iss": client_id,
                "sub": client_id,
                "jti": secrets.token_urlsafe(16),
                "iat": now,
                "exp": now + 60,
                "aud": "https://other.example.test/token"
                if case == "bad-audience"
                else str(browser.base_url).rstrip("/") + "/token",
            },
            RSAKey.generate_key(2048) if case == "wrong-key" else key,
        )
        return {
            "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            "client_assertion": token,
        }

    return client_id, signed


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "callback-specific",
        "refresh-replay",
        "refresh-unsigned",
        "missing",
        "wrong-key",
        "bad-audience",
        "expired",
        "bad-kid",
        "callback",
        "mixed",
        "keys",
        "unsigned",
    ],
)
async def test_chatgpt_proof_before_receipt(flow: _Flow, case: str) -> None:
    async with _pair_browser(flow) as (proxy, browser):
        client_id, signed = synthetic_chatgpt(flow, browser, case)
        assert await proxy.get_client(client_id + "?other") is None
        if case in {"callback", "mixed", "keys", "unsigned"}:
            assert await proxy.get_client(client_id) is None
            return
        attempt = secrets.token_urlsafe(32)
        proof = proxy.begin_pairing(attempt=attempt, origin=_WIZARD)
        assert (
            await browser.post(
                _PAIR, headers={"origin": _WIZARD}, data={"proof": proof}
            )
        ).status_code == 204
        location, fields = await _consent(flow, browser, client_id)
        code = await _complete_callback(
            flow, browser, location, fields, check_replay=False
        )
        assert proxy.take_review_connection(attempt) is None

        assertion = {} if case == "missing" else signed()
        common = {"client_id": client_id, "resource": flow.deployment.resource_url}
        response = await browser.post(
            "/token",
            data={
                **common,
                **assertion,
                "grant_type": "authorization_code",
                "redirect_uri": _CALLBACK,
                "code": code,
                "code_verifier": _VERIFIER,
            },
        )
        if case not in {"valid", "callback-specific"} and not case.startswith(
            "refresh-"
        ):
            assert response.status_code in {400, 401}
            assert proxy.take_review_connection(attempt) is None
            return
        assert response.status_code == 200, response.text
        access = response.json()["access_token"]
        identity = await proxy.load_access_token(access)
        assert identity and identity.claims
        assert identity.claims["moneybin_verified_host"] == "chatgpt"
        connection = await _connection(proxy, access)
        assert proxy.take_review_connection(attempt) == connection
        assert await flow.state.get_grant(connection) is None
        await _approve(flow, connection)
        refresh = {
            **common,
            "grant_type": "refresh_token",
            "refresh_token": response.json()["refresh_token"],
        }
        if case == "refresh-replay":
            assert (
                await browser.post("/token", data={**refresh, **assertion})
            ).status_code in {400, 401}
        elif case == "refresh-unsigned":
            assert (await browser.post("/token", data=refresh)).status_code in {
                400,
                401,
            }
        else:
            assert (
                await browser.post("/token", data={**refresh, **signed()})
            ).status_code == 200


async def _registered_pairing_client(flow: _Flow) -> str:
    """Keep all five anonymous requests available for pairing and exchange."""
    async with _pair_browser(flow) as (_, registration):
        return await _register(registration)


@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "lost-cookie",
        "cancel",
        "parallel",
        "foreign-browser",
        "expired",
        "replay",
        "wrong-proof",
    ],
)
async def test_automatic_browser_handoff(flow: _Flow, case: str) -> None:
    from moneybin.services.remote_access.control import LocalControlError

    client_id = (
        await _registered_pairing_client(flow) if case == "foreign-browser" else None
    )
    async with _pair_browser(flow) as (proxy, browser):
        attempt = secrets.token_urlsafe(32)
        proof = proxy.begin_pairing(attempt=attempt, origin=_WIZARD)
        assert proof != attempt and proxy.take_review_connection(attempt) is None
        with pytest.raises(LocalControlError):
            proxy.begin_pairing(attempt=secrets.token_urlsafe(32), origin=_WIZARD)

        async def pair(value: str) -> httpx2.Response:
            return await browser.post(
                _PAIR, headers={"origin": _WIZARD}, data={"proof": value}
            )

        if case == "expired":
            with time_machine.travel(datetime.now(UTC) + timedelta(seconds=61)):
                assert (await pair(proof)).status_code == 400
            assert (await pair(proof)).status_code == 400
            return
        if case == "wrong-proof":
            assert (await pair(secrets.token_urlsafe(32))).status_code == 400
        response = await pair(proof)
        assert response.status_code == 204 and not response.content
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["referrer-policy"] == "no-referrer"
        assert "access-control-allow-origin" not in response.headers
        cookie = response.headers["set-cookie"]
        assert (
            cookie.startswith("__Host-")
            and proof not in cookie
            and attempt not in cookie
        )
        assert all(
            x in cookie
            for x in ("Secure", "HttpOnly", "Path=/", "SameSite=lax", "Max-Age=")
        )
        assert "Domain" not in cookie
        if case in {"replay", "wrong-proof"}:
            assert (await pair(proof)).status_code == 400
            return
        if client_id is None:
            client_id = await _register(browser)
        if case == "foreign-browser":
            browser.cookies.clear()
        location, fields = await _consent(flow, browser, client_id)
        if case == "parallel":
            await _consent(flow, browser, client_id)
            with pytest.raises(LocalControlError):
                proxy.take_review_connection(attempt)
            return
        if case == "lost-cookie":
            browser.cookies.delete(cookie.split("=")[0])
        if case == "cancel":
            proxy.cancel_pairing(attempt=attempt)
        code = await _complete_callback(
            flow, browser, location, fields, check_replay=case == "foreign-browser"
        )
        if case == "foreign-browser":
            assert proxy.take_review_connection(attempt) is None
        result = await _exchange(flow, browser, client_id, code)
        assert result.status_code == 200
        connection = await _connection(proxy, result.json()["access_token"])
        assert await flow.state.get_grant(connection) is None
        if case == "foreign-browser":
            assert proxy.take_review_connection(attempt) is None
            return
        if case != "ok":
            with pytest.raises(LocalControlError):
                proxy.take_review_connection(attempt)
            return
        assert (await pair(proof)).status_code == 429
        assert proxy.take_review_connection(attempt) == connection
        assert await flow.state.get_grant(connection) is None
        with pytest.raises(LocalControlError):
            proxy.take_review_connection(attempt)


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "null",
        "wrong-port",
        "foreign-host",
        "duplicate-origin",
        "duplicate-field",
        "query",
        "get",
        "json",
        "options",
        "encoded-path",
    ],
)
async def test_handoff_rejects_untrusted_requests(flow: _Flow, case: str) -> None:
    async with _pair_browser(flow) as (proxy, browser):
        attempt = secrets.token_urlsafe(32)
        proof = proxy.begin_pairing(attempt=attempt, origin=_WIZARD)
        headers = [
            (
                "content-type",
                "application/json"
                if case == "json"
                else "application/x-www-form-urlencoded",
            )
        ]
        if case != "missing":
            headers.append((
                "origin",
                {"null": "null", "wrong-port": "http://127.0.0.1:58114"}.get(
                    case, _WIZARD
                ),
            ))
        if case == "duplicate-origin":
            headers.append(("origin", _WIZARD))
        if case == "foreign-host":
            headers.append(("host", "other.example.test"))
        url = {
            "query": _PAIR + "?x=1",
            "encoded-path": "/setup/%70air",
        }.get(case, _PAIR)
        body = "proof=" + proof
        response = await browser.request(
            case.upper() if case in {"get", "options"} else "POST",
            url,
            headers=headers,
            content=body + ("&" + body if case == "duplicate-field" else ""),
        )
        assert response.status_code == 400 and "set-cookie" not in response.headers
        assert "access-control-allow-origin" not in response.headers
        assert proof not in response.text and attempt not in response.text
        assert proxy.take_review_connection(attempt) is None


@pytest.mark.parametrize(
    "case",
    ["copied-link", "missing-on-submit", "decline", "duplicate-cookie", "new-attempt"],
)
async def test_pairing_cannot_move_between_browsers_or_attempts(
    flow: _Flow, case: str
) -> None:
    from moneybin.services.remote_access.control import LocalControlError

    client_id = (
        await _registered_pairing_client(flow) if case == "new-attempt" else None
    )
    async with _pair_browser(flow) as (proxy, browser):
        attempt = secrets.token_urlsafe(32)
        proof = proxy.begin_pairing(attempt=attempt, origin=_WIZARD)
        paired = await browser.post(
            _PAIR, headers={"origin": _WIZARD}, data={"proof": proof}
        )
        assert paired.status_code == 204
        if client_id is None:
            client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        if case == "new-attempt":
            proxy.cancel_pairing(attempt=attempt)
            fresh = secrets.token_urlsafe(32)
            new_proof = proxy.begin_pairing(attempt=fresh, origin=_WIZARD)
            assert (
                await browser.post(
                    _PAIR, headers={"origin": _WIZARD}, data={"proof": new_proof}
                )
            ).status_code == 204
            page = await browser.get(location)
            assert page.status_code == 200
            submitted = _Form(page.text).fields
            assert submitted["txn_id"] == fields["txn_id"]
            assert proxy.take_review_connection(fresh) is None
            code = await _complete_callback(
                flow,
                browser,
                location,
                {**submitted, "action": "approve"},
                check_replay=False,
            )
            result = await _exchange(flow, browser, client_id, code)
            assert result.status_code == 200
            connection = await _connection(proxy, result.json()["access_token"])
            assert await flow.state.get_grant(connection) is None
            assert proxy.take_review_connection(fresh) is None
        elif case == "decline":
            await browser.post(location, data={**fields, "action": "deny"})
        elif case == "duplicate-cookie":
            value = paired.headers["set-cookie"].split(";")[0]
            await browser.get(location, headers={"cookie": f"{value}; {value}"})
        else:
            browser.cookies.delete(paired.headers["set-cookie"].split("=")[0])
            if case == "copied-link":
                await browser.get(location)
            else:
                await browser.post(location, data=fields)
        with pytest.raises(LocalControlError):
            proxy.take_review_connection(attempt)
