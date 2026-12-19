"""Private Pocket provisioning against a synthetic Unix HTTP backend."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.supervisor import ProfileOwnership

OWNER = "11111111-1111-4111-8111-111111111111"
CLIENT = "22222222-2222-4222-8222-222222222222"
SECRET_ID = "33333333-3333-4333-8333-333333333333"  # noqa: S105  # Synthetic identifier.
ISSUER = "https://id-synthetic.example.test:8443"
CALLBACK = "https://mcp-synthetic.example.test/auth/callback"
KEY = "synthetic-private-api-key"
VALUE = "synthetic-client-secret-value"


@dataclass
class Backend:
    """Synthetic Pocket routes reached through a real Unix HTTP connection."""

    bootstrap: ProfileBootstrap
    ownership: ProfileOwnership
    users: dict[str, dict[str, Any]] = field(default_factory=dict)
    clients: dict[str, dict[str, Any]] = field(default_factory=dict)
    secrets: list[dict[str, Any]] = field(default_factory=list)
    requests: list[tuple[str, str, dict[str, str], Any]] = field(default_factory=list)
    overrides: dict[tuple[str, str], tuple[int, Any]] = field(default_factory=dict)
    delay: float = 0

    def respond(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        if (method, path) in self.overrides:
            return self.overrides[method, path]
        if path == "/api/signup/setup":
            return 404, {"error": "Not found", "code": "setup_not_available"}
        if path == "/api/users" and method == "POST":
            self.users[body["id"]] = body
            return 201, body
        if path.endswith("/webauthn-credentials"):
            return 200, [{"id": SECRET_ID, "credentialID": "synthetic-credential"}]
        if path.endswith("/one-time-access-token"):
            return 201, {"token": "synthetic-one-time-token"}
        if path.startswith("/api/users/"):
            return (
                (200, self.users[OWNER])
                if OWNER in self.users
                else (404, {"code": "user_not_found", "error": "User not found"})
            )
        if path == "/api/oidc/clients" and method == "POST":
            self.clients[body["id"]] = {**body, "clientType": "standard"}
            return 201, {
                **self.clients[body["id"]],
                "createdSecret": {**_secret(), "secret": VALUE},
            }
        if path.endswith("/secrets"):
            if method == "GET":
                return 200, self.secrets
            self.secrets.append(_secret())
            return 201, {**_secret(), "secret": VALUE}
        if "/secrets/" in path and method == "DELETE":
            self.secrets.clear()
            return 204, None
        return (
            (200, self.clients[CLIENT])
            if CLIENT in self.clients
            else (404, {"code": "not_found", "error": "Client not found"})
        )

    async def handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("ascii")
            first, *lines = head.split("\r\n")
            method, path, _ = first.split(" ")
            headers = dict(line.lower().split(": ", 1) for line in lines if line)
            raw = await reader.readexactly(int(headers.get("content-length", "0")))
            body = json.loads(raw) if raw else None
            self.requests.append((method, path, headers, body))
            await asyncio.sleep(self.delay)
            status, result = self.respond(method, path, body)
            payload = json.dumps(result).encode() if result is not None else b""
            writer.write(
                f"HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode()
                + payload
            )
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()


def _secret() -> dict[str, Any]:
    return {
        "id": SECRET_ID,
        "prefix": "synt",
        "createdAt": "2026-11-11T00:00:00Z",
        "expiresAt": None,
        "isActive": True,
    }


def _owner() -> dict[str, Any]:
    return {
        "id": OWNER,
        "username": "synthetic-owner",
        "firstName": "Synthetic",
        "lastName": "",
        "displayName": "Synthetic owner",
        "email": None,
        "isAdmin": True,
        "disabled": False,
    }


def _client() -> dict[str, Any]:
    return {
        "id": CLIENT,
        "name": "MoneyBin",
        "callbackURLs": [CALLBACK],
        "logoutCallbackURLs": [],
        "backchannelLogoutURL": "",
        "isPublic": False,
        "pkceEnabled": True,
        "skipConsent": False,
        "requiresReauthentication": True,
        "requiresPushedAuthorizationRequests": False,
        "clientType": "standard",
        "credentials": {"federatedIdentities": [], "secrets": []},
    }


@pytest.fixture
async def backend() -> AsyncIterator[Backend]:
    with tempfile.TemporaryDirectory(prefix="mb-pocket-", dir="/private/tmp") as root:
        bootstrap = ProfileBootstrap(
            profile_id="synthetic",
            resource_url="https://mcp-synthetic.example.test/mcp",
            identity_issuer=ISSUER,
            state_dir=Path(root) / "profile",
        )
        with ProfileOwnership(bootstrap.state_dir) as ownership:
            instance = Backend(bootstrap, ownership)
            path = bootstrap.state_dir / "pocket.sock"
            server = await asyncio.start_unix_server(instance.handle, str(path))
            path.chmod(0o600)
            try:
                yield instance
            finally:
                server.close()
                await server.wait_closed()


def _provisioner(backend: Backend, **limits: Any) -> Any:
    from moneybin.services.remote_access.pocket import PocketProvisioner

    return PocketProvisioner(
        bootstrap=backend.bootstrap,
        ownership=backend.ownership,
        api_key=SecretStr(KEY),
        config=RemoteMCPConfig(**limits),
    )


def _spec() -> Any:
    from moneybin.services.remote_access.pocket import PocketOwnerSpec

    return PocketOwnerSpec(
        owner_id=OWNER,
        username="synthetic-owner",
        first_name="Synthetic",
        display_name="Synthetic owner",
    )


async def test_owner_created_exactly_and_setup_proven_closed(
    backend: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://invalid.example.test:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://invalid.example.test:1")
    async with _provisioner(backend) as client:
        result = await client.ensure_owner(_spec())
        assert result.owner_id == OWNER
        assert result.setup_closed is True
        assert await client.ensure_owner(_spec()) == result
    assert [(m, p) for m, p, _, _ in backend.requests] == [
        ("GET", f"/api/users/{OWNER}"),
        ("POST", "/api/users"),
        ("GET", f"/api/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
        ("GET", f"/api/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
    ]
    assert backend.users[OWNER] == _owner()
    assert all(
        h["host"] == "id-synthetic.example.test:8443" and h["x-api-key"] == KEY
        for _, _, h, _ in backend.requests
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", CLIENT),
        ("username", "other"),
        ("isAdmin", False),
        ("disabled", True),
        ("displayName", "other"),
    ],
)
async def test_owner_mismatch_refuses_without_mutation(
    backend: Backend, field: str, value: Any
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.users[OWNER] = {**_owner(), field: value}
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_owner(_spec())
    assert [m for m, _, _, _ in backend.requests] == ["GET"]


@pytest.mark.parametrize(
    ("status", "body"), [(204, None), (404, {"code": "not_found"})]
)
async def test_setup_closure_requires_specific_pocket_refusal(
    backend: Backend, status: int, body: Any
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.users[OWNER] = _owner()
    backend.overrides["GET", "/api/signup/setup"] = status, body
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_owner(_spec())


async def test_enrollment_secrets_and_credential_existence_are_separate(
    backend: Backend,
) -> None:
    backend.users[OWNER] = _owner()
    async with _provisioner(backend) as client:
        token = await client.mint_enrollment_token(_spec())
        assert isinstance(token, SecretStr)
        assert token.get_secret_value() == "synthetic-one-time-token"
        assert "synthetic-one-time-token" not in repr(token)
        assert await client.verify_owner_credentials(_spec()) == 1
    assert next(
        body
        for _, p, _, body in backend.requests
        if p.endswith("/one-time-access-token")
    ) == {"ttl": "5m"}


async def test_no_credentials_refuses_enrollment_completion(backend: Backend) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.users[OWNER] = _owner()
    backend.overrides["GET", f"/api/users/{OWNER}/webauthn-credentials"] = 200, []
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.verify_owner_credentials(_spec())


async def test_verify_only_owner_and_client_never_create(backend: Backend) -> None:
    backend.users[OWNER] = _owner()
    backend.clients[CLIENT] = _client()
    async with _provisioner(backend) as client:
        owner = await client.verify_owner(_spec())
        application = await client.verify_oidc_client(CLIENT, callback_url=CALLBACK)
    assert owner.owner_id == OWNER
    assert application.client_id == CLIENT
    assert application.created_now is False
    assert application.created_secret is None
    assert [(m, p) for m, p, _, _ in backend.requests] == [
        ("GET", f"/api/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
        ("GET", f"/api/oidc/clients/{CLIENT}"),
    ]


@pytest.mark.parametrize("missing", ["owner", "client"])
async def test_verify_only_missing_identity_never_creates(
    backend: Backend, missing: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            if missing == "owner":
                await client.verify_owner(_spec())
            else:
                await client.verify_oidc_client(CLIENT, callback_url=CALLBACK)
    assert len(backend.requests) == 1
    assert backend.requests[0][0] == "GET"


async def test_client_creation_and_existing_receipt_never_reveal_secret(
    backend: Backend,
) -> None:
    async with _provisioner(backend) as client:
        created = await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
        assert created.client_id == CLIENT
        assert created.created_secret.secret.get_secret_value() == VALUE
        assert VALUE not in repr(created)
        assert VALUE not in created.model_dump_json()
        existing = await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
        assert existing.created_secret is None
        assert created.created_now is True
        assert existing.created_now is False
    assert (
        len([
            m
            for m, p, _, _ in backend.requests
            if m == "POST" and p == "/api/oidc/clients"
        ])
        == 1
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("callbackURLs", ["https://other.example.test/auth/callback"]),
        ("isPublic", True),
        ("pkceEnabled", False),
        ("skipConsent", True),
        ("clientType", "cimd"),
    ],
)
async def test_existing_client_policy_mismatch_refuses(
    backend: Backend, field: str, value: Any
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.clients[CLIENT] = {**_client(), field: value}
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    assert [m for m, _, _, _ in backend.requests] == ["GET"]


async def test_secret_lifecycle_requires_explicit_managed_identifier(
    backend: Backend,
) -> None:
    backend.clients[CLIENT] = _client()
    async with _provisioner(backend) as client:
        assert await client.list_client_secrets(CLIENT) == ()
        secret = await client.create_client_secret(CLIENT)
        assert secret.secret_id == SECRET_ID
        assert secret.secret.get_secret_value() == VALUE
        listed = await client.list_client_secrets(CLIENT)
        assert [item.secret_id for item in listed] == [SECRET_ID]
        assert VALUE not in repr(listed)
        await client.delete_client_secret(CLIENT, managed_secret_id=SECRET_ID)
        assert await client.list_client_secrets(CLIENT) == ()


@pytest.mark.parametrize(
    ("status", "body", "limit"),
    [
        (302, {"secret": VALUE}, 262144),
        (500, {"private": VALUE}, 262144),
        (200, {"private": VALUE * 100}, 128),
    ],
)
async def test_provider_failures_are_bounded_content_free(
    backend: Backend, status: int, body: Any, limit: int
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["GET", f"/api/users/{OWNER}"] = status, body
    async with _provisioner(backend, max_metadata_bytes=limit) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.ensure_owner(_spec())
    assert VALUE not in str(caught.value)
    assert caught.value.__suppress_context__
    assert len(backend.requests) == 1


async def test_total_deadline_stops_slow_private_backend(backend: Backend) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.delay = 0.1
    async with _provisioner(backend, metadata_timeout_seconds=0.02) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_owner(_spec())
    assert len(backend.requests) == 1


async def test_changed_socket_permission_refuses_before_request(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    async with _provisioner(backend) as client:
        (backend.bootstrap.state_dir / "pocket.sock").chmod(0o666)
        with pytest.raises(PocketProvisioningError):
            await client.ensure_owner(_spec())
    assert not backend.requests


@pytest.mark.parametrize(
    "owner_id", ["00000000-0000-0000-0000-000000000000", "not-a-uuid", "../users"]
)
def test_owner_identity_rejects_reserved_and_noncanonical_ids(owner_id: str) -> None:
    from pydantic import ValidationError

    from moneybin.services.remote_access.pocket import PocketOwnerSpec

    with pytest.raises(ValidationError):
        PocketOwnerSpec(owner_id=owner_id, username="synthetic-owner")


async def test_wrong_callback_refuses_before_any_private_request(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_oidc_client(
                CLIENT, callback_url="https://foreign.example.test/auth/callback"
            )
    assert not backend.requests


async def test_replaced_socket_refuses_without_adopting_new_inode(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    async with _provisioner(backend) as client:
        path = backend.bootstrap.state_dir / "pocket.sock"
        path.unlink()
        replacement = await asyncio.start_unix_server(backend.handle, str(path))
        path.chmod(0o600)
        try:
            with pytest.raises(PocketProvisioningError):
                await client.ensure_owner(_spec())
        finally:
            replacement.close()
            await replacement.wait_closed()
            path.unlink()
    assert not backend.requests


async def test_wrong_profile_refuses_constructor(backend: Backend) -> None:
    from moneybin.services.remote_access.pocket import (
        PocketProvisioner,
        PocketProvisioningError,
    )

    wrong = backend.bootstrap.model_copy(
        update={"state_dir": backend.bootstrap.state_dir / "other"}
    )
    with pytest.raises(PocketProvisioningError):
        PocketProvisioner(
            bootstrap=wrong,
            ownership=backend.ownership,
            api_key=SecretStr(KEY),
            config=RemoteMCPConfig(),
        )
    assert not backend.requests


async def test_explicit_caller_remote_store_persists_returned_secret(
    backend: Backend,
) -> None:
    from moneybin.secrets import REMOTE_MCP_OIDC_CLIENT_SECRET
    from tests.moneybin.test_mcp.remote.test_state import MemorySecrets

    store = MemorySecrets("synthetic")
    async with _provisioner(backend) as client:
        receipt = await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
        assert receipt.created_secret is not None
        from moneybin.services.remote_access.credentials import (
            RemoteOIDCCredential,
            load_remote_oidc_credential,
            save_remote_oidc_credential,
        )

        save_remote_oidc_credential(
            store,
            profile="synthetic",
            credential=RemoteOIDCCredential(
                client_id=CLIENT,
                secret_id=receipt.created_secret.secret_id,
                secret=receipt.created_secret.secret,
            ),
        )
    stored = load_remote_oidc_credential(
        store,
        profile="synthetic",
        expected_client_id=CLIENT,
    )
    assert stored.secret.get_secret_value() == VALUE
    assert stored.secret_id == receipt.created_secret.secret_id

    assert list(store.values) == [REMOTE_MCP_OIDC_CLIENT_SECRET]


async def test_duplicate_secret_ids_refuse_ambiguous_provider_state(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.secrets = [_secret(), _secret()]
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.list_client_secrets(CLIENT)


async def test_secret_body_malformed_response_is_sanitized(backend: Backend) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["POST", f"/api/oidc/clients/{CLIENT}/secrets"] = (
        201,
        {"secret": VALUE, "isActive": True},
    )
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.create_client_secret(CLIENT)
    assert VALUE not in str(caught.value)
    assert caught.value.__suppress_context__


async def test_existing_client_never_deletes_or_replaces_lost_secret(
    backend: Backend,
) -> None:
    backend.clients[CLIENT] = _client()
    backend.secrets = [_secret()]
    async with _provisioner(backend) as client:
        receipt = await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
        assert receipt.created_secret is None
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/oidc/clients/{CLIENT}")
    ]
    assert backend.secrets == [_secret()]


async def test_closed_client_refuses_reuse(backend: Backend) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    client = _provisioner(backend)
    await client.aclose()
    await client.aclose()
    with pytest.raises(PocketProvisioningError):
        await client.ensure_owner(_spec())
    assert not backend.requests


@pytest.mark.parametrize("identifier", [123, None, "not-a-uuid"])
async def test_malformed_secret_identifier_is_content_free(
    backend: Backend, identifier: Any
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["POST", f"/api/oidc/clients/{CLIENT}/secrets"] = (
        201,
        {**_secret(), "id": identifier, "secret": VALUE},
    )
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.create_client_secret(CLIENT)
    assert VALUE not in str(caught.value)


async def test_existing_client_requiring_par_refuses_ordinary_oauth_flow(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.clients[CLIENT] = {
        **_client(),
        "requiresPushedAuthorizationRequests": True,
    }
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/oidc/clients/{CLIENT}")
    ]


async def test_client_creation_explicitly_disables_par_requirement(
    backend: Backend,
) -> None:
    async with _provisioner(backend) as client:
        await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    created = next(
        body
        for method, path, _, body in backend.requests
        if method == "POST" and path == "/api/oidc/clients"
    )
    assert created.get("requiresPushedAuthorizationRequests") is False
