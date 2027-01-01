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
from tests.moneybin.test_mcp.remote import SOCKET_ROOT

OWNER = "11111111-1111-4111-8111-111111111111"
CLIENT = "22222222-2222-4222-8222-222222222222"
SECRET_ID = "33333333-3333-4333-8333-333333333333"  # noqa: S105  # Synthetic identifier.
ISSUER = "https://id-synthetic.example.test:8443"
CALLBACK = "https://mcp-synthetic.example.test/auth/callback"
KEY = "synthetic-private-api-key"
VALUE = "synthetic-client-secret-value"


def problem(code: str, *, status: int = 404) -> dict[str, Any]:
    """Match the tagged v3 ProblemDto without depending on its English messages."""
    return {
        "title": "Synthetic problem",
        "status": status,
        "detail": "Synthetic provider detail",
        "code": code,
        "request_id": "synthetic-request-id",
    }


def application_configuration(*, public: bool = False) -> list[dict[str, Any]]:
    """Use the tagged row DTO, including empty default type annotations."""
    if public:
        return [{"key": "uiConfigDisabled", "type": "boolean", "value": "true"}]
    return [
        {"key": "appName", "type": "", "value": "MoneyBin"},
        {"key": "appearance", "type": "", "value": '{"primary":"#2E7D74"}'},
        {
            "key": "assetEnvFiles",
            "type": "",
            "value": json.dumps({
                "LOGO_LIGHT_PATH": "moneybin-logo-on-light.svg",
                "LOGO_DARK_PATH": "moneybin-logo-on-dark.svg",
                "FAVICON_PATH": "moneybin-favicon.svg",
            }),
        },
        {"key": "webauthnUserVerification", "type": "", "value": "required"},
        {"key": "allowUserSignups", "type": "", "value": "disabled"},
    ]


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
    content_types: dict[tuple[str, str], str] = field(default_factory=dict)
    raw_responses: dict[tuple[str, str], tuple[int, bytes]] = field(
        default_factory=dict
    )
    delay: float = 0

    def respond(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        if (method, path) in self.overrides:
            return self.overrides[method, path]
        if path == "/api/admin/application-configuration" and method == "GET":
            return 200, application_configuration()
        if path == "/api/application-configuration" and method == "GET":
            return 200, application_configuration(public=True)
        if path == "/api/signup/setup":
            return 404, problem("setup_not_available")
        if path == "/api/admin/users" and method == "POST":
            self.users[body["id"]] = body
            return 201, body
        if path == f"/api/admin/users/{OWNER}/webauthn-credentials":
            return 200, [{"id": SECRET_ID, "credentialID": "synthetic-credential"}]
        if path == f"/api/admin/users/{OWNER}/one-time-access-token":
            return 201, {"token": "synthetic-one-time-token"}
        if path == f"/api/admin/users/{OWNER}":
            return (
                (200, self.users[OWNER])
                if OWNER in self.users
                else (404, problem("user_not_found"))
            )
        if path == "/api/admin/clients" and method == "POST":
            self.clients[body["id"]] = {**body, "clientType": "standard"}
            return 201, {
                **self.clients[body["id"]],
                "createdSecret": {**_secret(), "secret": VALUE},
            }
        if path == f"/api/admin/clients/{CLIENT}/secrets":
            if method == "GET":
                return 200, self.secrets
            self.secrets.append(_secret())
            return 201, {**_secret(), "secret": VALUE}
        if (
            path == f"/api/admin/clients/{CLIENT}/secrets/{SECRET_ID}"
            and method == "DELETE"
        ):
            self.secrets.clear()
            return 204, None
        if path == f"/api/admin/clients/{CLIENT}":
            return (
                (200, self.clients[CLIENT])
                if CLIENT in self.clients
                else (404, problem("not_found"))
            )
        return 404, problem("route_not_found")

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
            if (method, path) in self.raw_responses:
                status, payload = self.raw_responses[method, path]
            else:
                status, result = self.respond(method, path, body)
                payload = json.dumps(result).encode() if result is not None else b""
            media = self.content_types.get(
                (method, path),
                "application/problem+json" if status >= 400 else "application/json",
            )
            writer.write(
                f"HTTP/1.1 {status} Response\r\nContent-Type: {media}\r\n"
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
        "disabled": False,
        "deviceCodeEnabled": False,
        "clientType": "standard",
        "credentials": {"federatedIdentities": [], "secrets": []},
    }


@pytest.fixture
async def backend() -> AsyncIterator[Backend]:
    with tempfile.TemporaryDirectory(prefix="mb-pocket-", dir=SOCKET_ROOT) as root:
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
        ("GET", f"/api/admin/users/{OWNER}"),
        ("POST", "/api/admin/users"),
        ("GET", f"/api/admin/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
        ("GET", f"/api/admin/users/{OWNER}"),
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
    backend.overrides["GET", f"/api/admin/users/{OWNER}/webauthn-credentials"] = 200, []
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
        ("GET", f"/api/admin/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
        ("GET", f"/api/admin/clients/{CLIENT}"),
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
            if m == "POST" and p == "/api/admin/clients"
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

    backend.overrides["GET", f"/api/admin/users/{OWNER}"] = status, body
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

    backend.overrides["POST", f"/api/admin/clients/{CLIENT}/secrets"] = (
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
        ("GET", f"/api/admin/clients/{CLIENT}")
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

    backend.overrides["POST", f"/api/admin/clients/{CLIENT}/secrets"] = (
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
        ("GET", f"/api/admin/clients/{CLIENT}")
    ]


async def test_client_creation_explicitly_disables_par_requirement(
    backend: Backend,
) -> None:
    async with _provisioner(backend) as client:
        await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    created = next(
        body
        for method, path, _, body in backend.requests
        if method == "POST" and path == "/api/admin/clients"
    )
    assert created.get("requiresPushedAuthorizationRequests") is False


async def test_v3_client_creation_sends_exact_disabled_device_policy(
    backend: Backend,
) -> None:
    async with _provisioner(backend) as client:
        await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    created = next(
        body
        for method, path, _, body in backend.requests
        if method == "POST" and path == "/api/admin/clients"
    )
    assert created == {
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
        "disabled": False,
        "deviceCodeEnabled": False,
    }


@pytest.mark.parametrize("field", ["disabled", "deviceCodeEnabled"])
@pytest.mark.parametrize(
    "drift", ["missing", "enabled", "null", "zero", "one", "string"]
)
@pytest.mark.parametrize("operation", ["create", "ensure", "verify"])
async def test_v3_policy_drift_refuses_before_receipt_or_secret_operation(
    backend: Backend, field: str, drift: str, operation: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    payload = _client()
    if drift == "missing":
        payload.pop(field)
    else:
        payload[field] = {
            "enabled": True,
            "null": None,
            "zero": 0,
            "one": 1,
            "string": "false",
        }[drift]
    if operation == "create":
        backend.overrides["POST", "/api/admin/clients"] = (
            201,
            {**payload, "createdSecret": {**_secret(), "secret": VALUE}},
        )
    else:
        backend.clients[CLIENT] = payload
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            if operation == "verify":
                await client.verify_oidc_client(CLIENT, callback_url=CALLBACK)
            else:
                await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    assert VALUE not in str(caught.value)
    assert [method for method, _, _, _ in backend.requests] == (
        ["GET", "POST"] if operation == "create" else ["GET"]
    )
    assert all(not path.endswith("/secrets") for _, path, _, _ in backend.requests)


@pytest.mark.parametrize("endpoint", ["owner", "client", "setup"])
@pytest.mark.parametrize(
    "drift",
    [
        "legacy_body",
        "wrong_code",
        "body_status",
        "string_status",
        "missing_title",
        "missing_detail",
        "missing_request_id",
        "title_type",
        "detail_type",
        "request_id_type",
        "media_json",
        "media_html",
        "spa_body",
    ],
)
async def test_v3_unrecognized_404_never_authorizes_creation_or_closed_setup(
    backend: Backend, endpoint: str, drift: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    path, code = {
        "owner": (f"/api/admin/users/{OWNER}", "user_not_found"),
        "client": (f"/api/admin/clients/{CLIENT}", "not_found"),
        "setup": ("/api/signup/setup", "setup_not_available"),
    }[endpoint]
    payload: Any = problem(code)
    if drift == "legacy_body":
        payload = {"code": code, "error": VALUE}
    elif drift == "wrong_code":
        payload["code"] = "proxy_not_found"
    elif drift == "body_status":
        payload["status"] = 403
    elif drift == "string_status":
        payload["status"] = "404"
    elif drift.startswith("missing_"):
        payload.pop(drift.removeprefix("missing_"))
    elif drift.endswith("_type"):
        payload[drift.removesuffix("_type")] = 123
    elif drift == "media_json":
        backend.content_types["GET", path] = "application/json"
    elif drift == "media_html":
        backend.content_types["GET", path] = "text/html"
    else:
        payload = "<html>synthetic provider SPA</html>"
        backend.content_types["GET", path] = "text/html"
    backend.overrides["GET", path] = 404, payload
    if endpoint == "setup":
        backend.users[OWNER] = _owner()
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            if endpoint == "client":
                await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
            else:
                await client.ensure_owner(_spec())
    assert VALUE not in str(caught.value)
    assert all(method == "GET" for method, _, _, _ in backend.requests)


async def test_v3_problem_optional_fields_and_media_parameters_allow_exact_missing(
    backend: Backend,
) -> None:
    path = f"/api/admin/users/{OWNER}"
    original = backend.respond

    def with_optional_fields(method: str, path: str, body: Any) -> tuple[int, Any]:
        status, payload = original(method, path, body)
        if status == 404:
            payload = {**payload, "errors": [], "details": {"synthetic": "detail"}}
        return status, payload

    backend.respond = with_optional_fields
    backend.content_types["GET", path] = "application/problem+json; charset=utf-8"
    async with _provisioner(backend) as client:
        receipt = await client.ensure_owner(_spec())
    assert receipt.owner_id == OWNER
    assert [method for method, route, _, _ in backend.requests if route == path] == [
        "GET",
        "GET",
    ]


async def test_v3_duplicate_client_conflict_never_returns_receipt_or_retries(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["POST", "/api/admin/clients"] = (
        409,
        {**problem("client_id_already_exists", status=409), "detail": VALUE},
    )
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.ensure_oidc_client(CLIENT, callback_url=CALLBACK)
    assert VALUE not in str(caught.value)
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/admin/clients/{CLIENT}"),
        ("POST", "/api/admin/clients"),
    ]


@pytest.mark.parametrize("field", ["code", "status"])
async def test_duplicate_404_members_never_authorize_owner_creation(
    backend: Backend, field: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    payload = json.dumps({**problem("user_not_found"), "detail": VALUE})
    key_value = '"code": "user_not_found"' if field == "code" else '"status": 404'
    conflicting = (
        '"code": "proxy_not_found", ' if field == "code" else '"status": 403, '
    )
    payload = payload.replace(key_value, conflicting + key_value)
    backend.raw_responses["GET", f"/api/admin/users/{OWNER}"] = 404, payload.encode()
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.ensure_owner(_spec())
    assert VALUE not in str(caught.value)
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/admin/users/{OWNER}"),
    ]
    assert backend.users == {}


@pytest.mark.parametrize("field", ["disabled", "deviceCodeEnabled"])
async def test_duplicate_policy_members_never_yield_verified_client(
    backend: Backend, field: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    payload = json.dumps({**_client(), "ignored": VALUE})
    payload = payload.replace(f'"{field}": false', f'"{field}": true, "{field}": false')
    backend.raw_responses["GET", f"/api/admin/clients/{CLIENT}"] = 200, payload.encode()
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.verify_oidc_client(CLIENT, callback_url=CALLBACK)
    assert VALUE not in str(caught.value)
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/admin/clients/{CLIENT}"),
    ]


@pytest.mark.parametrize(
    "malformed",
    [
        "utf16",
        "utf32",
        "invalid_utf8",
        "NaN",
        "Infinity",
        "-Infinity",
        "deep",
    ],
)
async def test_malformed_bounded_json_is_refused_without_response_disclosure(
    backend: Backend, malformed: str, caplog: pytest.LogCaptureFixture
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    document = json.dumps({**_owner(), "ignored": VALUE})
    if malformed in {"utf16", "utf32"}:
        payload = document.encode(malformed)
    elif malformed == "invalid_utf8":
        payload = document.replace(VALUE, "\xff").encode("latin-1")
    elif malformed == "deep":
        depth = 10000
        payload = (
            document[:-1] + ', "deep":' + "[" * depth + "0" + "]" * depth + "}"
        ).encode()
        assert len(payload) < 262144
    else:
        payload = (document[:-1] + f', "constant": {malformed}' + "}").encode()
    backend.raw_responses["GET", f"/api/admin/users/{OWNER}"] = 200, payload
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.verify_owner(_spec())
    assert VALUE not in str(caught.value)
    assert VALUE not in caplog.text
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", f"/api/admin/users/{OWNER}"),
    ]


async def test_effective_application_configuration_uses_two_private_gets(
    backend: Backend,
) -> None:
    for public, path in [
        (False, "/api/admin/application-configuration"),
        (True, "/api/application-configuration"),
    ]:
        rows = application_configuration(public=public)
        rows.extend([
            {
                "key": "unknown",
                "type": "",
                "value": "",
                "isPublic": False,
                "envOverride": False,
            },
            {"key": "unknownObject", "type": "", "value": "{}"},
        ])
        for row in rows:
            row.update({"isPublic": False, "envOverride": False})
        backend.overrides["GET", path] = 200, rows
    async with _provisioner(backend) as client:
        assert await client.verify_application_configuration() is None
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", "/api/admin/application-configuration"),
        ("GET", "/api/application-configuration"),
    ]
    assert all(
        headers["host"] == "id-synthetic.example.test:8443"
        and headers["x-api-key"] == KEY
        for _, _, headers, _ in backend.requests
    )


@pytest.mark.parametrize(
    "key",
    [
        "appName",
        "appearance",
        "assetEnvFiles",
        "webauthnUserVerification",
        "allowUserSignups",
        "uiConfigDisabled",
    ],
)
@pytest.mark.parametrize(
    "drift",
    [
        "missing",
        "wrong",
        "value_bool",
        "type_missing",
        "type_bool",
        "value_missing",
        "duplicate",
    ],
)
async def test_effective_application_policy_requires_exact_string_rows(
    backend: Backend, key: str, drift: str, caplog: pytest.LogCaptureFixture
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    public = key == "uiConfigDisabled"
    path = (
        "/api/application-configuration"
        if public
        else "/api/admin/application-configuration"
    )
    rows = application_configuration(public=public)
    row = next(item for item in rows if item["key"] == key)
    if drift == "missing":
        rows.remove(row)
    elif drift == "wrong":
        row["value"] = VALUE
    elif drift == "value_bool":
        row["value"] = True
    elif drift == "type_missing":
        row.pop("type")
    elif drift == "type_bool":
        row["type"] = True
    elif drift == "value_missing":
        row.pop("value")
    else:
        rows.append(dict(row))
    backend.overrides["GET", path] = 200, rows
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.verify_application_configuration()
    assert VALUE not in str(caught.value)
    assert VALUE not in caplog.text
    assert all(method == "GET" for method, _, _, _ in backend.requests)


@pytest.mark.parametrize("public", [False, True])
@pytest.mark.parametrize(
    "shape",
    [
        "object",
        "non_object",
        "unknown_duplicate",
        "unknown_value",
        "key_missing",
        "key_bool",
    ],
)
async def test_effective_application_configuration_rejects_ambiguous_row_shapes(
    backend: Backend, public: bool, shape: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    rows: Any = application_configuration(public=public)
    if shape == "object":
        rows = {"items": rows}
    elif shape == "non_object":
        rows.append("unknown")
    elif shape == "unknown_duplicate":
        rows.extend([{"key": "unknown", "type": "", "value": "x"}] * 2)
    elif shape == "unknown_value":
        rows.append({"key": "unknown", "type": "", "value": None})
    elif shape == "key_missing":
        rows.append({"type": "", "value": "unknown"})
    else:
        rows.append({"key": True, "type": "", "value": "unknown"})
    path = (
        "/api/application-configuration"
        if public
        else "/api/admin/application-configuration"
    )
    backend.overrides["GET", path] = 200, rows
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.verify_application_configuration()


@pytest.mark.parametrize("bad_type", ["", "bool", "string"])
async def test_effective_ui_disabled_requires_provider_boolean_annotation(
    backend: Backend, bad_type: str
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["GET", "/api/application-configuration"] = (
        200,
        [{"key": "uiConfigDisabled", "type": bad_type, "value": "true"}],
    )
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.verify_application_configuration()


@pytest.mark.parametrize("public", [False, True])
@pytest.mark.parametrize("status", [302, 404, 500])
async def test_effective_configuration_http_refusal_is_content_free(
    backend: Backend, public: bool, status: int
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    path = (
        "/api/application-configuration"
        if public
        else "/api/admin/application-configuration"
    )
    backend.overrides["GET", path] = (
        status,
        {**problem("not_found", status=status), "detail": VALUE},
    )
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.verify_application_configuration()
    assert VALUE not in str(caught.value)
    assert len(backend.requests) == (2 if public else 1)


async def test_effective_configuration_shares_one_bounded_total_deadline(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.delay = 0.06
    async with _provisioner(backend, metadata_timeout_seconds=0.09) as client:
        with pytest.raises(PocketProvisioningError):
            await client.verify_application_configuration()
    assert len(backend.requests) == 2


async def test_effective_configuration_bounds_the_second_response(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    backend.overrides["GET", "/api/application-configuration"] = (
        200,
        [
            {"key": "uiConfigDisabled", "type": "boolean", "value": "true"},
            {"key": "unknown", "type": "", "value": VALUE * 100},
        ],
    )
    async with _provisioner(backend, max_metadata_bytes=512) as client:
        with pytest.raises(PocketProvisioningError) as caught:
            await client.verify_application_configuration()
    assert VALUE not in str(caught.value)
    assert len(backend.requests) == 2


async def test_effective_configuration_rechecks_private_socket_between_reads(
    backend: Backend,
) -> None:
    from moneybin.services.remote_access.pocket import PocketProvisioningError

    original = backend.respond

    def change_mode(method: str, path: str, body: Any) -> tuple[int, Any]:
        result = original(method, path, body)
        if path == "/api/admin/application-configuration":
            (backend.bootstrap.state_dir / "pocket.sock").chmod(0o666)
        return result

    backend.respond = change_mode
    async with _provisioner(backend) as client:
        with pytest.raises(PocketProvisioningError):
            await client.verify_application_configuration()
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", "/api/admin/application-configuration")
    ]
