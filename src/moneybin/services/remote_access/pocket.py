"""Stepwise Pocket ID 3.2.0 provisioning over an exclusively owned private socket.

The caller journals intended IDs before mutations and persists returned secrets in
its explicit remote SecretStore before activation. Existing clients yield no secret;
interrupted creation never authorizes adopting or deleting an unknown credential.
These receipts establish neither fresh OIDC identity nor remote authority.
"""

from __future__ import annotations

import asyncio
import json
import os
import stat
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Literal
from uuid import UUID

import httpx2
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ERROR = "Private identity provisioning is unavailable."
POCKET_UNIX_SOCKET_MAX_BYTES = 103
# Pocket ID uses one primary for both button fills and focus rings.
POCKET_APPEARANCE = {"primary": "#2E7D74"}  # --accent-verdigris on light
POCKET_BRANDING_FILES = {
    "LOGO_LIGHT_PATH": "moneybin-logo-on-light.svg",
    "LOGO_DARK_PATH": "moneybin-logo-on-dark.svg",
    "FAVICON_PATH": "moneybin-favicon.svg",
}


class PocketProvisioningError(RuntimeError):
    """Private provisioning failed without disclosing provider response contents."""


class _Receipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)


class PocketOwnerSpec(_Receipt):
    """Exact caller-journaled real owner identity, excluding the static API user."""

    owner_id: str
    username: str = Field(
        min_length=1,
        max_length=50,
        pattern=r"^[a-zA-Z0-9](?:[a-zA-Z0-9_.@-]*[a-zA-Z0-9])?$",
    )
    first_name: str = Field(default="", max_length=50)
    last_name: str = Field(default="", max_length=50)
    display_name: str = Field(default="", max_length=100)
    email: str | None = Field(default=None, max_length=254)

    @field_validator("owner_id")
    @classmethod
    def _real_uuid(cls, value: str) -> str:
        return _uuid(value)

    def create_payload(self) -> dict[str, Any]:
        """Build the pinned upstream owner creation fields."""
        return {
            "id": self.owner_id,
            "username": self.username,
            "firstName": self.first_name,
            "lastName": self.last_name,
            "displayName": self.display_name,
            "email": self.email,
            "isAdmin": True,
            "disabled": False,
        }


class PocketOwnerReceipt(_Receipt):
    """Real owner readback and closed first-admin setup; no identity proof."""

    owner_id: str
    setup_closed: Literal[True] = True


class PocketClientSecretMetadata(_Receipt):
    """Credential identifier and activity metadata, without its secret prefix."""

    secret_id: str
    is_active: bool
    expires_at: datetime | None


class PocketClientSecret(PocketClientSecretMetadata):
    """One-time returned secret; caller must persist value and exact managed ID."""

    secret: SecretStr


class PocketClientReceipt(_Receipt):
    """Exact client readback; absence of created_secret never implies usability."""

    client_id: str
    callback_url: str
    created_now: bool = False
    created_secret: PocketClientSecret | None = None


def _uuid(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError(_ERROR)
    parsed = UUID(value)
    if not parsed.int or str(parsed) != value:
        raise ValueError(_ERROR)
    return value


def _object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise PocketProvisioningError(_ERROR)
    return value


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PocketProvisioningError(_ERROR)
        result[key] = value
    return result


def _constant(value: str) -> Any:
    raise PocketProvisioningError(_ERROR)


def _configuration_rows(value: Any) -> dict[str, tuple[str, str]]:
    if not isinstance(value, list):
        raise PocketProvisioningError(_ERROR)
    result: dict[str, tuple[str, str]] = {}
    for item in value:
        row = _object(item)
        if (
            any(
                not isinstance(row.get(field), str)
                for field in ("key", "type", "value")
            )
            or row["key"] in result
        ):
            raise PocketProvisioningError(_ERROR)
        result[row["key"]] = row["type"], row["value"]
    return result


def _secret(value: Any, *, created: bool = False) -> PocketClientSecretMetadata:
    data = _object(value)
    identifier = _uuid(data["id"])
    if type(data["isActive"]) is not bool:
        raise PocketProvisioningError(_ERROR)
    metadata: dict[str, Any] = {
        "secret_id": identifier,
        "is_active": data["isActive"],
        "expires_at": data["expiresAt"],
    }
    if not created:
        return PocketClientSecretMetadata(**metadata)
    value = data["secret"]
    if not isinstance(value, str) or len(value) < 16:
        raise PocketProvisioningError(_ERROR)
    return PocketClientSecret(**metadata, secret=SecretStr(value))


class PocketProvisioner:
    """Own bounded HTTP connections, never the profile, processes or public ingress."""

    def __init__(
        self,
        *,
        bootstrap: ProfileBootstrap,
        ownership: ProfileOwnership,
        api_key: SecretStr,
        config: RemoteMCPConfig,
    ) -> None:
        """Bind fixed profile endpoints to already held ownership."""
        self._bootstrap = bootstrap
        self._ownership = ownership
        self._timeout = config.metadata_timeout_seconds
        self._limit = config.max_metadata_bytes
        self._socket = bootstrap.state_dir / "pocket.sock"
        self._relative = Path.cwd() == ownership.state_dir
        self._closed = False
        if (
            bootstrap.state_dir != ownership.state_dir
            or len(api_key.get_secret_value()) < 16
        ):
            raise PocketProvisioningError(_ERROR)
        self._validate_socket()
        socket_path = "pocket.sock" if self._relative else str(self._socket)
        if len(os.fsencode(socket_path)) > POCKET_UNIX_SOCKET_MAX_BYTES:
            raise PocketProvisioningError(_ERROR)
        issuer = httpx2.URL(bootstrap.identity_issuer)
        self._client = httpx2.AsyncClient(
            base_url=issuer.copy_with(scheme="http"),
            headers={
                "Host": issuer.netloc.decode("ascii"),
                "X-API-Key": api_key.get_secret_value(),
                "Accept-Encoding": "identity",
            },
            transport=httpx2.AsyncHTTPTransport(
                uds=socket_path,
                trust_env=False,
                retries=0,
                limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
            ),
            trust_env=False,
            follow_redirects=False,
            timeout=self._timeout,
        )

    def _validate_socket(self) -> None:
        try:
            if self._relative and Path.cwd() != self._ownership.state_dir:
                raise PocketProvisioningError(_ERROR)
            self._ownership.record_socket(self._socket)
            info = self._socket.lstat()
            if (
                not stat.S_ISSOCK(info.st_mode)
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600
            ):
                raise PocketProvisioningError(_ERROR)
        except (OSError, ProfileOwnershipError):
            raise PocketProvisioningError(_ERROR) from None

    @asynccontextmanager
    async def _operation(self) -> AsyncGenerator[None, None]:
        try:
            if self._closed:
                raise PocketProvisioningError(_ERROR)
            async with asyncio.timeout(self._timeout):
                yield
        except (
            PocketProvisioningError,
            httpx2.HTTPError,
            OSError,
            TimeoutError,
            ValueError,
            KeyError,
            TypeError,
            ProfileOwnershipError,
            RecursionError,
        ):
            raise PocketProvisioningError(_ERROR) from None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        expected: int = 200,
        missing_code: str | None = None,
    ) -> Any:
        self._validate_socket()
        async with self._client.stream(method, path, json=body) as response:
            if (
                response.is_redirect
                or response.headers.get("content-encoding", "identity") != "identity"
            ):
                raise PocketProvisioningError(_ERROR)
            content = bytearray()
            async for chunk in response.aiter_raw():
                if len(content) + len(chunk) > self._limit:
                    raise PocketProvisioningError(_ERROR)
                content.extend(chunk)
            result = (
                json.loads(
                    content.decode("utf-8"),
                    object_pairs_hook=_json_object,
                    parse_constant=_constant,
                )
                if content
                else None
            )
            if response.status_code == 404:
                problem = _object(result)
                media = response.headers.get("content-type", "").split(";", 1)[0]
                if (
                    media.strip().lower() != "application/problem+json"
                    or type(problem.get("status")) is not int
                    or problem["status"] != 404
                    or any(
                        not isinstance(problem.get(field), str)
                        for field in ("title", "detail", "code", "request_id")
                    )
                ):
                    raise PocketProvisioningError(_ERROR)
            if (
                response.status_code == 404
                and missing_code
                and _object(result).get("code") == missing_code
            ):
                return None
            if response.status_code != expected:
                raise PocketProvisioningError(_ERROR)
            return result

    async def verify_application_configuration(self) -> None:
        """Require effective setup policy; this proves neither fresh UV nor activation."""
        async with self._operation():
            admin = _configuration_rows(
                await self._request("GET", "/api/admin/application-configuration")
            )
            for key, expected in {
                "appName": "MoneyBin",
                "webauthnUserVerification": "required",
                "allowUserSignups": "disabled",
            }.items():
                if admin.get(key, (None, None))[1] != expected:
                    raise PocketProvisioningError(_ERROR)
            # Pocket ID reports environment variable names and basenames only.
            for key, branding in {
                "appearance": POCKET_APPEARANCE,
                "assetEnvFiles": POCKET_BRANDING_FILES,
            }.items():
                if (
                    json.loads(admin[key][1], object_pairs_hook=_json_object)
                    != branding
                ):
                    raise PocketProvisioningError(_ERROR)
            public = _configuration_rows(
                await self._request("GET", "/api/application-configuration")
            )
            if public.get("uiConfigDisabled") != ("boolean", "true"):
                raise PocketProvisioningError(_ERROR)

    async def _read_owner(
        self, spec: PocketOwnerSpec, *, allow_missing: bool = False
    ) -> dict[str, Any] | None:
        data = await self._request(
            "GET",
            f"/api/admin/users/{spec.owner_id}",
            missing_code="user_not_found" if allow_missing else None,
        )
        if data is None and allow_missing:
            return None
        user = _object(data)
        expected = spec.create_payload()
        # API responses may use null for the empty last name.
        if user.get("lastName") is None and not spec.last_name:
            user = {**user, "lastName": ""}
        if any(
            user.get(key) != value
            or (isinstance(value, bool) and type(user.get(key)) is not bool)
            for key, value in expected.items()
        ):
            raise PocketProvisioningError(_ERROR)
        return user

    async def ensure_owner(self, spec: PocketOwnerSpec) -> PocketOwnerReceipt:
        """Create only the exact missing owner, read back, then prove setup closed."""
        async with self._operation():
            if await self._read_owner(spec, allow_missing=True) is None:
                await self._request(
                    "POST", "/api/admin/users", body=spec.create_payload(), expected=201
                )
                await self._read_owner(spec)
            status = await self._request("GET", "/api/signup/setup", expected=404)
            if _object(status).get("code") != "setup_not_available":
                raise PocketProvisioningError(_ERROR)
            return PocketOwnerReceipt(owner_id=spec.owner_id)

    async def verify_owner(self, spec: PocketOwnerSpec) -> PocketOwnerReceipt:
        """Read the exact owner and closed setup without creating either."""
        async with self._operation():
            await self._read_owner(spec)
            status = await self._request("GET", "/api/signup/setup", expected=404)
            if _object(status).get("code") != "setup_not_available":
                raise PocketProvisioningError(_ERROR)
            return PocketOwnerReceipt(owner_id=spec.owner_id)

    async def mint_enrollment_token(self, spec: PocketOwnerSpec) -> SecretStr:
        """Mint five-minute one-time login material; this is not a revocation API."""
        async with self._operation():
            await self._read_owner(spec)
            data = _object(
                await self._request(
                    "POST",
                    f"/api/admin/users/{spec.owner_id}/one-time-access-token",
                    body={"ttl": "5m"},
                    expected=201,
                )
            )
            if not isinstance(data.get("token"), str) or not data["token"]:
                raise PocketProvisioningError(_ERROR)
            return SecretStr(data["token"])

    async def verify_owner_credentials(self, spec: PocketOwnerSpec) -> int:
        """Require registered passkeys for the exact owner; no fresh UV/OIDC proof."""
        count = await self.owner_credential_count(spec)
        if not count:
            raise PocketProvisioningError(_ERROR)
        return count

    async def owner_credential_count(self, spec: PocketOwnerSpec) -> int:
        """Only a successful empty list can start first-passkey enrollment."""
        async with self._operation():
            await self._read_owner(spec)
            credentials = await self._request(
                "GET", f"/api/admin/users/{spec.owner_id}/webauthn-credentials"
            )
            if not isinstance(credentials, list):
                raise PocketProvisioningError(_ERROR)
            rows: set[str] = set()
            keys: set[str] = set()
            for item in credentials:
                row = _object(item)
                for field, seen in (("id", rows), ("credentialID", keys)):
                    value = row.get(field)
                    if not isinstance(value, str) or not value.strip() or value in seen:
                        raise PocketProvisioningError(_ERROR)
                    seen.add(value)
            return len(keys)

    def _client_policy(self, client_id: str, callback_url: str) -> dict[str, Any]:
        _uuid(client_id)
        resource = httpx2.URL(self._bootstrap.resource_url)
        expected_callback = str(resource.copy_with(path="/auth/callback"))
        if callback_url != expected_callback:
            raise PocketProvisioningError(_ERROR)
        return {
            "id": client_id,
            "name": "MoneyBin",
            "callbackURLs": [expected_callback],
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

    @staticmethod
    def _verify_client(data: Any, policy: dict[str, Any]) -> None:
        client = _object(data)
        if client.get("clientType") != "standard" or any(
            client.get(key) != value
            or (isinstance(value, bool) and type(client.get(key)) is not bool)
            for key, value in policy.items()
        ):
            raise PocketProvisioningError(_ERROR)
        if _object(client.get("credentials", {})).get("federatedIdentities"):
            raise PocketProvisioningError(_ERROR)

    async def ensure_oidc_client(
        self, client_id: str, *, callback_url: str
    ) -> PocketClientReceipt:
        """Use a journaled exact ID; existing clients never yield a fabricated secret."""
        async with self._operation():
            policy = self._client_policy(client_id, callback_url)
            data = await self._request(
                "GET", f"/api/admin/clients/{client_id}", missing_code="not_found"
            )
            created_secret = None
            created_now = data is None
            if data is None:
                created = _object(
                    await self._request(
                        "POST", "/api/admin/clients", body=policy, expected=201
                    )
                )
                self._verify_client(created, policy)
                if created.get("createdSecret") is not None:
                    parsed = _secret(created["createdSecret"], created=True)
                    if not isinstance(parsed, PocketClientSecret):
                        raise PocketProvisioningError(_ERROR)
                    created_secret = parsed
                data = await self._request("GET", f"/api/admin/clients/{client_id}")
            self._verify_client(data, policy)
            return PocketClientReceipt(
                client_id=client_id,
                callback_url=callback_url,
                created_now=created_now,
                created_secret=created_secret,
            )

    async def verify_oidc_client(
        self, client_id: str, *, callback_url: str
    ) -> PocketClientReceipt:
        """Read the exact client policy without creating a client or secret."""
        async with self._operation():
            policy = self._client_policy(client_id, callback_url)
            data = await self._request("GET", f"/api/admin/clients/{client_id}")
            self._verify_client(data, policy)
            return PocketClientReceipt(client_id=client_id, callback_url=callback_url)

    async def list_client_secrets(
        self, client_id: str
    ) -> tuple[PocketClientSecretMetadata, ...]:
        """List IDs without adopting any as MoneyBin-managed credentials."""
        async with self._operation():
            _uuid(client_id)
            data = await self._request("GET", f"/api/admin/clients/{client_id}/secrets")
            if not isinstance(data, list):
                raise PocketProvisioningError(_ERROR)
            result = tuple(_secret(item) for item in data)
            if len({item.secret_id for item in result}) != len(result):
                raise PocketProvisioningError(_ERROR)
            return result

    async def create_client_secret(self, client_id: str) -> PocketClientSecret:
        """Return new one-time secret material for explicit caller persistence."""
        async with self._operation():
            _uuid(client_id)
            result = _secret(
                await self._request(
                    "POST",
                    f"/api/admin/clients/{client_id}/secrets",
                    body={},
                    expected=201,
                ),
                created=True,
            )
            if not isinstance(result, PocketClientSecret):
                raise PocketProvisioningError(_ERROR)
            return result

    async def delete_client_secret(
        self, client_id: str, *, managed_secret_id: str
    ) -> None:
        """Delete only an ID the caller explicitly identified from its managed journal."""
        async with self._operation():
            _uuid(client_id)
            _uuid(managed_secret_id)
            await self._request(
                "DELETE",
                f"/api/admin/clients/{client_id}/secrets/{managed_secret_id}",
                expected=204,
            )

    async def __aenter__(self) -> PocketProvisioner:
        """Keep the provider connection lifecycle explicit."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close provider connections on every context exit."""
        await self.aclose()

    async def aclose(self) -> None:
        """Close only this client's HTTP resources within the finite deadline."""
        if self._closed:
            return
        async with self._operation():
            await self._client.aclose()
        self._closed = True
