"""Profile-bound upstream OIDC credentials."""

import json
from typing import Any
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
)

from moneybin.secrets import REMOTE_MCP_OIDC_CLIENT_SECRET, SecretStore

_MAX_RECORD_BYTES = 16384
_ERROR = "Remote OIDC credential is invalid or does not match; explicit recovery is required."


class RemoteOIDCCredentialError(ValueError):
    """A remote credential cannot safely be used."""


class RemoteOIDCCredential(BaseModel):
    """One upstream client and its exact provider secret."""

    model_config = ConfigDict(
        strict=True, frozen=True, extra="forbid", hide_input_in_errors=True
    )

    client_id: str = Field(min_length=1, max_length=2048)
    secret_id: str
    secret: SecretStr = Field(min_length=1, max_length=8192)
    version: int = 1

    def __init__(self, **data: Any) -> None:
        """Reject invalid fields without exposing any supplied credential data."""
        try:
            super().__init__(**data)
        except ValidationError:
            raise RemoteOIDCCredentialError(_ERROR) from None

    @field_validator("version", mode="before")
    @classmethod
    def _version(cls, value: Any) -> int:
        if type(value) is not int or value != 1:
            raise ValueError(_ERROR)
        return value

    @field_validator("client_id")
    @classmethod
    def _client(cls, value: str) -> str:
        if not value.strip():
            raise ValueError(_ERROR)
        return value

    @field_validator("secret_id")
    @classmethod
    def _secret_id(cls, value: str) -> str:
        parsed = UUID(value)
        if not parsed.int or str(parsed) != value:
            raise ValueError(_ERROR)
        return value

    @field_validator("secret", mode="before")
    @classmethod
    def _secret(cls, value: Any) -> Any:
        if type(value) not in (str, SecretStr):
            raise ValueError(_ERROR)
        payload = value.get_secret_value() if type(value) is SecretStr else value
        if type(payload) is not str:
            raise ValueError(_ERROR)
        payload.encode("utf-8")
        return value


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise RemoteOIDCCredentialError(_ERROR)
        result[key] = value
    return result


def _constant(value: str) -> Any:
    raise RemoteOIDCCredentialError(_ERROR)


def _bounded(value: str) -> None:
    if len(value.encode("utf-8")) > _MAX_RECORD_BYTES:
        raise RemoteOIDCCredentialError(_ERROR)


def load_remote_oidc_credential(
    store: SecretStore, *, profile: str, expected_client_id: str
) -> RemoteOIDCCredential:
    """Read one exact client-bound record."""
    stored = store.get_remote_key(REMOTE_MCP_OIDC_CLIENT_SECRET, profile=profile)
    try:
        _bounded(stored)
        values = json.loads(stored, object_pairs_hook=_object, parse_constant=_constant)
        if type(values) is not dict or "version" not in values:
            raise RemoteOIDCCredentialError(_ERROR)
        credential = RemoteOIDCCredential(**values)
        if credential.client_id != expected_client_id:
            raise RemoteOIDCCredentialError(_ERROR)
        return credential
    except (ValueError, TypeError, UnicodeError, RecursionError):
        raise RemoteOIDCCredentialError(_ERROR) from None


def save_remote_oidc_credential(
    store: SecretStore, *, profile: str, credential: RemoteOIDCCredential
) -> None:
    """Write one record and verify its exact secure-store readback."""
    try:
        values = vars(credential)
        if type(values.get("secret")) is not SecretStr:
            raise RemoteOIDCCredentialError(_ERROR)
        credential = RemoteOIDCCredential(**values)
        stored = json.dumps(
            {
                "version": credential.version,
                "client_id": credential.client_id,
                "secret_id": credential.secret_id,
                "secret": credential.secret.get_secret_value(),
            },
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        _bounded(stored)
    except (ValueError, TypeError, UnicodeError):
        raise RemoteOIDCCredentialError(_ERROR) from None
    store.set_remote_key(REMOTE_MCP_OIDC_CLIENT_SECRET, stored, profile=profile)
    if store.get_remote_key(REMOTE_MCP_OIDC_CLIENT_SECRET, profile=profile) != stored:
        raise RemoteOIDCCredentialError(_ERROR)
