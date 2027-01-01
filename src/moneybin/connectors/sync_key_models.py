"""Strict decoding for sync key state and broker key actions."""

import json
from typing import Annotated, Literal, Self, cast
from uuid import UUID

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

UUIDText = Annotated[
    str,
    Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
SafeInt = Annotated[int, Field(ge=0, le=9007199254740991)]


def parse_key_json(body: str | bytes) -> object:
    """Reject ambiguous objects before model validation can collapse field names."""

    def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for name, value in pairs:
            if name in result:
                raise ValueError("Duplicate field")
            result[name] = value
        return result

    def invalid_constant(_: str) -> None:
        raise ValueError("Invalid constant")

    return json.loads(
        body, object_pairs_hook=unique_fields, parse_constant=invalid_constant
    )


class KeyModel(BaseModel):
    """No coercion, extensions or input values in validation errors."""

    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, hide_input_in_errors=True
    )

    @model_validator(mode="before")
    @classmethod
    def _version_type(cls, value: object) -> object:
        if isinstance(value, dict):
            data = cast(dict[str, object], value)
            if "version" in data and type(data["version"]) is not int:
                raise ValueError("Invalid key version")
        return value


class KeyActionStart(KeyModel):
    """One local administrator action or one Cloud browser destination."""

    version: Literal[1]
    action_id: UUIDText
    action_digest: Digest
    authorization_url: Annotated[str, Field(min_length=1, max_length=4096)] | None = (
        None
    )
    authorization_method: Literal["local_admin"] | None = None
    expires_at: SafeInt

    @model_validator(mode="after")
    def _authority(self) -> Self:
        if (
            self.authorization_method == "local_admin"
            and "authorization_url" not in self.model_fields_set
        ):
            return self
        if (
            self.authorization_url is None
            or "authorization_method" in self.model_fields_set
        ):
            raise ValueError("Invalid key authorization method")
        try:
            url = httpx.URL(self.authorization_url)
        except httpx.InvalidURL:
            raise ValueError("Invalid key authorization destination") from None
        if (
            url.scheme != "https"
            or not url.host
            or url.userinfo
            or url.query
            or url.fragment
            or str(url) != self.authorization_url
            or url.path != f"/auth/key_actions/{self.action_id}"
            or url.raw_path.decode("ascii") != url.path
        ):
            raise ValueError("Invalid key authorization destination")
        UUID(self.action_id)
        return self


class KeySessionRevocation(KeyModel):
    """Session closure is separate from activating a recipient."""

    state: Literal["not_required", "pending", "unavailable", "failed", "confirmed"]
    final_cutoff: SafeInt | None

    @model_validator(mode="after")
    def _cutoff(self) -> Self:
        if (self.state == "confirmed") != (self.final_cutoff is not None):
            raise ValueError("Invalid session revocation status")
        return self


class KeyActionStatus(KeyModel):
    """Only authenticated broker status can confirm key authority."""

    version: Literal[1]
    action_id: UUIDText
    action_digest: Digest
    state: Literal["pending", "authenticated", "confirmed", "canceled", "expired"]
    expires_at: SafeInt
    session_revocation: KeySessionRevocation
    ordinary_access_blocked: bool
