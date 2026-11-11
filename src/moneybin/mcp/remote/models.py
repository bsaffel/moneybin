"""Immutable deployment identity and bounded connection approval."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from moneybin.config import RemoteMCPConfig
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.secrets import RemoteSecretName, SecretStore


class ProfileDeployment(BaseModel):
    """One configured profile and its pinned public identity."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    profile_id: str = Field(
        min_length=1, max_length=128, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$"
    )
    resource_url: str
    identity_issuer: str
    owner_subject: str
    state_dir: Path

    @property
    def identity_digest(self) -> str:
        """Bind local control to every immutable deployment field."""
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    @model_validator(mode="after")
    def _valid_deployment(self) -> "ProfileDeployment":
        RemoteMCPConfig(
            enabled=True,
            resource_url=self.resource_url,
            identity_issuer=self.identity_issuer,
            owner_subject=self.owner_subject,
            state_dir=self.state_dir,
        )
        return self

    def get_secret(self, store: SecretStore, name: RemoteSecretName) -> str:
        """Resolve only this deployment's named secret in an explicit store."""
        return store.get_remote_key(name, profile=self.profile_id)


class GrantApproval(BaseModel):
    """Owner-approved delegation; database unlock remains a separate gate."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    connection: VerifiedConnection
    operations: frozenset[str]
    classes: frozenset[DataClass]
    purpose: str = Field(min_length=1, max_length=1024)
    expires_at: AwareDatetime
    policy_version: str = Field(min_length=1, max_length=128)

    @field_validator("purpose", "policy_version")
    @classmethod
    def _nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Approval terms must not be blank")
        return value

    @field_validator("expires_at")
    @classmethod
    def _utc_expiry(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)
