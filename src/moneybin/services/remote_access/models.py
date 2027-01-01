"""Immutable deployment identity and connection approval."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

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


class ProfileBootstrap(BaseModel):
    """Pinned setup endpoints before owner enrollment; never remote authority."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    profile_id: str = Field(
        min_length=1, max_length=128, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$"
    )
    resource_url: str
    identity_issuer: str
    state_dir: Path

    @model_validator(mode="after")
    def _valid_endpoints(self) -> "ProfileBootstrap":
        RemoteMCPConfig(
            resource_url=self.resource_url,
            identity_issuer=self.identity_issuer,
            state_dir=self.state_dir,
        )
        return self

    def finalize(self, *, owner_subject: str) -> "ProfileDeployment":
        """Create the final deployment after owner enrollment has been verified."""
        return ProfileDeployment(
            profile_id=self.profile_id,
            resource_url=self.resource_url,
            identity_issuer=self.identity_issuer,
            state_dir=self.state_dir,
            owner_subject=owner_subject,
        )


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
    def authority_dir(self) -> Path:
        """Keep encrypted authority separate from persistent provider state."""
        return self.state_dir / "authority"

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


REPORT_OPERATIONS = ("reports.read",)
REPORT_CLASSES = (
    DataClass.AGGREGATE,
    DataClass.BALANCE,
    DataClass.TXN_AMOUNT,
    DataClass.INCOME_AMOUNT,
)
FINANCIAL_OPERATIONS = (*REPORT_OPERATIONS, "taxonomy.category.present")
FINANCIAL_CLASSES = (
    *REPORT_CLASSES,
    DataClass.CATEGORY,
    DataClass.TXN_TYPE,
    DataClass.RECORD_ID,
)
FINANCIAL_PURPOSE = "Read financial reports and create or reactivate categories"
REPORT_PURPOSE = "Read financial reports"


class GrantApproval(BaseModel):
    """Owner-approved delegation; database unlock remains a separate gate."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    connection: VerifiedConnection
    operations: frozenset[str]
    classes: frozenset[DataClass]
    purpose: str = Field(min_length=1, max_length=1024)
    expires_at: AwareDatetime | None
    remembered: bool = Field(default=False, strict=True)
    policy_version: str = Field(min_length=1, max_length=128)

    @field_validator("purpose", "policy_version")
    @classmethod
    def _nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Approval terms must not be blank")
        return value

    @field_validator("expires_at")
    @classmethod
    def _utc_expiry(cls, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None

    @model_validator(mode="after")
    def _valid_duration(self) -> "GrantApproval":
        if self.remembered != (self.expires_at is None):
            raise ValueError("Only remembered approvals may omit an expiry")
        if self.remembered:
            reports = self.operations == frozenset(
                REPORT_OPERATIONS
            ) and self.classes == frozenset(REPORT_CLASSES)
            financial = (
                self.operations == frozenset(FINANCIAL_OPERATIONS)
                and self.classes == frozenset(FINANCIAL_CLASSES)
                and self.purpose == FINANCIAL_PURPOSE
            )
            if not (reports or financial):
                raise ValueError("Only exact reviewed permissions can be remembered")
        return self

    def is_expired_at(self, now: datetime) -> bool:
        """Keep existing finite approvals bounded at their original deadline."""
        if self.expires_at is None:
            return self.remembered is not True
        return now >= self.expires_at


CONNECTION_PAGE_MAX_BYTES = 12 * 1024
CONNECTION_PAGE_MAX_ITEMS = 5


class ConnectionSummary(BaseModel):
    """Verified recipient and complete owner terms, never provider credentials."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    connection: VerifiedConnection
    verified_host: Literal["claude-ai", "chatgpt"] | None = None
    approval: GrantApproval | None = None
    grant_id: str | None = Field(default=None, min_length=1, max_length=256)
    revoked: bool = False
    expired: bool = False


class ConnectionPage(BaseModel):
    """A bounded page; continuation always follows its last included recipient."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    items: tuple[ConnectionSummary, ...] = Field(max_length=CONNECTION_PAGE_MAX_ITEMS)
    next_cursor: str | None = Field(default=None, min_length=1, max_length=256)

    @model_validator(mode="after")
    def _bounded_result(self) -> "ConnectionPage":
        # Match the control codec's escaping and reserve its deployment acknowledgement.
        encoded = json.dumps(
            {**self.model_dump(mode="json"), "deployment_digest": "0" * 64},
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(encoded) > CONNECTION_PAGE_MAX_BYTES:
            raise ValueError("Connection catalog is unavailable.")
        return self
