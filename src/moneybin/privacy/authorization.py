"""Transport-neutral recipient identity and disclosure authorization."""

from datetime import datetime
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator

from moneybin.privacy.taxonomy import DataClass, Tier

DISCLOSURE_POLICY_VERSION = "remote-disclosure-v1"


class VerifiedConnection(BaseModel):
    """Identity bound by verified authorization, never by tool arguments."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    issuer: str = Field(min_length=1, max_length=2048)
    subject: str = Field(min_length=1, max_length=1024)
    client_id: str = Field(min_length=1, max_length=2048)
    connection_id: str = Field(min_length=1, max_length=256)
    resource: str = Field(min_length=1, max_length=2048)

    @field_validator("*")
    @classmethod
    def _nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Verified identity fields must not be blank")
        return value


class DisclosureApproval(Protocol):
    """Current terms supplied by the consent authority."""

    @property
    def connection(self) -> VerifiedConnection:
        """The verified recipient covered by this approval."""
        ...

    @property
    def classes(self) -> frozenset[DataClass]:
        """The exact approved financial data classes."""
        ...

    @property
    def purpose(self) -> str:
        """The owner's approved disclosure purpose."""
        ...

    @property
    def expires_at(self) -> datetime | None:
        """The aware deadline for finite approvals."""
        ...

    @property
    def remembered(self) -> bool:
        """True only for an explicit approval until revocation."""
        ...

    @property
    def policy_version(self) -> str:
        """The consent terms the owner actually approved."""
        ...


class DisclosureDeniedError(RuntimeError):
    """Current disclosure terms do not cover the requested release."""


def authorize_disclosure(
    connection: VerifiedConnection,
    classes: frozenset[DataClass],
    purpose: str,
    now: datetime,
    *,
    approval: DisclosureApproval | None,
) -> None:
    """Check current terms; callers must still apply always-on Critical masking."""
    if (
        approval is None
        or not classes
        or not purpose.strip()
        or now.tzinfo is None
        or now.utcoffset() is None
        or approval.remembered is not (approval.expires_at is None)
        or (
            approval.expires_at is not None
            and (
                approval.expires_at.tzinfo is None
                or approval.expires_at.utcoffset() is None
                or now >= approval.expires_at
            )
        )
        or approval.connection != connection
        or approval.purpose != purpose
        or approval.policy_version != DISCLOSURE_POLICY_VERSION
        or not frozenset(
            item for item in classes if item.tier in (Tier.MEDIUM, Tier.HIGH)
        ).issubset(approval.classes)
    ):
        raise DisclosureDeniedError(
            "Disclosure requires current local approval for this connection."
        )
