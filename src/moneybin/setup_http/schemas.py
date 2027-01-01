"""Browser inputs and the public projection of a local setup revision."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, RootModel, field_validator

from moneybin.config import MAX_REMOTE_UNLOCK_LEASE_SECONDS
from moneybin.services.assistant_setup.connection import (
    ConnectionPhase,
    ConnectionSummary,
    Readiness,
)
from moneybin.services.assistant_setup.models import (
    Assistant,
    Handoff,
    LaunchContext,
    SetupCheck,
)
from moneybin.services.assistant_setup.session import LocalMode, Phase
from moneybin.services.remote_access.review import DecisionStatus, ReviewTerms

Revision = Annotated[int, Field(ge=1)]
KEY_PATTERN = r"^[A-Za-z0-9._:-]{1,128}$"
ETAG_PATTERN = r'^"[1-9][0-9]{0,9}"$'
ROOT = "/api/v1/admin/setup-sessions"
STATUS = "/api/v1/remote-access/status"
CONNECTIONS = "/api/v1/connections"
_PAGE_SIZE = 5


class CreateSession(BaseModel, extra="forbid", frozen=True):
    """The browser chooses only the assistant and local goal."""

    assistant: Assistant
    mode: LocalMode


class SessionStatus(BaseModel, extra="forbid"):
    """A ready session offers a handoff. It proves no external action."""

    id: str
    profile: str
    launch_context: LaunchContext
    assistant: Assistant
    mode: LocalMode
    revision: Revision
    phase: Phase
    checks: tuple[SetupCheck, ...]
    handoff: Handoff | None
    next_action: Literal["run_checks", "review_handoff", "close"]
    retry_after_seconds: int = 2


class CreateConnectionSession(BaseModel, extra="forbid", frozen=True):
    """Only routes with an injected checker accept this selection."""

    assistant: Assistant
    mode: Literal["live"]


ConnectionAction = Literal[
    "run_checks",
    "restart_setup",
    "prepare_identity",
    "confirm_publication",
    "pair_browser",
    "decide",
    "inspect_decision",
    "unlock",
    "verify",
    "finish",
    "close",
]


class ConnectionSessionStatus(CreateConnectionSession, frozen=True):
    """An observation grants no access."""

    id: str
    profile: str
    launch_context: LaunchContext
    revision: Revision
    phase: ConnectionPhase
    preflight: Readiness | None = None
    terms: ReviewTerms | None = None
    decision_status: DecisionStatus | None = None
    choice: Literal["allow", "decline"] | None = None
    unlock_lease_seconds: int | None = None
    unlock_expires_at: datetime | None = None
    session_bound: bool = False
    approval_expires_at: datetime | None = None
    verified_at: datetime | None = None
    next_action: ConnectionAction
    retry_after_seconds: int = 2


class Publication(BaseModel, extra="forbid", frozen=True):
    """Echo exactly the reviewed profile and public MCP URL."""

    profile: str
    address: str


class Decision(BaseModel, extra="forbid", frozen=True):
    """The browser chooses once against the exact terms shown."""

    revision: str
    choice: Literal["allow", "decline"]


class TimedUnlock(BaseModel, extra="forbid", frozen=True, strict=True):
    """The server also enforces the effective profile limit."""

    duration_seconds: int = Field(gt=0, le=MAX_REMOTE_UNLOCK_LEASE_SECONDS)


class Resume(BaseModel, extra="forbid", frozen=True, strict=True):
    """Only an explicit JSON true requests access for this Mac session."""

    session_bound: Literal[True]

    @field_validator("session_bound", mode="before")
    @classmethod
    def _explicit(cls, value: object) -> bool:
        if value is not True:
            raise ValueError("Session access requires an explicit choice.")
        return True


class Unlock(RootModel[TimedUnlock | Resume]):
    """Choose one explicit duration or the current Mac session."""


class PairingProof(BaseModel, extra="forbid"):
    """Single delivery to the dedicated form. Never part of a session revision."""

    proof: str = Field(repr=False)


class RuntimeStatus(BaseModel, extra="forbid", strict=True):
    """Last checked runtime state."""

    revision: Revision
    available: bool
    locked: bool | None


class PageRequest(BaseModel, extra="forbid"):
    """Continue after an opaque ID from this revision only."""

    limit: int = Field(default=_PAGE_SIZE, ge=1, le=_PAGE_SIZE)
    after: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{32}$")


class ConnectionPage(BaseModel, extra="forbid"):
    """Bound connection summaries in the checker's original order."""

    revision: Revision
    items: tuple[ConnectionSummary, ...] = Field(max_length=_PAGE_SIZE)
    next_cursor: str | None
