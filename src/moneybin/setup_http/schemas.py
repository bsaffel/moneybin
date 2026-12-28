"""Browser inputs and the public projection of a local setup revision."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from moneybin.services.assistant_setup.connection import (
    ConnectionPhase,
    ConnectionSummary,
)
from moneybin.services.assistant_setup.models import (
    Assistant,
    Handoff,
    LaunchContext,
    SetupCheck,
)
from moneybin.services.assistant_setup.session import LocalMode, Phase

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


class ConnectionSessionStatus(CreateConnectionSession, frozen=True):
    """An observation grants no access and has no handoff."""

    id: str
    profile: str
    launch_context: LaunchContext
    revision: Revision
    phase: ConnectionPhase
    next_action: Literal["run_checks", "restart_setup"]
    retry_after_seconds: int = 2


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
