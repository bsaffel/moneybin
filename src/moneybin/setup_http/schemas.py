"""Browser inputs and the public projection of a local setup revision."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field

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
