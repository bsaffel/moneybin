"""A local session ends at acknowledgement of the inspected handoff."""

import secrets
from dataclasses import dataclass, field, replace
from typing import Literal

from moneybin.services.assistant_setup.inspect import inspect_setup
from moneybin.services.assistant_setup.models import (
    Assistant,
    Handoff,
    LaunchContext,
    SetupCheck,
)

LocalMode = Literal["local", "snapshot"]
Phase = Literal["pending", "blocked", "ready", "completed"]


@dataclass(frozen=True)
class SetupSession:
    """One immutable revision. Only an explicit check inspects registration."""

    profile: str
    launch_context: LaunchContext
    assistant: Assistant
    mode: LocalMode
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    revision: int = 1
    phase: Phase = "pending"
    checks: tuple[SetupCheck, ...] = ()
    handoff: Handoff | None = None

    def checked(self) -> "SetupSession":
        """Record fresh evidence for the original selection."""
        result = inspect_setup(
            profile=self.profile,
            launch_context=self.launch_context,
            assistant=self.assistant,
            goal=self.mode,
        )
        return replace(
            self,
            revision=self.revision + 1,
            phase="ready" if result.handoff else "blocked",
            checks=result.checks,
            handoff=result.handoff,
        )

    def finish(self) -> "SetupSession | None":
        """Only a supported handoff can be acknowledged."""
        if self.phase != "ready":
            return None
        return replace(self, revision=self.revision + 1, phase="completed")
