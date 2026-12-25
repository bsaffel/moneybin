"""Setup decisions shared by local adapters."""

from dataclasses import dataclass
from typing import Literal

Assistant = Literal["claude", "chatgpt"]
SetupGoal = Literal["local", "snapshot", "live"]
LaunchContext = Literal["cli", "harness"]
Handoff = Literal["claude-desktop", "chatgpt-desktop", "export_review"]
Remedy = Literal[
    "complete_first_run",
    "complete_registration",
    "check_with_assistant",
    "verify_in_harness",
    "review_export",
    "choose_local_or_snapshot",
]


@dataclass(frozen=True)
class SetupCheck:
    """One bounded finding and its next step."""

    code: Literal["profile", "account_eligibility", "harness", "capture", "live"]
    result: Literal["pass", "blocked", "unknown"]
    evidence: Literal["registration", "support_matrix", "unverified"]
    remedy: Remedy | None = None


@dataclass(frozen=True)
class SetupInspection:
    """A handoff offers guidance only and confers no authority."""

    profile: str
    assistant: Assistant
    goal: SetupGoal
    launch_context: LaunchContext
    checks: tuple[SetupCheck, ...]
    handoff: Handoff | None
