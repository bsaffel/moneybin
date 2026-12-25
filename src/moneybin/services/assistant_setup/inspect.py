"""Inspect a selected profile without initializing it or contacting a provider."""

from typing import get_args

from moneybin.services.assistant_setup.models import (
    Assistant,
    Handoff,
    LaunchContext,
    SetupCheck,
    SetupGoal,
    SetupInspection,
)
from moneybin.services.profile_service import ProfileService
from moneybin.utils.user_config import normalize_profile_name

_LOCAL_TARGETS: dict[Assistant, Handoff] = {
    "claude": "claude-desktop",
    "chatgpt": "chatgpt-desktop",
}


def inspect_setup(
    *,
    profile: str,
    assistant: Assistant,
    goal: SetupGoal,
    launch_context: LaunchContext,
) -> SetupInspection:
    """Report only what registration and the supported handoffs establish."""
    if "/" in profile or "\\" in profile:
        raise ValueError("Select a profile by name.")
    if assistant not in get_args(Assistant):
        raise ValueError("Unsupported assistant.")
    if goal not in get_args(SetupGoal):
        raise ValueError("Unsupported setup goal.")
    if launch_context not in get_args(LaunchContext):
        raise ValueError("Unsupported launch context.")

    profile = normalize_profile_name(profile)
    profiles = ProfileService()
    if not profiles.is_registered(profile):
        check = SetupCheck(
            "profile",
            "blocked",
            "registration",
            "complete_registration"
            if profiles.exists(profile)
            else "complete_first_run",
        )
        return SetupInspection(profile, assistant, goal, launch_context, (check,), None)

    checks = [
        SetupCheck("profile", "pass", "registration"),
        SetupCheck(
            "account_eligibility", "unknown", "unverified", "check_with_assistant"
        ),
        SetupCheck("harness", "unknown", "unverified", "verify_in_harness"),
    ]
    handoff: Handoff | None = None
    if goal == "local":
        handoff = _LOCAL_TARGETS[assistant]
    elif goal == "snapshot":
        handoff = "export_review"
        checks.append(SetupCheck("capture", "unknown", "unverified", "review_export"))
    else:
        checks.append(
            SetupCheck("live", "blocked", "support_matrix", "choose_local_or_snapshot")
        )
    return SetupInspection(
        profile, assistant, goal, launch_context, tuple(checks), handoff
    )
