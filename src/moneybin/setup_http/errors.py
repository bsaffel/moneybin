"""Closed error vocabulary for local setup. Never reflect request data."""

from typing import Literal

from pydantic import BaseModel
from starlette.responses import JSONResponse

ErrorCode = Literal[
    "invalid_request",
    "authentication_required",
    "denied",
    "not_found",
    "session_exists",
    "key_conflict",
    "retry_limit",
    "checks_required",
    "expired",
    "stale_revision",
    "unavailable",
]
Recovery = Literal[
    "correct_request", "restart_setup", "use_new_key", "run_checks", "refresh", "retry"
]


class SetupError(BaseModel, extra="forbid"):
    """A failure and an actionable recovery step."""

    code: ErrorCode
    next_action: Recovery


class CheckInProgress(BaseModel, extra="forbid"):
    """An injected check already owns this revision."""

    code: Literal["check_in_progress"] = "check_in_progress"
    next_action: Literal["refresh"] = "refresh"


def check_in_progress() -> JSONResponse:
    """Refresh the revision before trying another key."""
    return JSONResponse(CheckInProgress().model_dump(), status_code=409)


ERRORS: dict[ErrorCode, tuple[int, Recovery]] = {
    "invalid_request": (400, "correct_request"),
    "authentication_required": (401, "restart_setup"),
    "denied": (403, "restart_setup"),
    "not_found": (404, "restart_setup"),
    "session_exists": (409, "restart_setup"),
    "key_conflict": (409, "use_new_key"),
    "retry_limit": (409, "restart_setup"),
    "checks_required": (409, "run_checks"),
    "expired": (410, "restart_setup"),
    "stale_revision": (412, "refresh"),
    "unavailable": (503, "retry"),
}


def error(code: ErrorCode) -> JSONResponse:
    """Return the same safe response for every occurrence of a code."""
    status, action = ERRORS[code]
    failure = SetupError.model_validate({"code": code, "next_action": action})
    return JSONResponse(failure.model_dump(), status_code=status)
