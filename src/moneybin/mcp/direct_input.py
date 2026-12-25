"""Single-use MCP form replies for calls that end and re-enter (2026-07-28)."""

from __future__ import annotations

import hashlib
import secrets
import threading
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic
from typing import TYPE_CHECKING, Any

from fastmcp.server.dependencies import get_context
from fastmcp.server.elicitation import (
    AcceptedElicitation,
    DeclinedElicitation,
    handle_elicit_accept,
    parse_elicit_response_type,
)
from mcp.types import ElicitRequest, ElicitResult, InputRequiredResult
from mcp_types.version import MODERN_PROTOCOL_VERSIONS

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.errors import UserError
from moneybin.metrics.registry import MCP_ELICITATIONS_TOTAL

if TYPE_CHECKING:
    from fastmcp import Context


class DirectInputRequiredError(Exception):
    """Unwind to the wire adapter without serializing a form as tool data."""

    def __init__(self, result: InputRequiredResult) -> None:
        """Keep the form out of the exception message."""
        super().__init__("Human input required")
        self.result = result


@dataclass(frozen=True)
class _Prompt:
    site: str
    input_id: str
    profile: str
    digest: bytes
    issued_at: datetime
    deadline: float


# The SDK seals requestState against the exact tool, arguments and principal.
# Only an opaque nonce crosses the wire. Keep no arguments, messages or answers.
_prompts: dict[str, _Prompt] = {}
_lock = threading.Lock()
_MAX_PROMPTS = 1024
_pending: ContextVar[_Prompt | None] = ContextVar("pending_form", default=None)


def supports_direct_input(ctx: Context | None = None) -> bool:
    """Modern forms travel in the result, even without a back-channel."""
    if ctx is None:
        try:
            ctx = get_context()
        except RuntimeError:
            return False
    request = ctx.request_context
    if (
        request is None
        or request.protocol_version not in MODERN_PROTOCOL_VERSIONS
        or ctx.is_background_task
    ):
        return False
    capabilities = ctx.session.client_capabilities
    modes = capabilities.elicitation if capabilities is not None else None
    return modes is not None and (modes.form is not None or not modes.model_fields_set)


def _mismatch() -> UserError:
    return UserError(
        "The prompt no longer matches this operation. Request fresh approval.",
        code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
    )


def pending_input_since() -> datetime | None:
    """Return the issue time until the exact live prompt accepts this reply."""
    prompt = _pending.get()
    return prompt.issued_at if prompt else None


def require_no_pending_input() -> None:
    """Guard a write when replanning can remove the original approval gate."""
    if _pending.get() is not None:
        raise _mismatch()


@contextmanager
def direct_input_scope() -> Generator[None]:
    """Consume once before dispatch, including on failure or a changed plan."""
    try:
        ctx = get_context()
    except RuntimeError:
        yield
        return
    nonce = ctx.request_state
    prompt = None
    if nonce is not None or ctx.input_responses is not None:
        with _lock:
            prompt = _prompts.pop(nonce or "", None)
        if prompt is None:
            raise UserError(
                "This prompt is unknown or already answered.",
                code=error_codes.MUTATION_CONFIRMATION_REPLAYED,
            )
        if monotonic() >= prompt.deadline:
            MCP_ELICITATIONS_TOTAL.labels(site=prompt.site, outcome="timeout").inc()
            raise UserError(
                "The prompt expired. Request fresh approval.",
                code=error_codes.MUTATION_CONFIRMATION_EXPIRED,
            )
        if not supports_direct_input(ctx) or prompt.profile != get_settings().profile:
            raise _mismatch()
        if not ctx.input_responses or set(ctx.input_responses) != {prompt.input_id}:
            MCP_ELICITATIONS_TOTAL.labels(
                site=prompt.site, outcome="invalid_response"
            ).inc()
            raise _mismatch()
    token = _pending.set(prompt)
    try:
        yield
    finally:
        _pending.reset(token)


def direct_form(
    ctx: Context,
    message: str,
    *,
    response_type: type[Any],
    site: str,
    binding: bytes,
    wait_seconds: float,
) -> AcceptedElicitation[Any] | DeclinedElicitation:
    """Ask once, then match the live operation, message and schema on re-entry."""
    config = parse_elicit_response_type(response_type)
    request = ElicitRequest.model_validate({
        "method": "elicitation/create",
        "params": {
            "mode": "form",
            "message": message,
            "requestedSchema": config.schema,
        },
    })
    digest = hashlib.sha256(request.model_dump_json().encode() + binding).digest()
    prompt = _pending.get()
    if prompt is None:
        nonce = secrets.token_urlsafe(32)
        now = monotonic()
        prompt = _Prompt(
            site,
            secrets.token_hex(16),
            get_settings().profile,
            digest,
            datetime.now(UTC),
            now + wait_seconds,
        )
        with _lock:
            for key in [k for k, p in _prompts.items() if p.deadline <= now]:
                del _prompts[key]
            if len(_prompts) >= _MAX_PROMPTS:
                del _prompts[next(iter(_prompts))]
            _prompts[nonce] = prompt
        MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="requested").inc()
        raise DirectInputRequiredError(
            InputRequiredResult(
                input_requests={prompt.input_id: request}, request_state=nonce
            )
        )
    if prompt.site != site or prompt.digest != digest:
        raise _mismatch()
    _pending.set(None)
    reply = (ctx.input_responses or {}).get(prompt.input_id)
    if isinstance(reply, ElicitResult):
        if reply.action != "accept":
            MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="answered").inc()
            return DeclinedElicitation()
        try:
            result = handle_elicit_accept(config, reply.content)
        except ValueError:
            pass
        else:
            MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="answered").inc()
            return result
    MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="invalid_response").inc()
    raise UserError(
        "The prompt returned no valid answer.",
        code=error_codes.MUTATION_CONFIRMATION_DECLINED,
        details={"reason": "invalid_response"},
    )
