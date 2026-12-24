"""Shared MCP elicitation primitives."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from enum import Enum
from typing import TYPE_CHECKING, Any

from fastmcp.server.dependencies import get_context
from fastmcp.server.elicitation import (
    AcceptedElicitation,
    CancelledElicitation,
    DeclinedElicitation,
    ScalarElicitationType,
)
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
from pydantic import ConfigDict, Field, StrictBool
from pydantic.dataclasses import dataclass

from moneybin import error_codes
from moneybin.config import DEFAULT_ELICITATION_WAIT_SECONDS, get_settings
from moneybin.errors import UserError
from moneybin.mcp.decorator import excluded_from_tool_deadline
from moneybin.mcp.direct_input import direct_form, supports_direct_input
from moneybin.metrics.registry import MCP_ELICITATIONS_TOTAL

if TYPE_CHECKING:
    from fastmcp.server.context import Context


def _form_schema(schema: dict[str, Any]) -> None:
    # Strict clients accept only type, properties and required on the wire.
    # Pydantic still rejects extra fields when validating the response.
    for key in ("additionalProperties", "title", "description"):
        schema.pop(key, None)


FORM_CONFIG = ConfigDict(extra="forbid", json_schema_extra=_form_schema)


@dataclass(config=FORM_CONFIG)
class InferenceAnswer(ScalarElicitationType[bool]):
    """FastMCP unwraps the scalar only after validating the whole form."""

    value: StrictBool = Field(
        title="Confirm inferred financial behavior",
        description="Select true only after reviewing the inference and affected data.",
    )


class PromptFailure(Enum):
    """A failed request or malformed reply, distinct from a person's refusal."""

    INVALID_RESPONSE = "invalid_response"
    ERROR = "error"


def explicitly_confirmed(
    result: AcceptedElicitation[Any] | DeclinedElicitation | CancelledElicitation,
) -> bool:
    """FastMCP unwraps ScalarElicitationType to its validated primitive."""
    return isinstance(result, AcceptedElicitation) and result.data is True


def supports_elicitation(ctx: Context) -> bool:
    """Check this request's form mode and server-to-client channel."""
    request = ctx.request_context
    if request is None or ctx.is_background_task:
        return False
    session = ctx.session
    if (
        request.protocol_version in MODERN_PROTOCOL_VERSIONS
        or not session.can_send_request
    ):
        return False
    capabilities = session.client_capabilities
    form = capabilities.elicitation if capabilities is not None else None
    # The SDK's check_client_capability also matches URL-only clients.
    # A legacy empty elicitation object explicitly means form support.
    return form is not None and (form.form is not None or not form.model_fields_set)


def record_unavailable(ctx: Context | None, *, site: str) -> None:
    """Separate a missing request from a connected client without forms."""
    outcome = (
        "no_session" if ctx is None or ctx.request_context is None else "unsupported"
    )
    MCP_ELICITATIONS_TOTAL.labels(site=site, outcome=outcome).inc()


def elicitation_wait_seconds() -> float:
    """Read the configured human-answer budget. Indirected for monkeypatching."""
    try:
        return get_settings().mcp.elicitation_wait_seconds
    except RuntimeError:
        return DEFAULT_ELICITATION_WAIT_SECONDS


async def elicit_bounded[T](
    elicitation: Awaitable[T], *, site: str
) -> T | PromptFailure | None:
    """Await one elicitation, bounded by the human-answer budget.

    Takes the ``ctx.elicit(...)`` coroutine itself so the caller keeps its
    precise result type. Returns ``None`` — never a real elicitation result —
    when nobody answered in time, so every caller must choose its own degraded
    path instead of inheriting a default. The tool's wall-clock cap is paused
    for the wait; see ``excluded_from_tool_deadline`` for why a human's
    deliberation is not machine work.

    ``site`` labels the counter. It is required rather than defaulted because
    every call site degrades differently — refusal, setup envelope — and
    one unlabelled bucket would hide which of them the misses came from.
    """
    MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="requested").inc()
    try:
        with excluded_from_tool_deadline():
            result = await asyncio.wait_for(elicitation, elicitation_wait_seconds())
    except TimeoutError:
        MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="timeout").inc()
        return None
    except ValueError:
        MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="invalid_response").inc()
        return PromptFailure.INVALID_RESPONSE
    except Exception:  # SDK and transport errors can contain the form or the answer.
        MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="error").inc()
        return PromptFailure.ERROR
    MCP_ELICITATIONS_TOTAL.labels(site=site, outcome="answered").inc()
    return result


async def elicit_form(
    ctx: Context,
    message: str,
    *,
    response_type: type[Any],
    site: str,
    binding: bytes,
) -> (
    AcceptedElicitation[Any]
    | DeclinedElicitation
    | CancelledElicitation
    | PromptFailure
    | None
):
    """Use one form definition across the two MCP request lifecycles."""
    if supports_direct_input(ctx):
        return direct_form(
            ctx,
            message,
            response_type=response_type,
            site=site,
            binding=binding,
            wait_seconds=elicitation_wait_seconds(),
        )
    return await elicit_bounded(
        ctx.elicit(message, response_type=response_type), site=site
    )


def _confirmation_unavailable(
    *,
    subject: str,
    unchanged: str,
    cli_equivalent: str,
    details: dict[str, str],
    reason: str,
    detail: str,
) -> UserError:
    """Build the structured refusal for an ungranted inference."""
    return UserError(
        f"{subject} needs explicit confirmation and {detail}. Nothing was "
        f"written; {unchanged}.",
        code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        hint=f"Accept it from a terminal instead: `{cli_equivalent}`",
        details={**details, "reason": reason},
    )


async def confirm_or_raise(
    message: str,
    *,
    subject: str,
    unchanged: str,
    cli_equivalent: str,
    details: dict[str, str],
) -> None:
    """Obtain explicit human agreement for an inferred financial behavior."""
    try:
        ctx = get_context()
    except RuntimeError as exc:
        record_unavailable(None, site="confirm_or_raise")
        raise _confirmation_unavailable(
            subject=subject,
            unchanged=unchanged,
            cli_equivalent=cli_equivalent,
            details=details,
            reason="no_session",
            detail="there is no active MCP session to ask",
        ) from exc
    if not supports_elicitation(ctx):
        if supports_direct_input(ctx):
            MCP_ELICITATIONS_TOTAL.labels(
                site="confirm_or_raise", outcome="unsafe_retry"
            ).inc()
            raise UserError(
                f"{subject} needs explicit confirmation. Answering a form here "
                f"would repeat the connection attempt. MoneyBin stopped before "
                f"applying the sign change and {unchanged}.",
                code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                hint=f"If you approve the sign change, run `{cli_equivalent}` in a terminal.",
                details={**details, "reason": "unsafe_retry"},
            )
        record_unavailable(ctx, site="confirm_or_raise")
        raise _confirmation_unavailable(
            subject=subject,
            unchanged=unchanged,
            cli_equivalent=cli_equivalent,
            details=details,
            reason="client_unsupported",
            detail="this client cannot prompt you (no elicitation)",
        )
    result = await elicit_bounded(
        ctx.elicit(message, response_type=InferenceAnswer),
        site="confirm_or_raise",
    )
    if result is None:
        raise _confirmation_unavailable(
            subject=subject,
            unchanged=unchanged,
            cli_equivalent=cli_equivalent,
            details=details,
            reason="timeout",
            detail="nobody answered the prompt in time",
        )
    if isinstance(result, PromptFailure):
        raise _confirmation_unavailable(
            subject=subject,
            unchanged=unchanged,
            cli_equivalent=cli_equivalent,
            details=details,
            reason=result.value,
            detail="the prompt returned no valid answer",
        )
    if not explicitly_confirmed(result):
        raise _confirmation_unavailable(
            subject=subject,
            unchanged=unchanged,
            cli_equivalent=cli_equivalent,
            details=details,
            reason="declined",
            detail="the confirmation was declined or cancelled",
        )
