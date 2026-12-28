"""MCP first-run setup: bootstrap a profile on the first tool call.

When `moneybin mcp serve` boots with no configured profile, the interactive
first-run wizard cannot run — its stdout prompts would corrupt the stdio
JSON-RPC stream (see docs/specs/mcp-first-run-setup.md). Instead, the server
boots unconfigured and this middleware drives setup on the first tool call.
A launcher that already asked for a name (the Claude Desktop bundle's install
screen) passes it in; otherwise an elicitation-capable client is asked, and any
other client receives a single structured `setup_required` envelope.

Only the profile name crosses the LLM context — the encryption key is
generated server-side by `ProfileService.create` and never leaves the host.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from fastmcp.server.elicitation import AcceptedElicitation
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult

from moneybin import error_codes
from moneybin.build_info import get_build_info
from moneybin.config import get_base_dir, set_current_profile
from moneybin.errors import UserError
from moneybin.mcp.elicitation import elicit_bounded, supports_elicitation
from moneybin.observability import setup_observability
from moneybin.protocol.envelope import build_error_envelope
from moneybin.services.profile_service import ProfileExistsError, ProfileService
from moneybin.utils.user_config import normalize_profile_name, set_default_profile

if TYPE_CHECKING:
    import mcp.types as mt
    from fastmcp.server.context import Context

logger = logging.getLogger(__name__)

_ELICIT_PROMPT = (
    "MoneyBin isn't set up yet. What would you like to name your profile? "
    "(For example, your first name — it labels your local data store.) "
    "New profiles use reporting timezone UTC; change it later with "
    "profile_set(reporting_timezone='America/New_York'). Existing profiles keep their saved timezone. "
    "New profiles have no home currency, so set one with "
    "profile_set(home_currency='USD') before importing files that state none."
)
_SETUP_HINT = (
    "Run 'moneybin profile create <name>' in a terminal, then reconnect the MCP server."
)
# A bundle user has no `moneybin` command, so this one names the app's settings.
_LAUNCHER_HINT = (
    "Check the profile name in MoneyBin's settings in this app (in Claude Desktop: "
    "Settings > Extensions > MoneyBin), then turn MoneyBin off and on. "
    "If this message comes back, the reason is in the extension's log."
)


class FirstRunSetupMiddleware(Middleware):
    """Drive first-run profile setup on the first tool call when unconfigured.

    Registered by `mcp serve` only on the no-profile boot path, so a
    configured server never pays for this. After a successful bootstrap the
    instance is marked configured and every later call passes straight
    through.
    """

    def __init__(
        self, *, verbose: bool = False, profile_name: str | None = None
    ) -> None:
        """Initialize the middleware with unconfigured state.

        ``verbose`` mirrors the serve command's --verbose flag so the
        observability re-init during bootstrap preserves the log level the
        operator launched with, rather than silently reverting to the
        profile's configured default.

        ``profile_name`` is the name the user gave the launcher, or None when
        the launcher did not ask. An unusable name falls back to eliciting one.
        """
        super().__init__()
        self._configured = False
        self._verbose = verbose
        self._profile_name = profile_name
        self._hint = _SETUP_HINT if profile_name is None else _LAUNCHER_HINT

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        """Bootstrap a profile on the first call; pass through once configured."""
        if self._configured:
            return await call_next(context)

        name = self._profile_name
        if name is None or not _is_usable(name):
            ctx = context.fastmcp_context
            if ctx is None or not supports_elicitation(ctx):
                return _setup_required_result(self._hint)
            name = await _elicit_profile_name(ctx)
        if name is None:
            return _setup_required_result(self._hint)

        try:
            _bootstrap_profile(name, verbose=self._verbose)
        except Exception:  # middleware must not raise; bootstrap touches DB/keychain/FS
            logger.error(
                "First-run profile bootstrap failed; returning setup envelope",
                exc_info=True,
            )
            return _setup_required_result(self._hint)
        self._configured = True
        logger.info("First-run setup complete; profile configured in-process")
        return await call_next(context)


def _is_usable(name: str) -> bool:
    """Whether ``name`` normalizes to a profile name."""
    try:
        normalize_profile_name(name)
    except ValueError:
        return False
    return True


async def _elicit_profile_name(ctx: Context) -> str | None:
    """Elicit a valid profile name, retrying once on an invalid answer.

    Returns the raw accepted name (un-normalized) or None if the user
    declined/cancelled, never answered, or gave two invalid answers.
    """
    for attempt in range(2):
        message = (
            _ELICIT_PROMPT
            if attempt == 0
            else (
                "That name has no usable letters or numbers. "
                "Please enter a name like 'brandon'."
            )
        )
        # None covers both a declined answer and one that never arrived; the
        # caller returns the setup-required envelope either way.
        result = await elicit_bounded(
            ctx.elicit(message, response_type=str), site="first_run_profile"
        )
        if not isinstance(result, AcceptedElicitation):
            return None
        if _is_usable(result.data):
            return result.data
    return None


def _bootstrap_profile(name: str, *, verbose: bool = False) -> None:
    """Create-or-adopt the profile and activate it in-process and on disk."""
    normalized = normalize_profile_name(name)
    try:
        ProfileService().create(normalized)
    except ProfileExistsError:
        logger.info("First-run name matches an existing profile; adopting it")
    set_default_profile(normalized)
    set_current_profile(normalized)
    setup_observability(stream="mcp", verbose=verbose, profile=normalized)


def _setup_required_result(hint: str) -> ToolResult:
    """Build the structured 'no profile yet' envelope when setup cannot run.

    Every tool is unavailable in this state, ``system_status`` included, so the
    error itself says which build is running and where it looks for profiles.
    """
    build = get_build_info()
    data_directory = get_base_dir()
    if data_directory.is_relative_to(home := Path.home()):
        # The home folder's name is usually the user's, and the AI host reads this.
        data_directory = "~" / data_directory.relative_to(home)
    envelope = build_error_envelope(
        error=UserError(
            "MoneyBin has no profile configured yet.",
            code=error_codes.INFRA_SETUP_REQUIRED,
            hint=hint,
            details={
                "version": build.version,
                "revision": build.revision,
                "data_directory": str(data_directory),
            },
        ),
        sensitivity="low",
    )
    return ToolResult(
        content=envelope.to_json(),
        structured_content=envelope.to_dict(),
    )
