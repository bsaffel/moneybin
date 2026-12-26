"""Unit tests for MCP first-run setup middleware."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastmcp.server.elicitation import (
    AcceptedElicitation,
    DeclinedElicitation,
)
from fastmcp.tools import ToolResult
from mcp.types import ClientCapabilities

from moneybin import error_codes
from moneybin.build_info import get_build_info
from moneybin.mcp.first_run import FirstRunSetupMiddleware
from moneybin.services.profile_service import ProfileExistsError


def _fake_ctx(*, supports_elicit: bool, elicit_result: Any = None) -> MagicMock:
    """Build a fake fastmcp Context with session + elicit wired."""
    ctx = MagicMock()
    ctx.is_background_task = False
    ctx.session.client_capabilities = ClientCapabilities.model_validate({
        "elicitation": {} if supports_elicit else None
    })
    ctx.elicit = AsyncMock(return_value=elicit_result)
    return ctx


def _fake_mw_context(ctx: MagicMock | None) -> MagicMock:
    """Build a fake MiddlewareContext carrying fastmcp_context."""
    mw_context = MagicMock()
    mw_context.fastmcp_context = ctx
    mw_context.message.name = "accounts_summary"
    return mw_context


@pytest.mark.asyncio
async def test_passthrough_when_already_configured() -> None:
    """Once configured, the middleware does not elicit; it calls through."""
    mw = FirstRunSetupMiddleware()
    mw._configured = True  # pyright: ignore[reportPrivateUsage]
    call_next = AsyncMock(return_value="tool-result")
    ctx = _fake_ctx(supports_elicit=False)

    result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    assert result == "tool-result"
    call_next.assert_awaited_once()
    ctx.elicit.assert_not_called()


@pytest.mark.asyncio
async def test_setup_envelope_when_elicitation_unsupported() -> None:
    """Tools-only client gets the setup_required envelope, no call_next."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()
    ctx = _fake_ctx(supports_elicit=False)

    result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )
    call_next.assert_not_called()


@pytest.mark.asyncio
async def test_setup_envelope_when_ctx_is_none() -> None:
    """No fastmcp_context (ctx is None) returns the envelope, no call_next."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()

    result = await mw.on_call_tool(_fake_mw_context(None), call_next)

    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )
    call_next.assert_not_called()


@pytest.mark.asyncio
async def test_bootstrap_and_proceed_on_accept() -> None:
    """Elicit-accept with a valid name creates the profile and proceeds."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock(return_value="tool-result")
    ctx = _fake_ctx(
        supports_elicit=True,
        elicit_result=AcceptedElicitation(data="Brandon"),
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    boot.assert_called_once_with("Brandon", verbose=False)
    call_next.assert_awaited_once()
    assert result == "tool-result"
    assert mw._configured is True  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_verbose_flag_threads_to_bootstrap() -> None:
    """The serve --verbose flag is preserved through the bootstrap re-init."""
    mw = FirstRunSetupMiddleware(verbose=True)
    call_next = AsyncMock(return_value="ok")
    ctx = _fake_ctx(
        supports_elicit=True,
        elicit_result=AcceptedElicitation(data="Brandon"),
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    boot.assert_called_once_with("Brandon", verbose=True)


@pytest.mark.asyncio
async def test_setup_envelope_on_decline() -> None:
    """Declining the elicitation returns the envelope, no bootstrap."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()
    ctx = _fake_ctx(
        supports_elicit=True,
        elicit_result=DeclinedElicitation(),
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    boot.assert_not_called()
    call_next.assert_not_called()
    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )


@pytest.mark.asyncio
async def test_setup_envelope_when_nobody_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unanswered setup prompt returns the envelope instead of hanging."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()

    async def answers_too_late(
        *_args: object, **_kwargs: object
    ) -> AcceptedElicitation[str]:
        await asyncio.sleep(1.0)
        return AcceptedElicitation(data="brandon")

    ctx = _fake_ctx(supports_elicit=True)
    ctx.elicit = AsyncMock(side_effect=answers_too_late)
    monkeypatch.setattr(
        "moneybin.mcp.elicitation.elicitation_wait_seconds", lambda: 0.05
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    boot.assert_not_called()
    call_next.assert_not_called()
    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )


@pytest.mark.asyncio
async def test_invalid_name_retries_once_then_succeeds() -> None:
    """A blank first answer re-elicits once; the valid second answer proceeds."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock(return_value="ok")
    ctx = _fake_ctx(supports_elicit=True)
    ctx.elicit = AsyncMock(
        side_effect=[
            AcceptedElicitation(data="   "),  # invalid → ValueError
            AcceptedElicitation(data="Brandon"),  # valid
        ]
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    assert ctx.elicit.await_count == 2
    boot.assert_called_once_with("Brandon", verbose=False)
    assert result == "ok"


@pytest.mark.asyncio
async def test_two_invalid_names_returns_envelope() -> None:
    """Two invalid answers exhaust the single retry and return the envelope."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()
    ctx = _fake_ctx(supports_elicit=True)
    ctx.elicit = AsyncMock(
        side_effect=[
            AcceptedElicitation(data="   "),  # invalid → ValueError
            AcceptedElicitation(data="!!!"),  # invalid → ValueError (no usable chars)
        ]
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    assert ctx.elicit.await_count == 2
    boot.assert_not_called()
    call_next.assert_not_called()
    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )


@pytest.mark.asyncio
async def test_setup_envelope_when_bootstrap_raises() -> None:
    """A bootstrap failure (DB/FS error) returns the envelope, stays unconfigured."""
    mw = FirstRunSetupMiddleware()
    call_next = AsyncMock()
    ctx = _fake_ctx(
        supports_elicit=True,
        elicit_result=AcceptedElicitation(data="Brandon"),
    )

    with patch(
        "moneybin.mcp.first_run._bootstrap_profile",
        side_effect=OSError("disk full"),
    ):
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    assert isinstance(result, ToolResult)
    assert result.structured_content is not None
    assert (
        result.structured_content["error"]["code"] == error_codes.INFRA_SETUP_REQUIRED
    )
    call_next.assert_not_called()
    # Stays unconfigured so the next call retries setup (transient failures self-heal).
    assert mw._configured is False  # pyright: ignore[reportPrivateUsage]


def test_bootstrap_adopts_existing_profile_on_collision() -> None:
    """A name that already exists is adopted, not errored."""
    from moneybin.mcp.first_run import (
        _bootstrap_profile,  # pyright: ignore[reportPrivateUsage]
    )

    with (
        patch("moneybin.mcp.first_run.ProfileService") as svc,
        patch("moneybin.mcp.first_run.set_default_profile") as set_default,
        patch("moneybin.mcp.first_run.set_current_profile") as set_current,
        patch("moneybin.mcp.first_run.setup_observability"),
    ):
        svc.return_value.create.side_effect = ProfileExistsError("brandon exists")
        _bootstrap_profile("Brandon")

    set_default.assert_called_once_with("brandon")
    set_current.assert_called_once_with("brandon")


def test_bootstrap_creates_and_activates_profile() -> None:
    """Happy path: create, write config, set in-process profile."""
    from moneybin.mcp.first_run import (
        _bootstrap_profile,  # pyright: ignore[reportPrivateUsage]
    )

    with (
        patch("moneybin.mcp.first_run.ProfileService") as svc,
        patch("moneybin.mcp.first_run.set_default_profile") as set_default,
        patch("moneybin.mcp.first_run.set_current_profile") as set_current,
        patch("moneybin.mcp.first_run.setup_observability") as obs,
    ):
        _bootstrap_profile("Brandon")

    svc.return_value.create.assert_called_once_with("brandon")
    set_default.assert_called_once_with("brandon")
    set_current.assert_called_once_with("brandon")
    obs.assert_called_once_with(stream="mcp", verbose=False, profile="brandon")


def test_unconfigured_predicate(monkeypatch: pytest.MonkeyPatch) -> None:
    """_is_unconfigured is True only with no flag, no env, no active_profile."""
    from moneybin.cli.commands.mcp import (
        _is_unconfigured,  # pyright: ignore[reportPrivateUsage]
    )

    monkeypatch.delenv("MONEYBIN_PROFILE", raising=False)
    with (
        patch("moneybin.cli.commands.mcp._flags") as flags,
        patch("moneybin.cli.commands.mcp.get_default_profile", return_value=None),
    ):
        flags.profile = None
        assert _is_unconfigured() is True
        flags.profile = "brandon"
        assert _is_unconfigured() is False

    monkeypatch.setenv("MONEYBIN_PROFILE", "alice")
    with (
        patch("moneybin.cli.commands.mcp._flags") as flags,
        patch("moneybin.cli.commands.mcp.get_default_profile", return_value=None),
    ):
        flags.profile = None
        assert _is_unconfigured() is False

    # No flag, no env, but config.yaml carries an active_profile → configured.
    monkeypatch.delenv("MONEYBIN_PROFILE", raising=False)
    with (
        patch("moneybin.cli.commands.mcp._flags") as flags,
        patch(
            "moneybin.cli.commands.mcp.get_default_profile",
            return_value="default",
        ),
    ):
        flags.profile = None
        assert _is_unconfigured() is False


def test_first_run_discloses_fresh_utc_and_retained_existing_policy() -> None:
    from moneybin.mcp.first_run import _ELICIT_PROMPT  # pyright: ignore[reportPrivateUsage]  # verify the user-visible elicitation contract

    assert "reporting timezone UTC" in _ELICIT_PROMPT
    assert "Existing profiles keep their saved timezone" in _ELICIT_PROMPT


@pytest.mark.asyncio
@pytest.mark.parametrize("supports_elicit", [True, False])
async def test_launcher_name_sets_up_without_a_prompt(supports_elicit: bool) -> None:
    mw = FirstRunSetupMiddleware(profile_name="personal")
    call_next = AsyncMock(return_value="tool-result")
    ctx = _fake_ctx(supports_elicit=supports_elicit)

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), call_next)

    boot.assert_called_once_with("personal", verbose=False)
    ctx.elicit.assert_not_called()
    assert result == "tool-result"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("launcher_name", "names_a_command"), [(None, True), ("", False), ("!!!", False)]
)
async def test_setup_hint_fits_how_the_server_was_launched(
    launcher_name: str | None, names_a_command: bool
) -> None:
    """A bundle user has no `moneybin` command to run."""
    mw = FirstRunSetupMiddleware(profile_name=launcher_name)
    ctx = _fake_ctx(supports_elicit=False)

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        result = await mw.on_call_tool(_fake_mw_context(ctx), AsyncMock())

    boot.assert_not_called()
    assert result.structured_content is not None
    hint = result.structured_content["error"]["hint"]
    assert ("moneybin profile create" in hint) is names_a_command


@pytest.mark.asyncio
async def test_unusable_launcher_name_falls_back_to_a_prompt() -> None:
    mw = FirstRunSetupMiddleware(profile_name="")
    ctx = _fake_ctx(
        supports_elicit=True, elicit_result=AcceptedElicitation(data="Alice")
    )

    with patch("moneybin.mcp.first_run._bootstrap_profile") as boot:
        await mw.on_call_tool(_fake_mw_context(ctx), AsyncMock())

    boot.assert_called_once_with("Alice", verbose=False)


@pytest.mark.asyncio
async def test_setup_error_names_the_build_and_data_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No tool works yet, so the error is the only place to diagnose from."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path / "elsewhere"))

    result = await FirstRunSetupMiddleware().on_call_tool(
        _fake_mw_context(None), AsyncMock()
    )

    assert result.structured_content is not None
    build = get_build_info()
    assert result.structured_content["error"]["details"] == {
        "version": build.version,
        "revision": build.revision,
        "data_directory": "~/elsewhere",
    }
