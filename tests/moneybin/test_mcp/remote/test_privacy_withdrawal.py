"""Local MCP withdrawal confirms owner intent before opening the ledger."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig, get_settings
from moneybin.errors import UserError
from moneybin.mcp.tools import privacy
from moneybin.privacy.revocation import RemoteWithdrawalReceipt

pytestmark = pytest.mark.unit


def configured(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    settings = get_settings()
    remote = RemoteMCPConfig(state_dir=tmp_path / "remote")
    updated = settings.model_copy(
        update={
            "mcp": settings.mcp.model_copy(update={"remote": remote}),
            "ai": settings.ai.model_copy(update={"default_backend": "anthropic"}),
        }
    )
    monkeypatch.setattr(privacy, "get_settings", lambda: updated)
    monkeypatch.setattr(
        "moneybin.services.consent_service.get_settings", lambda: updated
    )


async def test_remote_recipient_withdrawal_binds_the_app_before_ledger_access(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    confirm = AsyncMock(return_value=Mock())
    receipt = RemoteWithdrawalReceipt(privacy.get_settings().profile, True)
    withdraw = AsyncMock(return_value=receipt)
    monkeypatch.setattr(privacy, "grant_confirmation_or_raise", confirm)
    monkeypatch.setattr(privacy, "withdraw_remote_access", withdraw)
    preview = Mock(side_effect=UserError("Locked", code="database_locked"))
    monkeypatch.setattr(privacy, "_preview_consent_targets", preview)

    response = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked", backend=" remote:claude-ai "
    )

    confirm.assert_awaited_once()
    kwargs = confirm.call_args.kwargs
    assert kwargs["binding"].arguments["backend"] == "remote:claude-ai"
    assert kwargs["elicitation_only"] is True
    assert "--recipient claude-ai" in kwargs["cli_equivalent"]
    withdraw.assert_awaited_once()
    preview.assert_called_once()
    assert response.error is not None
    assert "Remote access withdrawn" in response.error.message


async def test_owner_confirmation_precedes_withdrawal_and_database(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    confirm = AsyncMock(
        side_effect=UserError(
            "Declined", code=error_codes.MUTATION_CONFIRMATION_DECLINED
        )
    )
    preview = Mock(side_effect=AssertionError("Ledger opened before confirmation"))
    monkeypatch.setattr(privacy, "grant_confirmation_or_raise", confirm)
    monkeypatch.setattr(privacy, "_preview_consent_targets", preview)
    response = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked"
    )
    assert response.error is not None
    assert response.error.code == error_codes.MUTATION_CONFIRMATION_DECLINED
    confirm.assert_awaited_once()
    assert confirm.call_args.kwargs["elicitation_only"] is True
    preview.assert_not_called()


async def test_withdrawal_failure_never_opens_ledger(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    monkeypatch.setattr(
        privacy, "grant_confirmation_or_raise", AsyncMock(return_value=Mock())
    )
    withdraw = AsyncMock(
        side_effect=UserError(
            "Withdrawal unavailable", code=error_codes.INFRA_SETUP_REQUIRED
        )
    )
    monkeypatch.setattr(privacy, "withdraw_remote_access", withdraw, raising=False)
    preview = Mock(side_effect=AssertionError("Ledger opened after failed withdrawal"))
    monkeypatch.setattr(privacy, "_preview_consent_targets", preview)
    response = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked"
    )
    assert response.error is not None
    assert response.error.code == error_codes.INFRA_SETUP_REQUIRED
    withdraw.assert_awaited_once()
    preview.assert_not_called()


async def test_database_failure_reports_remote_already_withdrawn(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    monkeypatch.setattr(
        privacy, "grant_confirmation_or_raise", AsyncMock(return_value=Mock())
    )
    profile = privacy.get_settings().profile
    monkeypatch.setattr(
        privacy,
        "withdraw_remote_access",
        AsyncMock(return_value=RemoteWithdrawalReceipt(profile, True)),
        raising=False,
    )
    monkeypatch.setattr(
        privacy,
        "_preview_consent_targets",
        Mock(side_effect=RuntimeError("sensitive backend failure")),
    )
    response = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked"
    )
    assert response.error is not None
    assert "Remote access withdrawn" in response.error.message
    assert "sensitive backend failure" not in response.error.message


async def test_ledger_confirmation_token_is_preserved_after_withdrawal(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    monkeypatch.setattr(
        privacy, "grant_confirmation_or_raise", AsyncMock(return_value=Mock())
    )
    profile = privacy.get_settings().profile
    monkeypatch.setattr(
        privacy,
        "withdraw_remote_access",
        AsyncMock(return_value=RemoteWithdrawalReceipt(profile, True)),
        raising=False,
    )
    monkeypatch.setattr(
        privacy,
        "_preview_consent_targets",
        Mock(
            side_effect=UserError(
                "Confirm ledger change",
                code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                details={"confirmation_token": "synthetic-token"},
            )
        ),
    )
    response = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked"
    )
    assert response.error is not None
    assert response.error.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert response.error.details["confirmation_token"] == "synthetic-token"  # noqa: S105 # Fixed synthetic receipt.
    assert "Remote access withdrawn" in response.error.message


async def test_timeout_preserves_withdrawal_outcome_and_cancellation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    monkeypatch.setattr(
        privacy, "grant_confirmation_or_raise", AsyncMock(return_value=Mock())
    )
    receipt = RemoteWithdrawalReceipt(privacy.get_settings().profile, True)
    monkeypatch.setattr(
        privacy, "withdraw_remote_access", AsyncMock(return_value=receipt)
    )
    cancelled = asyncio.Event()

    async def ledger(*_: object) -> None:
        try:
            await asyncio.sleep(60)
        finally:
            cancelled.set()

    monkeypatch.setattr(privacy, "_set_consent_targets", ledger)
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.01)
    result = await privacy.privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="revoked"
    )
    assert cancelled.is_set()
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TIMED_OUT
    assert result.error.details["remote_access_withdrawn"] is True
    assert "Remote access withdrawn" in result.error.message


async def test_client_cancellation_after_withdrawal_still_propagates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured(monkeypatch, tmp_path)
    monkeypatch.setattr(
        privacy, "grant_confirmation_or_raise", AsyncMock(return_value=Mock())
    )
    receipt = RemoteWithdrawalReceipt(privacy.get_settings().profile, True)
    monkeypatch.setattr(
        privacy, "withdraw_remote_access", AsyncMock(return_value=receipt)
    )
    entered = asyncio.Event()

    async def ledger(*_: object) -> None:
        entered.set()
        await asyncio.sleep(60)

    monkeypatch.setattr(privacy, "_set_consent_targets", ledger)
    task = asyncio.create_task(
        privacy.privacy_consent_set_coarse(
            categories=["mcp-data-sharing"], state="revoked"
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
@pytest.mark.parametrize("surface", ["service", "mcp", "offline", "removed"])
async def test_cleared_or_remapped_owner_refuses_before_ledger_or_auth_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, surface: str
) -> None:
    from moneybin.config import MoneyBinSettings
    from moneybin.services.remote_access.control import LocalControlError
    from moneybin.services.remote_access.state import RemoteStateStore
    from moneybin.services.remote_access.supervisor import ProfileOwnership
    from moneybin.services.remote_access.withdrawal import (
        RemoteWithdrawalError,
        revoke_remote_access,
        withdraw_remote_access,
    )

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alpha"
    profile.mkdir(parents=True, mode=0o700)
    settings = MoneyBinSettings(profile="alpha")
    monkeypatch.setattr(privacy, "get_settings", lambda: settings)
    monkeypatch.setattr(
        privacy,
        "_preview_consent_targets",
        Mock(side_effect=AssertionError("ledger opened")),
    )
    monkeypatch.setattr(
        RemoteStateStore, "open", AsyncMock(side_effect=AssertionError("auth opened"))
    )
    with ProfileOwnership(tmp_path / "state-a", profile_dir=profile):
        if surface == "removed":
            profile.rmdir()
        if surface in {"service", "removed"}:
            with pytest.raises(RemoteWithdrawalError):
                await withdraw_remote_access("alpha", RemoteMCPConfig())
        elif surface == "offline":
            remote = RemoteMCPConfig(
                resource_url="https://resource.example.test/mcp",
                identity_issuer="https://identity.example.test",
                owner_subject="synthetic-owner",
                state_dir=profile / "state-b",
            )
            (profile / "state-b").mkdir(mode=0o700)
            with pytest.raises(LocalControlError):
                await revoke_remote_access("alpha", remote)
            assert not (profile / "state-b" / "ownership.lock").exists()
        else:
            response = await privacy.privacy_consent_set_coarse(
                categories=["mcp-data-sharing"], state="revoked"
            )
            assert response.error is not None
            assert response.error.code == error_codes.INFRA_SETUP_REQUIRED
