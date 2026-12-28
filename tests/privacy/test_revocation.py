"""Profile-bound proof that remote access was durably withdrawn."""

import pytest

from moneybin.config import clear_settings_cache, get_settings, set_current_profile
from moneybin.errors import UserError


@pytest.fixture(autouse=True)
def _reset_settings():
    clear_settings_cache()
    set_current_profile("test")
    yield
    clear_settings_cache()


def test_withdrawal_requires_exact_profile_and_scoped_receipt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.privacy.revocation import (
        RemoteWithdrawalReceipt,
        bind_remote_withdrawal,
        require_remote_withdrawal,
    )

    monkeypatch.setenv(
        "MONEYBIN_MCP__REMOTE__RESOURCE_URL", "https://mcp.example.com/mcp"
    )
    clear_settings_cache()
    set_current_profile("test")
    with pytest.raises(UserError):
        require_remote_withdrawal("test")
    for receipt in (
        RemoteWithdrawalReceipt(profile="other", withdrawn=True),
        RemoteWithdrawalReceipt(profile="test", withdrawn=False),
    ):
        with bind_remote_withdrawal(receipt), pytest.raises(UserError):
            require_remote_withdrawal("test")
    with bind_remote_withdrawal(
        RemoteWithdrawalReceipt(profile="test", withdrawn=True)
    ):
        require_remote_withdrawal("test")
        with pytest.raises(UserError):
            require_remote_withdrawal("other")
    with pytest.raises(UserError):
        require_remote_withdrawal("test")
    assert not get_settings().mcp.remote.enabled


def test_unconfigured_remote_needs_no_receipt() -> None:
    from moneybin.privacy.revocation import require_remote_withdrawal

    require_remote_withdrawal(get_settings().profile)
    with pytest.raises(UserError):
        require_remote_withdrawal("another-profile")
