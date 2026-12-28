"""Keep remote security audit receipts inside each synthetic test directory."""

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _synthetic_remote_privacy_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "privacy-events"
    directory.mkdir()
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: directory
    )
    monkeypatch.setattr("moneybin.mcp.remote.observability._DENIAL_AUDIT_LAST", {})
