"""Read-only assistant setup on synthetic profiles."""

import socket
from pathlib import Path
from typing import cast

import pytest

from moneybin.services.assistant_setup import inspect_setup
from moneybin.services.assistant_setup.models import Assistant, LaunchContext, SetupGoal
from moneybin.utils.user_config import generate_profile_config


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Keep the selected profile distinct from an existing default."""

    def unexpected_effect(*args: object, **kwargs: object) -> None:
        pytest.fail("Inspection attempted a connection or launched a program")

    monkeypatch.setattr(socket.socket, "connect", unexpected_effect)
    monkeypatch.setattr("subprocess.Popen", unexpected_effect)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setenv("MONEYBIN_PROFILE", "other")
    generate_profile_config(tmp_path / "profiles" / "other", "other")
    return tmp_path


@pytest.mark.parametrize("installed", [False, True])
@pytest.mark.parametrize(
    ("assistant", "goal", "expected"),
    [
        ("claude", "local", "claude-desktop"),
        ("chatgpt", "local", "chatgpt-desktop"),
        ("claude", "snapshot", "export_review"),
        ("chatgpt", "snapshot", "export_review"),
        ("claude", "live", None),
        ("chatgpt", "live", None),
    ],
)
def test_registered_profile_handoffs(
    home: Path,
    assistant: Assistant,
    goal: SetupGoal,
    expected: str | None,
    installed: bool,
) -> None:
    config = generate_profile_config(home / "profiles" / "test-profile", "test-profile")
    contents = config.read_bytes()
    if installed:
        apps = home / "Applications"
        (apps / "Claude.app").mkdir(parents=True)
        (apps / "ChatGPT.app").mkdir()
    before = set(home.rglob("*"))
    inspection = inspect_setup(
        profile="Test Profile", assistant=assistant, goal=goal, launch_context="cli"
    )

    assert inspection.profile == "test-profile"
    assert inspection.assistant == assistant
    assert inspection.goal == goal
    assert inspection.launch_context == "cli"
    assert inspection.handoff == expected
    checks = {check.code: check for check in inspection.checks}
    assert checks["profile"].result == "pass"
    assert checks["profile"].evidence == "registration"
    assert checks["harness"].result == "unknown"
    assert checks["account_eligibility"].result == "unknown"
    if goal == "snapshot":
        assert checks["capture"].result == "unknown"
        assert checks["capture"].remedy == "review_export"
    if goal == "live":
        assert checks["live"].result == "blocked"
        assert checks["live"].remedy == "choose_local_or_snapshot"
    assert set(home.rglob("*")) == before
    assert config.read_bytes() == contents


@pytest.mark.parametrize("goal", ["local", "snapshot", "live"])
@pytest.mark.parametrize("bare", [False, True])
def test_unregistered_profile_never_falls_back_or_initializes(
    home: Path, goal: SetupGoal, bare: bool
) -> None:
    profile = home / "profiles" / "selected"
    if bare:
        profile.mkdir()
        (profile / "moneybin.duckdb").write_bytes(b"untouched")
    inspection = inspect_setup(
        profile="selected", assistant="claude", goal=goal, launch_context="harness"
    )

    assert inspection.profile == "selected"
    assert inspection.launch_context == "harness"
    assert inspection.handoff is None
    check = next(c for c in inspection.checks if c.code == "profile")
    assert check.result == "blocked"
    assert check.remedy == ("complete_registration" if bare else "complete_first_run")
    if bare:
        assert list(profile.iterdir()) == [profile / "moneybin.duckdb"]
        assert (profile / "moneybin.duckdb").read_bytes() == b"untouched"
    else:
        assert not profile.exists()


@pytest.mark.parametrize(
    ("profile", "assistant", "goal", "context"),
    [
        ("../other", "claude", "local", "cli"),
        ("other", "unlisted", "local", "cli"),
        ("other", "unlisted", "snapshot", "cli"),
        ("other", "claude", "upload", "cli"),
        ("other", "claude", "local", "unlisted"),
    ],
)
@pytest.mark.usefixtures("home")
def test_unsupported_input_cannot_select_a_handoff(
    profile: str, assistant: str, goal: str, context: str
) -> None:
    with pytest.raises(ValueError):
        inspect_setup(
            profile=profile,
            assistant=cast(Assistant, assistant),
            goal=cast(SetupGoal, goal),
            launch_context=cast(LaunchContext, context),
        )
