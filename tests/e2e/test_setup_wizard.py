"""Launch setup with synthetic profiles and a disposable browser."""

import asyncio
import shutil
import subprocess  # noqa: S404  # run the browser driver with authority on stdin
from concurrent.futures import Future
from pathlib import Path

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.setup_http import launch_setup
from moneybin.utils.user_config import generate_profile_config
from tests.e2e.conftest import run_cli
from tests.moneybin.test_setup_http.test_guided import OfflineSetup

pytestmark = pytest.mark.e2e


def test_setup_refuses_unregistered_profile(tmp_path: Path) -> None:
    result = run_cli(
        "mcp",
        "remote",
        "setup",
        "--profile",
        "example",
        env={"MONEYBIN_HOME": str(tmp_path)},
        timeout=15,
    )
    assert result.exit_code == 1
    assert "moneybin profile create" in result.stderr
    assert not (tmp_path / "profiles" / "example").exists()


@pytest.mark.parametrize("assistant", ["claude", "chatgpt"])
@pytest.mark.parametrize(
    "mode",
    [
        "local",
        "snapshot",
        "live",
        "guided",
        "guided-expiry",
        "guided-session",
        "configured",
    ],
)
def test_browser_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, assistant: str, mode: str
) -> None:
    """Requires Node with Playwright (local or NODE_PATH) and Chromium."""
    node = shutil.which("node")
    if (
        not node
        or subprocess.run(  # noqa: S603  # probe optional Node package
            [node, "-e", "require.resolve('playwright')"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).returncode
    ):
        pytest.skip("Install Playwright and Chromium for browser checks")

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    directory = tmp_path / "profiles" / "example"
    generate_profile_config(directory, "example")
    driver = Path(__file__).with_name("setup_wizard.cjs")
    finished: Future[int] = Future()

    def browser(url: str) -> bool:
        result = subprocess.run(  # noqa: S603  # local browser test with synthetic data
            [node, str(driver), assistant, mode],
            input=url,
            text=True,
            timeout=25,
        )
        finished.set_result(result.returncode)
        return result.returncode == 0

    if mode == "configured":
        setup = OfflineSetup()
        setup.enrolled = setup.identity = setup.published = setup.running = True
        setup.financial = setup.remember = True

        def configured(profile: str) -> OfflineSetup:
            assert profile == "example"
            return setup

        monkeypatch.setattr("moneybin.cli.commands.mcp_setup.open_browser", browser)
        monkeypatch.setattr("moneybin.cli.commands.mcp_setup.live_setup", configured)
        result = CliRunner().invoke(
            app, ["mcp", "remote", "setup", "--profile", "example", "--live"]
        )
        assert result.exit_code == 0, result.output
        assert "completed" in result.stderr and "Nothing installed" not in result.stderr
        assert "prepare" not in setup.calls and "publish" not in setup.calls
        assert setup.approval is not None and setup.running
        assert ("taxonomy.category.present" in setup.approval.operations) == (
            assistant == "claude"
        )
        setup.resume.assert_awaited_once()
    elif mode in ("guided", "guided-expiry", "guided-session"):
        setup = OfflineSetup()
        setup.enrolled = setup.running = True
        setup.remember = mode == "guided-session"
        outcome = asyncio.run(launch_setup(setup.routes(), open_browser=browser))
        assert outcome == ("cancelled" if mode == "guided-expiry" else "completed")
        assert setup.running and setup.approved
        assert setup.unlock.await_count == int(not setup.remember)
        assert setup.resume.await_count == int(setup.remember)
        assert setup.pair is not None
        assert setup.cancelled == [setup.pair[:2]]
    else:
        monkeypatch.setattr("moneybin.cli.commands.mcp_setup.open_browser", browser)
        result = CliRunner().invoke(
            app, ["mcp", "remote", "setup", "--profile", "example"]
        )
        assert result.exit_code == 0, result.output
        assert ("cancelled" if mode == "live" else "completed") in result.stderr.lower()
        assert "127.0.0.1" not in result.output
    assert finished.result(timeout=30) == 0
    assert not (directory / "moneybin.duckdb").exists()
