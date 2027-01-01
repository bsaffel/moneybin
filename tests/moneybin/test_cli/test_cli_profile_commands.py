"""Tests for profile CLI commands."""

import json
import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.commands.profile import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols

runner = CliRunner()


@pytest.fixture(autouse=True)
def _interactive_profile_terminal(  # pyright: ignore[reportUnusedFunction]  # pytest autouse fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Profile tests default to the runner's noninteractive text contract."""
    policy = TerminalPolicy(
        output="text",
        interactive=False,
        page=False,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=80,
        height=24,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )

    def get_policy(**_kwargs: object) -> TerminalPolicy:
        return policy

    monkeypatch.setattr("moneybin.cli.commands.profile.get_terminal_policy", get_policy)


def _interactive_policy() -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=False,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=80,
        height=24,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )


class TestProfileCreate:
    """Tests for 'profile create' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_success(self, mock_cls: MagicMock) -> None:
        """Non-TTY default: init_inbox=False (safe for scripts)."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.return_value = Path("/fake/profiles/alice")
        result = runner.invoke(app, ["create", "alice"])
        assert result.exit_code == 0
        mock_svc.create.assert_called_once_with(
            "alice", init_inbox=False, reporting_timezone="UTC", home_currency=None
        )

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_passes_the_home_currency_option(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = "EUR"
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        result = runner.invoke(app, ["create", "alice", "--home-currency", "EUR"])

        assert result.exit_code == 0, result.output
        assert mock_svc.create.call_args.kwargs["home_currency"] == "EUR"
        assert "EUR" in result.stdout
        assert "profile set home_currency" not in result.output

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_without_a_home_currency_says_how_to_set_it(
        self, mock_cls: MagicMock
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        result = runner.invoke(app, ["create", "alice"])

        assert "not set" in result.stdout
        assert "moneybin profile set home_currency" in result.output

    @pytest.mark.parametrize(
        ("suggested", "answers", "expected"),
        [
            ("GBP", "\n", "GBP"),
            ("GBP", "eur\n", "EUR"),
            ("GBP", "euro\nEUR\n", "EUR"),
            (None, "\n", None),
        ],
        ids=["accept", "change", "retry", "skip"],
    )
    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_asks_for_a_home_currency(
        self,
        mock_cls: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
        suggested: str | None,
        answers: str,
        expected: str | None,
    ) -> None:
        monkeypatch.setattr(
            "moneybin.cli.utils.get_terminal_policy", lambda: _interactive_policy()
        )
        monkeypatch.setattr(
            "moneybin.services.profile_settings_service.suggest_home_currency",
            lambda: suggested,
        )
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = expected
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        result = runner.invoke(app, ["create", "alice"], input=answers)

        assert result.exit_code == 0, result.output
        assert mock_svc.create.call_args.kwargs["home_currency"] == expected

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_with_init_inbox_flag(self, mock_cls: MagicMock) -> None:
        """--init-inbox forwards init_inbox=True to the service."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.return_value = Path("/fake/profiles/alice")
        result = runner.invoke(app, ["create", "alice", "--init-inbox"])
        assert result.exit_code == 0
        mock_svc.create.assert_called_once_with(
            "alice", init_inbox=True, reporting_timezone="UTC", home_currency=None
        )

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_with_no_init_inbox_flag(self, mock_cls: MagicMock) -> None:
        """--no-init-inbox forwards init_inbox=False explicitly."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.return_value = Path("/fake/profiles/alice")
        result = runner.invoke(app, ["create", "alice", "--no-init-inbox"])
        assert result.exit_code == 0
        mock_svc.create.assert_called_once_with(
            "alice", init_inbox=False, reporting_timezone="UTC", home_currency=None
        )

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_duplicate_fails(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileExistsError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.side_effect = ProfileExistsError("exists")
        result = runner.invoke(app, ["create", "alice"])
        assert result.exit_code == 1

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_says_completed_when_it_adopts_an_existing_directory(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Adopting a directory that may already hold a database is not "Created".

        `create()` completes an unregistered directory in place, so the command can
        land on a `db init`'d profile holding real data. Reporting that as a fresh
        create would hide the adoption — the user needs to know which of the two
        happened to their data.
        """
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = True  # bare, unregistered directory
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        with caplog.at_level(logging.INFO):
            result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        assert "Profile setup completed" in result.stdout
        assert "Profile created" not in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_says_created_for_a_fresh_profile(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = False
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        with caplog.at_level(logging.INFO):
            result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        assert "Profile created" in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_does_not_claim_to_preserve_a_database_that_never_existed(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Adopting an empty directory initializes a NEW database — say nothing else.

        This is the one message whose job is telling the user what happened to their
        data; asserting a data-safety property about a database that never existed
        would be exactly backwards.
        """
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = True  # bare directory...
        mock_svc.has_database.return_value = False  # ...with nothing in it
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        with caplog.at_level(logging.INFO):
            result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        assert "Profile setup completed" in result.stdout
        assert "preserved" not in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_reports_a_preserved_database_when_one_was_adopted(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = True
        mock_svc.has_database.return_value = True
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        with caplog.at_level(logging.INFO):
            result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        assert "preserved" in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_activates_the_new_profile(self, mock_cls: MagicMock) -> None:
        """The next command runs against the profile just created, not the old one."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = False
        mock_svc.list.return_value = []
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        mock_svc.switch.assert_called_once_with("alice")
        assert "alice (active)" in result.stdout
        assert "Switch back" not in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_create_names_the_way_back_to_the_displaced_profile(
        self, mock_cls: MagicMock
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = False
        mock_svc.list.return_value = [{"name": "demo", "active": True, "path": "/f"}]
        mock_svc.create.return_value = Path("/fake/profiles/alice")

        result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 0
        assert "> Switch back to demo: moneybin profile switch demo" in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_failed_activation_reports_the_created_profile_and_the_fix(
        self, mock_cls: MagicMock
    ) -> None:
        """A read-only user config must not read as a failed create."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = False
        mock_svc.list.return_value = [{"name": "demo", "active": True, "path": "/f"}]
        mock_svc.create.return_value = Path("/fake/profiles/alice")
        mock_svc.switch.side_effect = PermissionError(13, "Permission denied")

        result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 1
        assert "Profile created" in result.stdout
        assert "(active)" not in result.stdout
        assert "Switch back" not in result.stdout
        assert "was created but could not be made active" in result.stderr
        assert "active profile is still demo" in result.stderr
        assert "moneybin profile switch alice" in result.stderr

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_failed_create_does_not_activate(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileExistsError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.create.side_effect = ProfileExistsError("exists")

        result = runner.invoke(app, ["create", "alice"])

        assert result.exit_code == 1
        mock_svc.switch.assert_not_called()

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_inbox_receipt_names_the_root_it_used_and_every_folder(
        self, mock_cls: MagicMock
    ) -> None:
        """Not a hardcoded ~/Documents path: MONEYBIN_IMPORT___INBOX_ROOT moves it."""
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.exists.return_value = False
        mock_svc.list.return_value = []
        mock_svc.create.return_value = Path("/fake/profiles/alice")
        mock_svc.inbox_root.return_value = Path("/custom/inbox-root/alice")

        result = runner.invoke(app, ["create", "alice", "--init-inbox"])

        assert result.exit_code == 0
        assert "/custom/inbox-root/alice" in result.stdout
        assert "Documents" not in result.stdout
        assert "inbox/, processed/, failed/, pending/" in result.stdout

    def test_init_inbox_help_lists_every_layout_directory(self) -> None:
        from moneybin.services.inbox_service import INBOX_LAYOUT

        result = runner.invoke(app, ["create", "--help"], env={"COLUMNS": "200"})

        assert result.exit_code == 0
        listed = " ".join(result.stdout.split())
        assert "{" + ",".join(INBOX_LAYOUT) + "}" in listed


class TestProfileList:
    """Tests for 'profile list' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_list_profiles(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = [
            {"name": "alice", "active": True, "path": "/fake"},
            {"name": "bob", "active": False, "path": "/fake"},
        ]
        with caplog.at_level(logging.INFO, logger="moneybin.cli.commands.profile"):
            result = runner.invoke(app, ["list"])
        assert result.exit_code == 0
        assert "alice" in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_list_empty(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = []
        with caplog.at_level(logging.INFO, logger="moneybin.cli.commands.profile"):
            result = runner.invoke(app, ["list"])
        assert result.exit_code == 0
        assert "No profiles found" in result.stdout

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_list_marks_active(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = [
            {"name": "alice", "active": True, "path": "/fake"},
            {"name": "bob", "active": False, "path": "/fake"},
        ]
        with caplog.at_level(logging.INFO, logger="moneybin.cli.commands.profile"):
            result = runner.invoke(app, ["list"])
        assert result.exit_code == 0
        assert "(active)" in result.stdout


class TestProfileSwitch:
    """Tests for 'profile switch' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_switch_success(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        result = runner.invoke(app, ["switch", "bob"])
        assert result.exit_code == 0
        mock_svc.switch.assert_called_once_with("bob")

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_switch_not_found_fails(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileNotFoundError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.switch.side_effect = ProfileNotFoundError("not found")
        result = runner.invoke(app, ["switch", "ghost"])
        assert result.exit_code == 1


class TestProfileDelete:
    """Tests for 'profile delete' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_delete_requires_confirmation(
        self, mock_cls: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        monkeypatch.setattr(
            "moneybin.cli.commands.profile.get_terminal_policy", _interactive_policy
        )
        result = runner.invoke(app, ["delete", "alice"], input="n\n")
        assert result.exit_code == 0
        mock_svc.delete.assert_not_called()

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_delete_with_yes_flag(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        result = runner.invoke(app, ["delete", "alice", "--yes"])
        assert result.exit_code == 0
        mock_svc.delete.assert_called_once_with("alice")

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_delete_confirmed_interactively(
        self, mock_cls: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        monkeypatch.setattr(
            "moneybin.cli.commands.profile.get_terminal_policy", _interactive_policy
        )
        result = runner.invoke(app, ["delete", "alice"], input="y\n")
        assert result.exit_code == 0
        mock_svc.delete.assert_called_once_with("alice")

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_delete_not_found_fails(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileNotFoundError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.delete.side_effect = ProfileNotFoundError("not found")
        result = runner.invoke(app, ["delete", "ghost", "--yes"])
        assert result.exit_code == 1

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_delete_denied_cleanup_uses_error_boundary(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        from moneybin.secrets import SecretStorageUnavailableError

        mock_cls.return_value.delete.side_effect = SecretStorageUnavailableError(
            "Unlock the OS keychain and retry."
        )
        with caplog.at_level(logging.ERROR):
            result = runner.invoke(app, ["delete", "alice", "--yes"])
        assert result.exit_code != 0
        assert not isinstance(result.exception, SecretStorageUnavailableError)
        assert "keychain" in (result.output + caplog.text).lower()
        assert "Profile deleted" not in result.stdout


class TestProfileShow:
    """Tests for 'profile show' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_show_active_profile(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.show.return_value = {
            "name": "alice",
            "active": True,
            "path": "/fake/profiles/alice",
            "database_path": "/fake/profiles/alice/moneybin.duckdb",
            "database_exists": True,
            "config": {"logging": {"level": "INFO"}},
        }
        with caplog.at_level(logging.INFO, logger="moneybin.cli.commands.profile"):
            result = runner.invoke(app, ["show"])
        assert result.exit_code == 0
        assert "alice" in result.stdout
        # CLI resolves the current profile before delegating to the service
        mock_svc.show.assert_called_once()

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_show_named_profile(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.show.return_value = {
            "name": "bob",
            "active": False,
            "path": "/fake/profiles/bob",
            "database_path": "/fake/profiles/bob/moneybin.duckdb",
            "database_exists": False,
            "config": {},
        }
        result = runner.invoke(app, ["show", "bob"])
        assert result.exit_code == 0
        mock_svc.show.assert_called_once_with("bob")

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_show_not_found_fails(self, mock_cls: MagicMock) -> None:
        """A missing profile exits cleanly instead of raising a traceback.

        `exit_code == 1` alone cannot assert this: CliRunner reports 1 for an
        unhandled exception too. The discriminating checks are that nothing
        propagated out of the command and that the user was actually told why.
        """
        from moneybin.services.profile_service import ProfileNotFoundError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.show.side_effect = ProfileNotFoundError("not found")
        result = runner.invoke(app, ["show", "ghost"])
        assert result.exit_code == 1
        assert not isinstance(result.exception, ProfileNotFoundError)
        assert "not found" in result.output

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_show_displays_db_status(
        self, mock_cls: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.show.return_value = {
            "name": "alice",
            "active": True,
            "path": "/fake/profiles/alice",
            "database_path": "/fake/profiles/alice/moneybin.duckdb",
            "database_exists": False,
            "config": {},
        }
        with caplog.at_level(logging.INFO, logger="moneybin.cli.commands.profile"):
            result = runner.invoke(app, ["show"])
        assert result.exit_code == 0
        assert "not created" in result.stdout


class TestProfileSet:
    """Tests for 'profile set' command."""

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_set_value(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = [{"name": "alice", "active": True, "path": "/f"}]
        result = runner.invoke(app, ["set", "logging.level", "DEBUG"])
        assert result.exit_code == 0
        # CLI resolves the current profile (set to "test" by autouse fixture)
        # before delegating to the service.
        mock_svc.set.assert_called_once()

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_set_with_explicit_profile(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        result = runner.invoke(
            app, ["set", "logging.level", "DEBUG", "--profile", "bob"]
        )
        assert result.exit_code == 0
        mock_svc.set.assert_called_once_with("bob", "logging.level", "DEBUG")

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_set_invalid_key_fails(self, mock_cls: MagicMock) -> None:
        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = [{"name": "alice", "active": True, "path": "/f"}]
        mock_svc.set.side_effect = ValueError("Key must be section.field")
        result = runner.invoke(app, ["set", "badkey", "value"])
        assert result.exit_code == 1

    @patch("moneybin.cli.commands.profile.ProfileService")
    def test_set_profile_not_found_fails(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileNotFoundError

        mock_svc = mock_cls.return_value
        mock_svc.exists.return_value = False
        mock_svc.has_database.return_value = False
        mock_svc.reporting_timezone.return_value = "UTC"
        mock_svc.home_currency.return_value = None
        mock_svc.list.return_value = []
        mock_svc.set.side_effect = ProfileNotFoundError("not found")
        result = runner.invoke(
            app, ["set", "logging.level", "DEBUG", "--profile", "ghost"]
        )
        assert result.exit_code == 1


@patch("moneybin.cli.commands.profile.ProfileService")
def test_interactive_creation_suggests_machine_iana_timezone(
    mock_cls: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = mock_cls.return_value
    service.exists.return_value = False
    service.has_database.return_value = False
    service.list.return_value = []
    service.create.return_value = Path("/fake/profiles/alice")
    service.reporting_timezone.return_value = "America/New_York"
    monkeypatch.setattr(
        "moneybin.cli.commands.profile.get_terminal_policy", _interactive_policy
    )
    monkeypatch.setattr("tzlocal.get_localzone_name", lambda: "America/New_York")
    result = runner.invoke(app, ["create", "alice", "--no-init-inbox"], input="\n")
    assert result.exit_code == 0, result.output
    service.create.assert_called_once_with(
        "alice",
        init_inbox=False,
        reporting_timezone="America/New_York",
        home_currency=None,
    )
    assert "Reporting timezone" in result.stdout and "America/New_York" in result.stdout


def test_timezone_discovery_failure_offers_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    from moneybin.services.profile_settings_service import suggest_reporting_timezone

    def unavailable() -> str:
        raise ValueError("No IANA key")

    monkeypatch.setattr("tzlocal.get_localzone_name", unavailable)
    assert suggest_reporting_timezone() == "UTC"


@patch("moneybin.cli.commands.profile.ProfileService")
class TestProfileJson:
    """`--output json` puts one document on stdout, success or failure."""

    @staticmethod
    def _run(*args: str, exit_code: int = 0) -> dict[str, Any]:
        result = runner.invoke(app, [*args, "--output", "json"])
        assert result.exit_code == exit_code, result.output
        return json.loads(result.stdout)

    @staticmethod
    def _fresh(mock_cls: MagicMock) -> MagicMock:
        svc = mock_cls.return_value
        svc.exists.return_value = False
        svc.has_database.return_value = False
        svc.reporting_timezone.return_value = "UTC"
        svc.home_currency.return_value = None
        svc.list.return_value = [{"name": "demo", "active": True, "path": "/f"}]
        svc.create.return_value = Path("/fake/profiles/alice")
        svc.inbox_root.return_value = Path("/fake/inbox/alice")
        return svc

    def test_create(self, mock_cls: MagicMock) -> None:
        self._fresh(mock_cls)
        document = self._run("create", "alice", "--init-inbox")
        assert document["data"] == {
            "name": "alice",
            "path": "/fake/profiles/alice",
            "previous_profile": "demo",
            "reporting_timezone": "UTC",
            "home_currency": None,
            "completed_existing": False,
            "database_preserved": False,
            "inbox_path": "/fake/inbox/alice",
        }
        assert document["actions"] == [
            "Set your home currency: moneybin profile set home_currency <CODE>",
            "Switch back to demo: moneybin profile switch demo",
        ]

    def test_create_that_could_not_activate_is_one_error(
        self, mock_cls: MagicMock
    ) -> None:
        self._fresh(mock_cls).switch.side_effect = PermissionError(13, "denied")
        error = self._run("create", "alice", exit_code=1)["error"]
        assert "was created but could not be made active" in error["message"]

    def test_create_failures(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileExistsError

        svc = self._fresh(mock_cls)
        svc.create.side_effect = ProfileExistsError("exists")
        error = self._run("create", "alice", exit_code=1)["error"]
        assert error["message"] == "exists"
        svc.create.side_effect = RuntimeError("boom")
        error = self._run("create", "alice", exit_code=1)["error"]
        assert "moneybin profile create alice" in str(error)

    def test_an_unusable_name_is_one_error(self, mock_cls: MagicMock) -> None:
        for command in ("create", "switch", "delete"):
            assert self._run(command, "///", exit_code=1)["error"]["message"]

    def test_switch(self, mock_cls: MagicMock) -> None:
        self._fresh(mock_cls)
        assert self._run("switch", "alice")["data"] == {
            "name": "alice",
            "previous_profile": "demo",
        }

    def test_switch_to_a_missing_profile(self, mock_cls: MagicMock) -> None:
        from moneybin.services.profile_service import ProfileNotFoundError

        self._fresh(mock_cls).switch.side_effect = ProfileNotFoundError("missing")
        assert self._run("switch", "alice", exit_code=1)["error"]["code"]

    def test_delete(self, mock_cls: MagicMock) -> None:
        svc = mock_cls.return_value
        refused = runner.invoke(app, ["delete", "alice", "-o", "json"], input="y\n")
        assert refused.exit_code == 1, refused.output
        code = json.loads(refused.stdout)["error"]["code"]
        assert code == error_codes.MUTATION_CONFIRMATION_REQUIRED
        svc.delete.assert_not_called()

        document = self._run("delete", "alice", "--yes")
        assert document["data"] == {"name": "alice", "status": "deleted"}

    def test_set_never_repeats_a_config_value(self, mock_cls: MagicMock) -> None:
        mock_cls.return_value.list.return_value = []
        document = self._run("set", "sync.token", "hunter2", "--profile", "alice")
        assert document["data"] == {"name": "alice", "key": "sync.token"}
        assert "hunter2" not in json.dumps(document)
