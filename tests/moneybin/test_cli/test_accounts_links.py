"""Tests for `accounts links run`.

Mirrors test_matches.py for the transactions surface. CLI tests mock the
service layer and test argument parsing, exit codes, and output shape.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from moneybin.cli.main import app

runner = CliRunner()


class TestLinksRun:
    """Tests for `accounts links run`."""

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_exits_0(self, mock_run: MagicMock, mock_get_db: MagicMock) -> None:
        """Run exits 0 and prints the new-proposal count."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = 3

        result = runner.invoke(app, ["accounts", "links", "run"])
        assert result.exit_code == 0
        assert "3" in result.output

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_mentions_pending_command(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Run output hints the user toward `review list --type account-links`."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = 2

        result = runner.invoke(app, ["accounts", "links", "run"])
        assert result.exit_code == 0
        assert "pending" in result.output.lower()

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_zero_proposals_exits_0(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Run with 0 new proposals still exits 0."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = 0

        result = runner.invoke(app, ["accounts", "links", "run"])
        assert result.exit_code == 0

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_json_output_shape(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--output json returns an envelope with new_proposals in data."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = 7

        result = runner.invoke(app, ["accounts", "links", "run", "--output", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "data" in parsed
        assert parsed["data"]["new_proposals"] == 7

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.propose_pair")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_with_a_named_pair_proposes_only_that_pair(
        self, mock_run: MagicMock, mock_propose: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Two ids ask for one proposal, not a sweep of every account."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_propose.return_value = "dec_manual01"

        result = runner.invoke(
            app, ["accounts", "links", "run", "acct_aaa00000", "acct_bbb00000"]
        )

        assert result.exit_code == 0
        mock_propose.assert_called_once_with("acct_aaa00000", "acct_bbb00000")
        mock_run.assert_not_called()

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.propose_pair")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_with_one_id_refuses_rather_than_sweeping(
        self, mock_run: MagicMock, mock_propose: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """A single id is ambiguous, and the safe reading is not the sweep.

        Silently backfilling every account because the second id was forgotten
        would write proposals the caller never asked for.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(app, ["accounts", "links", "run", "acct_aaa00000"])

        assert result.exit_code == 2
        mock_run.assert_not_called()
        mock_propose.assert_not_called()

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.propose_pair")
    def test_run_json_with_a_named_pair_carries_the_decision_id(
        self, mock_propose: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """The caller can decide the proposal it just made without re-querying."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_propose.return_value = "dec_manual01"

        result = runner.invoke(
            app,
            [
                "accounts",
                "links",
                "run",
                "acct_aaa00000",
                "acct_bbb00000",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert parsed["data"]["new_proposals"] == 1
        assert parsed["data"]["decision_id"] == "dec_manual01"

    @patch("moneybin.cli.commands.accounts.links.get_database")
    @patch("moneybin.services.account_links_service.AccountLinksService.run")
    def test_run_json_without_a_pair_names_no_decision(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """A sweep writes many proposals or none, so no single id identifies it."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = 4

        result = runner.invoke(app, ["accounts", "links", "run", "--output", "json"])

        assert result.exit_code == 0
        assert json.loads(result.output)["data"]["decision_id"] is None


def test_links_run_arity_error_is_logged_like_its_siblings() -> None:
    """A half-named pair is logged as an error, not only echoed to the console."""
    with patch("moneybin.cli.commands.accounts.links.logger") as logger:
        result = runner.invoke(app, ["accounts", "links", "run", "ACC001"])

    assert result.exit_code == 2
    (message,) = logger.error.call_args.args
    assert "×" in message
    assert "ambiguous" in message
