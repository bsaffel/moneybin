"""Tests for `merchants links` CLI commands.

Mirrors test_accounts_links.py for the merchants surface. CLI tests mock the
service layer and test argument parsing, exit codes, and output shape.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.privacy.payloads.merchants import (
    MerchantLinksRunPayload,
)

runner = CliRunner()


# ---------------------------------------------------------------------------
# links run
# ---------------------------------------------------------------------------


class TestMerchantLinksRun:
    """Tests for `merchants links run`."""

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_exits_0(self, mock_run: MagicMock, mock_get_db: MagicMock) -> None:
        """Run exits 0 and reports bound bindings and queued conflicts."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=3, conflicts=1)

        result = runner.invoke(app, ["merchants", "links", "run"])
        assert result.exit_code == 0
        assert "3" in result.output
        assert "1" in result.output

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_with_only_bindings_does_not_offer_empty_review_queue(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Unambiguous bindings leave no decision for the review queue."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=2, conflicts=0)

        result = runner.invoke(app, ["merchants", "links", "run"])
        assert result.exit_code == 0
        assert "pending" not in result.output.lower()

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_with_conflicts_offers_pending_review(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Queued conflicts need the executable review action."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=2, conflicts=1)

        result = runner.invoke(app, ["merchants", "links", "run"])

        assert result.exit_code == 0
        assert "moneybin review list --type merchant-links" in result.output

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_zero_proposals_exits_0(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Run with nothing bound or queued still exits 0."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=0, conflicts=0)

        result = runner.invoke(app, ["merchants", "links", "run"])
        assert result.exit_code == 0

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_noop_does_not_print_pending_hint(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """No-op run (bound=0, conflicts=0) must NOT print the review hint.

        Printing 'Next: moneybin review list' when nothing was
        bound or queued is contradictory — there is nothing to review.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=0, conflicts=0)

        result = runner.invoke(app, ["merchants", "links", "run"])
        assert result.exit_code == 0
        assert "pending" not in result.output.lower(), (
            "no-op run must not print the review hint — nothing to review"
        )

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_json_output_shape(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--output json returns an envelope with bound + conflicts in data."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=7, conflicts=2)

        result = runner.invoke(app, ["merchants", "links", "run", "--output", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "data" in parsed
        assert parsed["data"]["bound"] == 7
        assert parsed["data"]["conflicts"] == 2
