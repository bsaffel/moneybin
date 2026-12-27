"""Tests for `merchants links` CLI commands.

Mirrors test_accounts_links.py for the merchants surface. CLI tests mock the
service layer and test argument parsing, exit codes, and output shape.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from moneybin.cli.commands.merchants.links import app
from moneybin.privacy.payloads.merchants import (
    MerchantLinkCandidateRow,
    MerchantLinkPendingGroup,
    MerchantLinksRunPayload,
)

runner = CliRunner()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_pending_group(
    *,
    ref_value: str = "ENT001",
    source_type: str = "plaid",
    provider_name: str | None = "Starbucks",
    decision_id: str = "dec001",
    candidate_id: str = "merch001aa",
    candidate_name: str = "Starbucks Inc.",
    confidence: float = 0.90,
) -> MerchantLinkPendingGroup:
    """Build a MerchantLinkPendingGroup with sensible defaults."""
    return MerchantLinkPendingGroup(
        ref_value=ref_value,
        source_type=source_type,
        provider_merchant_name=provider_name,
        candidates=[
            MerchantLinkCandidateRow(
                decision_id=decision_id,
                candidate_merchant_id=candidate_id,
                candidate_canonical_name=candidate_name,
                confidence=confidence,
            )
        ],
    )


# ---------------------------------------------------------------------------
# links pending
# ---------------------------------------------------------------------------


class TestMerchantLinksPending:
    """Tests for `merchants links pending`."""

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.pending")
    @patch(
        "moneybin.services.merchant_links_service.MerchantLinksService.count_pending"
    )
    def test_pending_empty(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Empty queue exits 0 with no output."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = []
        mock_count.return_value = 0

        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        assert result.stdout.count("No pending decisions.") == 1
        assert "Next: moneybin merchants links run" in result.stdout

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.pending")
    @patch(
        "moneybin.services.merchant_links_service.MerchantLinksService.count_pending"
    )
    def test_pending_shows_entity_and_candidates(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Text output includes provider entity id and candidate decision ids."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        group = _make_pending_group(
            ref_value="ENT001",
            decision_id="dec001",
            candidate_id="merch001aa",
        )
        mock_pending.return_value = [group]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        assert "ENT001" in result.output
        assert "dec001" in result.output

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.pending")
    @patch(
        "moneybin.services.merchant_links_service.MerchantLinksService.count_pending"
    )
    def test_pending_json_output_shape(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """--output json emits groups[] with candidates[] and n_pending."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        group = _make_pending_group(
            ref_value="ENT_J",
            decision_id="dec_j",
            candidate_id="merch_j",
        )
        mock_pending.return_value = [group]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending", "--output", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        # Same envelope as MCP: summary + data + actions
        assert "data" in parsed
        assert "groups" in parsed["data"]
        groups = parsed["data"]["groups"]
        assert len(groups) == 1
        assert groups[0]["ref_value"] == "ENT_J"
        assert len(groups[0]["candidates"]) == 1
        assert groups[0]["candidates"][0]["decision_id"] == "dec_j"
        assert "n_pending" in parsed["data"]

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.pending")
    @patch(
        "moneybin.services.merchant_links_service.MerchantLinksService.count_pending"
    )
    def test_pending_quiet_keeps_decision_data_but_drops_routine_next_hint(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Quiet must not erase the queue, only the instruction after it."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = [_make_pending_group(decision_id="dec_quiet")]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending", "--quiet"])

        assert result.exit_code == 0, result.output
        assert "dec_quiet" in result.stdout
        assert "Next: moneybin merchants links set" not in result.stdout

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.pending")
    @patch(
        "moneybin.services.merchant_links_service.MerchantLinksService.count_pending"
    )
    def test_pending_quiet_keeps_empty_result_but_drops_routine_next_hint(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """An empty queue is the requested result, even when its hint is quieted."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = []
        mock_count.return_value = 0

        result = runner.invoke(app, ["pending", "--quiet"])

        assert result.exit_code == 0, result.output
        assert "No pending decisions." in result.stdout
        assert "Next: moneybin merchants links run" not in result.stdout


# ---------------------------------------------------------------------------
# links set
# ---------------------------------------------------------------------------


class TestMerchantLinksSet:
    """Tests for `merchants links set`."""

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.set")
    def test_set_into_calls_service_with_target(
        self,
        mock_set: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """--into <merchant_id> passes target_merchant_id to service."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(app, ["set", "dec001", "--into", "merch001aa"])
        assert result.exit_code == 0
        mock_set.assert_called_once_with(
            "dec001", target_merchant_id="merch001aa", decided_by="user"
        )

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.set")
    def test_set_new_calls_service_with_none(
        self,
        mock_set: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """--new passes target_merchant_id=None to service."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(app, ["set", "dec001", "--new"])
        assert result.exit_code == 0
        mock_set.assert_called_once_with(
            "dec001", target_merchant_id=None, decided_by="user"
        )

    def test_set_requires_into_or_new(self) -> None:
        """Invoking set without --into or --new exits 2."""
        result = runner.invoke(app, ["set", "dec001"])
        assert result.exit_code == 2

    def test_set_rejects_both_flags(self) -> None:
        """--into and --new are mutually exclusive → exit 2."""
        result = runner.invoke(app, ["set", "dec001", "--into", "merch001aa", "--new"])
        assert result.exit_code == 2

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.set")
    def test_set_empty_into_does_not_bind(
        self, mock_set: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """[4] `--into ""` must not silently bind: it hits the specify-either usage error."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(app, ["set", "dec001", "--into", ""])
        assert result.exit_code == 2
        mock_set.assert_not_called()


# ---------------------------------------------------------------------------
# links history
# ---------------------------------------------------------------------------


class TestMerchantLinksHistory:
    """Tests for `merchants links history`."""

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.history")
    def test_history_empty(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Empty history exits 0."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = []

        result = runner.invoke(app, ["history"])
        assert result.exit_code == 0

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.history")
    def test_history_json_output(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--output json returns an envelope with decisions[]."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = [
            {
                "decision_id": "dh001",
                "ref_value": "ENT_H",
                "ref_kind": "merchant_entity_id",
                "source_type": "plaid",
                "provider_merchant_name": "Coffee Co",
                "candidate_merchant_id": "merch001aa",
                "status": "accepted",
                "decided_by": "user",
                "decided_at": datetime(2025, 6, 1, 10, 0, tzinfo=UTC),
                "confidence_score": 0.85,
                "match_signals": {"signal": "merchant_entity_id"},
                "match_reason": None,
                "reversed_at": None,
                "reversed_by": None,
            }
        ]

        result = runner.invoke(app, ["history", "--output", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "data" in parsed
        assert "decisions" in parsed["data"]
        decisions = parsed["data"]["decisions"]
        assert len(decisions) == 1
        assert decisions[0]["decision_id"] == "dh001"
        assert decisions[0]["signal"] == "merchant_entity_id"

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.history")
    def test_history_limit_option(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--limit is forwarded to the service."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = []

        runner.invoke(app, ["history", "--limit", "10"])
        mock_history.assert_called_once_with(limit=10)

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.history")
    def test_history_quiet_keeps_empty_result_but_drops_routine_next_hint(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """An empty history is data; its suggestion to harvest is chatter."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = []

        result = runner.invoke(app, ["history", "--quiet"])

        assert result.exit_code == 0, result.output
        assert "No merchant-link decisions found." in result.stdout
        assert "Next: moneybin merchants links run" not in result.stdout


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

        result = runner.invoke(app, ["run"])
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

        result = runner.invoke(app, ["run"])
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

        result = runner.invoke(app, ["run"])

        assert result.exit_code == 0
        assert "moneybin merchants links pending" in result.output

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_zero_proposals_exits_0(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Run with nothing bound or queued still exits 0."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=0, conflicts=0)

        result = runner.invoke(app, ["run"])
        assert result.exit_code == 0

    @patch("moneybin.cli.commands.merchants.links.get_database")
    @patch("moneybin.services.merchant_links_service.MerchantLinksService.run")
    def test_run_noop_does_not_print_pending_hint(
        self, mock_run: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """No-op run (bound=0, conflicts=0) must NOT print the review hint.

        Printing 'Run `merchants links pending` to review.' when nothing was
        bound or queued is contradictory — there is nothing to review.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_run.return_value = MerchantLinksRunPayload(bound=0, conflicts=0)

        result = runner.invoke(app, ["run"])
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

        result = runner.invoke(app, ["run", "--output", "json"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert "data" in parsed
        assert parsed["data"]["bound"] == 7
        assert parsed["data"]["conflicts"] == 2
