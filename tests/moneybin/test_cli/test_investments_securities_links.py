"""Tests for `investments securities links` CLI commands.

Mirrors test_merchants_links.py for the security-links surface. CLI tests mock
the service layer and test argument parsing, exit codes, and output shape.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.investments.security_links import app
from moneybin.privacy.payloads.investments import (
    SecurityLinkCandidateRow,
    SecurityLinkPendingGroup,
)

runner = CliRunner()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_pending_group(
    *,
    ref_kind: str = "plaid_security_id",
    ref_value: str = "sec_1",
    source_type: str = "plaid",
    provider_ticker: str | None = "VTI",
    provider_name: str | None = "Vanguard Total Stock Mkt ETF",
    decision_id: str = "dec001",
    candidate_id: str = "sec001aabbcc",
    candidate_ticker: str | None = "VTI",
    candidate_name: str | None = "Vanguard Total Stock Market ETF",
    confidence: float = 0.50,
) -> SecurityLinkPendingGroup:
    """Build a pending group with sensible defaults."""
    return SecurityLinkPendingGroup(
        ref_kind=ref_kind,
        ref_value=ref_value,
        source_type=source_type,
        provider_ticker=provider_ticker,
        provider_name=provider_name,
        candidates=[
            SecurityLinkCandidateRow(
                decision_id=decision_id,
                candidate_security_id=candidate_id,
                candidate_ticker=candidate_ticker,
                candidate_name=candidate_name,
                confidence=confidence,
                match_reason="fuzzy_name",
            )
        ],
    )


# ---------------------------------------------------------------------------
# links pending
# ---------------------------------------------------------------------------


class TestSecurityLinksPending:
    """Tests for `investments securities links pending`."""

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.pending")
    @patch(
        "moneybin.services.security_links_service.SecurityLinksService.count_pending"
    )
    def test_pending_empty(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """An empty queue names the reviewed scope and result."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = []
        mock_count.return_value = 0

        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        assert "Security links" in result.stdout
        assert "No pending security-link decisions." in result.stdout

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.pending")
    @patch(
        "moneybin.services.security_links_service.SecurityLinksService.count_pending"
    )
    def test_pending_shows_ref_and_candidate_identity(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
        wide_terminal: None,
    ) -> None:
        """Text output includes the ref, decision id, AND the candidate's ticker/name.

        The reviewer cannot judge a merge from a bare candidate_security_id —
        the whole point of Task 12's enrichment.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        group = _make_pending_group(
            ref_value="sec_1",
            decision_id="dec001",
            candidate_id="sec001aabbcc",
            candidate_ticker="VTI",
            candidate_name="Vanguard Total Stock Market ETF",
        )
        mock_pending.return_value = [group]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        assert "sec_1" in result.output
        assert "dec001" in result.output
        assert "VTI" in result.output
        assert "Vanguard Total Stock Market ETF" in result.output

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.pending")
    @patch(
        "moneybin.services.security_links_service.SecurityLinksService.count_pending"
    )
    def test_pending_shows_both_sides_of_the_merge_and_the_reason(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Both provider fields AND match_reason must reach the reviewer.

        Regression guard for the review-surface finding: a tied
        identifier_tie and a risky exchange_contradiction rendered
        identically because Reason was only shown in `history`, not
        `pending` — and provider_name was hidden entirely behind
        provider_ticker. Both must now be visible BEFORE the decision.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        group = _make_pending_group(
            ref_value="sec_1",
            decision_id="dec001",
            provider_ticker="VTI",
            provider_name="Vanguard Total Stock Mkt ETF",
            candidate_id="sec001aabbcc",
            candidate_ticker="VTI",
            candidate_name="Vanguard Total Stock Market ETF",
        )
        mock_pending.return_value = [group]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        # The provider's own name (not just ticker) must be visible.
        assert "Vanguard Total Stock Mkt ETF" in result.output
        # The candidate's match_reason must be visible before the decision.
        assert "fuzzy_name" in result.output

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.pending")
    @patch(
        "moneybin.services.security_links_service.SecurityLinksService.count_pending"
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
            ref_value="sec_j",
            decision_id="dec_j",
            candidate_id="sec_j_cand01",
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
        assert groups[0]["ref_value"] == "sec_j"
        assert len(groups[0]["candidates"]) == 1
        assert groups[0]["candidates"][0]["decision_id"] == "dec_j"
        assert groups[0]["candidates"][0]["candidate_ticker"] == "VTI"
        assert "n_pending" in parsed["data"]

    def test_pending_offers_no_pager_for_a_finite_human_result(self) -> None:
        """A substantial review queue remains navigable without refetching."""
        result = runner.invoke(app, ["pending", "--help"])

        assert result.exit_code == 0
        assert "--no-pager" in result.stdout

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.pending")
    @patch(
        "moneybin.services.security_links_service.SecurityLinksService.count_pending"
    )
    def test_pending_quiet_keeps_decision_data_but_drops_routine_next_hint(
        self,
        mock_count: MagicMock,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Quiet retains the review evidence while suppressing a next step."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = [_make_pending_group(decision_id="dec_quiet")]
        mock_count.return_value = 1

        result = runner.invoke(app, ["pending", "--quiet"])

        assert result.exit_code == 0, result.output
        assert "dec_quiet" in result.stdout
        assert (
            "Next: decide with moneybin investments securities links set"
            not in result.stdout
        )


# ---------------------------------------------------------------------------
# links set
# ---------------------------------------------------------------------------


class TestSecurityLinksSet:
    """Tests for `investments securities links set`."""

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.accept")
    def test_set_accept_dispatches_on_the_decisions_own_kind(
        self,
        mock_accept: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """--accept --into calls `accept`, which routes merge vs feed-key bind.

        Not `accept_merge` directly: the queue mixes identity decisions (accepting
        merges two catalog rows) with price-feed decisions (accepting binds a
        symbol), and routing every acceptance through the merge path made the
        latter impossible to accept at all.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(
            app, ["set", "dec001", "--accept", "--into", "sec001aabbcc"]
        )
        assert result.exit_code == 0
        mock_accept.assert_called_once_with(
            "dec001", into="sec001aabbcc", decided_by="user"
        )

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.accept")
    def test_accepting_a_feed_key_does_not_claim_a_merge(
        self,
        mock_accept: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """Binding a symbol deletes nothing; saying "merged" describes another act.

        The same command accepts both kinds, so a fixed success line is wrong for
        one of them — and the one it was wrong about is the non-destructive one,
        which reads as though the user had just combined two securities.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_accept.return_value = "bound"

        result = runner.invoke(
            app, ["set", "dec001", "--accept", "--into", "sec001aabbcc"]
        )

        assert result.exit_code == 0
        assert "bound to sec001aabbcc" in result.stdout
        assert "merged" not in result.stdout

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.accept")
    def test_accepting_an_identity_decision_still_says_merged(
        self,
        mock_accept: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """The destructive outcome must stay legible as destructive."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_accept.return_value = "merged"

        result = runner.invoke(
            app, ["set", "dec001", "--accept", "--into", "sec001aabbcc"]
        )

        assert result.exit_code == 0
        assert "merged into sec001aabbcc" in result.stdout

    def test_set_help_states_both_outcomes_of_accepting(self) -> None:
        """`--into` is the only confirmation, so --help carries the blast radius.

        The command is non-interactive by design, which leaves this text as the
        whole warning. It described every acceptance as a merge that re-points
        lots and marks and then deletes a catalog row — the opposite of what a
        feed-key accept does, told to the user at the one moment they could
        still stop. The post-command message already distinguishes the two; by
        then the write has happened.
        """
        result = runner.invoke(app, ["set", "--help"])
        help_text = " ".join(result.output.split())

        assert result.exit_code == 0
        assert "MERGES" in help_text
        assert "BINDS" in help_text
        assert "deletes the provisional catalog row" in help_text
        assert "Nothing is re-pointed and nothing is deleted" in help_text

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.reject_merge")
    def test_set_reject_calls_reject_merge(
        self,
        mock_reject: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """--reject calls reject_merge with decided_by='user'."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()

        result = runner.invoke(app, ["set", "dec001", "--reject"])
        assert result.exit_code == 0
        mock_reject.assert_called_once_with("dec001", decided_by="user")

    def test_set_requires_accept_or_reject(self) -> None:
        """Invoking set without --accept or --reject exits 2."""
        result = runner.invoke(app, ["set", "dec001"])
        assert result.exit_code == 2

    def test_set_rejects_both_flags(self) -> None:
        """--accept and --reject are mutually exclusive → exit 2."""
        result = runner.invoke(
            app, ["set", "dec001", "--accept", "--reject", "--into", "sec001aabbcc"]
        )
        assert result.exit_code == 2

    def test_set_accept_without_into_exits_2(self) -> None:
        """--accept without --into exits 2 — no default merge target."""
        result = runner.invoke(app, ["set", "dec001", "--accept"])
        assert result.exit_code == 2

    def test_set_reject_with_into_exits_2(self) -> None:
        """--into is only meaningful with --accept — passing it with --reject exits 2."""
        result = runner.invoke(
            app, ["set", "dec001", "--reject", "--into", "sec001aabbcc"]
        )
        assert result.exit_code == 2

    @pytest.mark.parametrize(
        ("args", "message"),
        [
            (["--accept", "--reject", "--into", "sec001aabbcc"], "mutually exclusive"),
            ([], "Specify either --accept or --reject"),
            (["--reject", "--into", "sec001aabbcc"], "only valid with --accept"),
            (["--accept"], "--accept requires --into"),
        ],
    )
    def test_set_usage_errors_use_the_standard_failure_marker(
        self, args: list[str], message: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Every mutually-exclusive usage failure gets the CLI error presentation."""
        with caplog.at_level(logging.ERROR):
            result = runner.invoke(app, ["set", "dec001", *args])

        assert result.exit_code == 2, result.output
        errors = [record.getMessage() for record in caplog.records]
        assert any(message in error for error in errors), errors
        assert any(error.startswith(("×", "X")) for error in errors), errors

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.accept")
    def test_set_accept_wrong_into_surfaces_user_error(
        self,
        mock_accept: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """A mismatched --into surfaces the service's UserError, not a crash.

        The CLI passes --into straight through; the confirming-safety-check
        itself is the service's responsibility (covered in
        test_security_links_service.py), this just proves the CLI doesn't
        swallow or short-circuit it.
        """
        from moneybin.errors import UserError

        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_accept.side_effect = UserError(
            "into does not match the candidate named in decision 'dec001'; "
            "pass the decision's own candidate_security_id as a confirming "
            "safety check.",
            code="mutation_invalid_input",
        )

        result = runner.invoke(
            app, ["set", "dec001", "--accept", "--into", "wrongid00000"]
        )
        assert result.exit_code == 1


# ---------------------------------------------------------------------------
# links history
# ---------------------------------------------------------------------------


class TestSecurityLinksHistory:
    """Tests for `investments securities links history`."""

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.history")
    def test_history_empty(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """An empty history names the requested scope and result."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = []

        result = runner.invoke(app, ["history"])
        assert result.exit_code == 0
        assert "Security-link history" in result.stdout
        assert "No security-link decisions found." in result.stdout

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.history")
    def test_history_json_output(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--output json returns an envelope with decisions[]."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = [
            {
                "decision_id": "dh001",
                "ref_kind": "plaid_security_id",
                "ref_value": "sec_h",
                "source_type": "plaid",
                "provider_ticker": "VTI",
                "provider_name": "Vanguard Total Stock Mkt ETF",
                "candidate_security_id": "sec001aabbcc",
                "status": "accepted",
                "decided_by": "user",
                "decided_at": datetime(2025, 6, 1, 10, 0, tzinfo=UTC),
                "confidence_score": 0.5,
                "match_signals": {"signal": "fuzzy_name"},
                "match_reason": "fuzzy_name",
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
        assert decisions[0]["match_reason"] == "fuzzy_name"

    @patch("moneybin.cli.commands.investments.security_links.get_database")
    @patch("moneybin.services.security_links_service.SecurityLinksService.history")
    def test_history_limit_option(
        self, mock_history: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """--limit is forwarded to the service."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_history.return_value = []

        runner.invoke(app, ["history", "--limit", "10"])
        mock_history.assert_called_once_with(limit=10)
