"""Tests for matches CLI commands."""

import json
import logging
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from moneybin.cli.commands.transactions.matches import app, matches_undo
from moneybin.cli.terminal import TerminalPolicy
from moneybin.cli.utils import get_terminal_policy

runner = CliRunner()


@patch("moneybin.cli.commands.transactions.matches.get_database")
@patch("moneybin.services.matching_service.MatchingService.undo")
def test_undo_declined_confirmation_has_a_visible_receipt(
    mock_undo: MagicMock,
    mock_get_db: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A declined match reversal must not disappear with INFO suppression."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    monkeypatch.setattr("moneybin.cli.utils.sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("moneybin.cli.utils.sys.stdout.isatty", lambda: True)
    monkeypatch.setattr("moneybin.cli.utils.sys.stderr.isatty", lambda: True)

    with patch(
        "moneybin.cli.commands.transactions.matches.typer.confirm", return_value=False
    ):
        with pytest.raises(typer.Exit) as exit_info:
            matches_undo("match_123", yes=False)

    assert exit_info.value.exit_code == 0
    receipt = capsys.readouterr().out
    assert "Undo cancelled" in receipt
    assert "No match decision changed" in receipt
    mock_undo.assert_not_called()


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The WARNING-level records only — the surface's disclosure channel.

    A failed matcher run emits three kinds of record: the disclosures
    (WARNING), the frame chain (ERROR), and the classified ``❌`` line
    (ERROR). Filtering by level keeps a disclosure assertion pointed at the
    disclosure whatever the failure path logs around it.
    """
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def _side(description: str = "Coffee", amount: str = "-4.50") -> dict[str, object]:
    """One side's transaction, as `get_pending` attaches it."""
    return {
        "account_id": "acc1",
        "account_name": "Everyday",
        "transaction_date": date(2026, 3, 1),
        "amount": Decimal(amount),
        "currency_code": "USD",
        "description": description,
    }


def _pending_row(
    *, confidence: float | None = 0.9, **overrides: object
) -> dict[str, object]:
    """One pending dedup edge; `confidence=None` is the exact-id (unscored) case."""
    return {
        "match_id": "m_ab",
        "match_type": "dedup",
        "match_tier": "3",
        "confidence_score": confidence,
        "source_type_a": "csv",
        "source_transaction_id_a": "t1",
        "source_type_b": "ofx",
        "source_transaction_id_b": "t2",
        "match_status": "pending",
        "component_key": "csv|t1",
        "account_id": "acc1",
        "transaction_a": _side(),
        "transaction_b": _side(),
        **overrides,
    }


class TestMatchesRun:
    """Tests for the matches run command."""

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_succeeds(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        from moneybin.matching.engine import MatchResult

        mock_get_db.return_value = MagicMock()
        mock_run.return_value = MatchResult(auto_merged=3, pending_review=1)

        result = runner.invoke(app, ["run", "--skip-transform"])
        assert result.exit_code == 0
        mock_run.assert_called_once_with(
            auto_accept_transfers=False, actor="cli", restate=False
        )

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_rebuilds_through_the_service_by_default(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        from moneybin.matching.engine import MatchResult

        mock_get_db.return_value = MagicMock()
        mock_run.return_value = MatchResult(auto_merged=3)

        result = runner.invoke(app, ["run"])
        assert result.exit_code == 0
        mock_run.assert_called_once_with(
            auto_accept_transfers=False, actor="cli", restate=True
        )

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_discloses_transfers_it_retired(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A run that reverses accepted transfers may not report only "no matches".

        The reconciliation fires inside ``run()`` regardless of what the tiers
        find, so the two counts are independent: this fixture retires two
        transfers while finding nothing, which is exactly the case where the
        summary line alone tells the user their ledger is unchanged.

        Asserted through ``caplog`` rather than ``result.output`` because the CLI
        logger writes to stderr and CliRunner leaves that out of ``output`` — an
        output-based assertion here reads empty and proves nothing either way.
        """
        from moneybin.matching.engine import MatchResult

        mock_get_db.return_value = MagicMock()
        mock_run.return_value = MatchResult(transfers_retired=2)

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert result.exit_code == 0
        assert caplog.messages, "the run never disclosed the retirement"
        assert "2" in caplog.messages[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_is_silent_when_nothing_was_retired(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Negative twin: an ordinary run must not imply a decision was undone."""
        from moneybin.matching.engine import MatchResult

        mock_get_db.return_value = MagicMock()
        mock_run.return_value = MatchResult(auto_merged=3, transfers_retired=0)

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert result.exit_code == 0
        assert caplog.messages == []

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_discloses_a_retirement_that_outlived_a_crash(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A failed run still owes the user the reversals it already committed.

        The reconciliation commits as it goes, so a later tier crash leaves them
        behind — which is why ``MatchRunError`` carries the count at all. Only
        ``refresh()`` was reading it; this command let the exception through and
        took the sole record of a destructive, user-visible change with it.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_get_db.return_value = MagicMock()
        mock_run.side_effect = MatchRunError(
            RuntimeError("transfer tier failed"),
            partial=MatchResult(transfers_retired=2),
        )

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert result.exit_code != 0, "a crashed run must not report success"
        # The disclosure is the WARNING; the ❌ line and the frame-chain log
        # that follow it are the failure's own presentation, so a positional
        # `messages[-1]` would read one of those instead.
        warnings = _warnings(caplog)
        assert warnings, "the crash swallowed the retirement disclosure"
        assert "2" in warnings[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_discloses_merges_that_outlived_a_crash(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A crash before any retirement still leaves committed merges behind.

        Keying the disclosure on ``transfers_retired`` alone goes silent on
        exactly this run: a dedup tier persisted four merges — which suppress the
        duplicate side of four transactions — and then died before the
        reconciliation could reverse anything. Nothing was undone, so the
        retirement warning is correctly quiet; the merges still happened.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_get_db.return_value = MagicMock()
        mock_run.side_effect = MatchRunError(
            RuntimeError("tier 3 failed"),
            partial=MatchResult(auto_merged=4, transfers_retired=0),
        )

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert result.exit_code != 0, "a crashed run must not report success"
        warnings = _warnings(caplog)
        assert warnings, "the crash swallowed the committed merges"
        assert "4" in warnings[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_stays_quiet_when_a_crash_committed_nothing(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Negative twin: a crash with an empty ledger claims no committed work.

        The engine only wraps a run that wrote something, but the surface must
        not invent a disclosure from the wrapper's mere presence either — a
        warning naming zero merges would send the user hunting for state that is
        not there.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_get_db.return_value = MagicMock()
        mock_run.side_effect = MatchRunError(
            RuntimeError("tier 3 failed"), partial=MatchResult()
        )

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert result.exit_code != 0
        assert _warnings(caplog) == []

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_run_fails_through_the_cli_error_path_not_a_traceback(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The re-raise above must land on the ``❌`` + ``Exit(1)`` presentation.

        ``MatchRunError``'s own message *is* ``str(cause)``, and everything
        downstream of the tiers is DuckDB and repository work — so an
        unclassified re-raise puts binder text and file paths on the terminal
        as an unhandled traceback. The MCP twin was hardened against exactly
        this in this PR; the CLI twin is what this asserts.

        The exit code cannot tell the two apart: CliRunner reports 1 for a
        clean ``typer.Exit(1)`` and for a crash alike, which is why the three
        sibling tests above stayed green while the crash was raw.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_get_db.return_value = MagicMock()
        mock_run.side_effect = MatchRunError(
            RuntimeError("Binder Error: no column 'amt' in /Users/x/moneybin.duckdb"),
            partial=MatchResult(auto_merged=4),
        )

        with caplog.at_level(logging.WARNING):
            result = runner.invoke(app, ["run", "--skip-transform"])

        assert not isinstance(result.exception, MatchRunError), (
            "the matcher error reached the terminal as an unhandled traceback"
        )
        assert result.exit_code == 1
        lines = result.stderr.splitlines()
        assert any(line.startswith(("×", "X")) for line in lines), lines
        assert "Binder Error" not in result.output + caplog.text


class TestMatchesBackfill:
    """Tests for the matches backfill command."""

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_backfill_discloses_transfers_it_retired(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The backfill's own twin of the run gap above.

        Separate test rather than a parametrize over both commands: they build
        their summaries independently, so one can regain the disclosure while the
        other loses it, and a shared case would report that as green.
        """
        from moneybin.matching.engine import MatchResult

        mock_db = MagicMock()
        mock_get_db.return_value.__enter__.return_value = mock_db
        mock_db.execute.return_value.fetchone.return_value = (0,)
        mock_run.return_value = MatchResult(transfers_retired=2)

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["backfill", "--skip-transform"])

        assert result.exit_code == 0
        assert caplog.messages, "the backfill never disclosed the retirement"
        assert "2" in caplog.messages[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_backfill_discloses_a_retirement_that_outlived_a_crash(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The backfill's own twin of the crash gap above.

        Separate test for the same reason the success pair is separate: the two
        commands catch independently, so one can regain the disclosure while the
        other loses it.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_db = MagicMock()
        mock_get_db.return_value.__enter__.return_value = mock_db
        mock_db.execute.return_value.fetchone.return_value = (0,)
        mock_run.side_effect = MatchRunError(
            RuntimeError("transfer tier failed"),
            partial=MatchResult(transfers_retired=2),
        )

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["backfill", "--skip-transform"])

        assert result.exit_code != 0, "a crashed backfill must not report success"
        warnings = _warnings(caplog)
        assert warnings, "the crash swallowed the retirement disclosure"
        assert "2" in warnings[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_backfill_discloses_merges_that_outlived_a_crash(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The backfill's own twin of the committed-merges gap above."""
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_db = MagicMock()
        mock_get_db.return_value.__enter__.return_value = mock_db
        mock_db.execute.return_value.fetchone.return_value = (0,)
        mock_run.side_effect = MatchRunError(
            RuntimeError("tier 3 failed"),
            partial=MatchResult(auto_merged=4, transfers_retired=0),
        )

        with caplog.at_level(logging.WARNING, logger="moneybin.cli.utils"):
            result = runner.invoke(app, ["backfill", "--skip-transform"])

        assert result.exit_code != 0, "a crashed backfill must not report success"
        warnings = _warnings(caplog)
        assert warnings, "the crash swallowed the committed merges"
        assert "4" in warnings[-1]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.run")
    def test_backfill_fails_through_the_cli_error_path_not_a_traceback(
        self,
        mock_run: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The backfill's own twin of the raw-crash gap above.

        Separate test for the reason the pairs above are separate: the two
        commands re-raise independently, so one can regain the clean
        presentation while the other keeps leaking.
        """
        from moneybin.matching.engine import MatchResult, MatchRunError

        mock_db = MagicMock()
        mock_get_db.return_value.__enter__.return_value = mock_db
        mock_db.execute.return_value.fetchone.return_value = (0,)
        mock_run.side_effect = MatchRunError(
            RuntimeError("Binder Error: no column 'amt' in /Users/x/moneybin.duckdb"),
            partial=MatchResult(auto_merged=4),
        )

        with caplog.at_level(logging.WARNING):
            result = runner.invoke(app, ["backfill", "--skip-transform"])

        assert not isinstance(result.exception, MatchRunError), (
            "the matcher error reached the terminal as an unhandled traceback"
        )
        assert result.exit_code == 1
        lines = result.stderr.splitlines()
        assert any(line.startswith(("×", "X")) for line in lines), lines
        assert "Binder Error" not in result.output + caplog.text


class TestMatchesHistory:
    """Tests for the matches history command."""

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_log")
    def test_history_empty(self, mock_log: MagicMock, mock_get_db: MagicMock) -> None:
        mock_get_db.return_value = MagicMock()
        mock_log.return_value = []
        result = runner.invoke(app, ["history"])
        assert result.exit_code == 0

    def test_history_help_offers_no_pager(self) -> None:
        """A finite decision history keeps the shared pager escape hatch."""
        result = runner.invoke(app, ["history", "--help"])

        assert result.exit_code == 0
        assert "--no-pager" in result.stdout

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_log")
    def test_history_keeps_the_full_actionable_match_id(
        self, mock_log: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """Undo requires the displayed ID exactly as stored, not a prefix."""
        match_id = "match_0123456789abcdef"
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_log.return_value = [
            {
                "match_id": match_id,
                "match_type": "dedup",
                "match_status": "accepted",
                "match_tier": "3",
                "confidence_score": 0.95,
                "decided_by": "user",
                "source_type_a": "csv",
                "source_type_b": "ofx",
            }
        ]

        result = runner.invoke(app, ["history"])

        assert result.exit_code == 0, result.output
        assert match_id in result.stdout


class TestMatchesPending:
    """Tests for the matches pending command (grouped pending display)."""

    def test_pending_collects_the_total_before_its_database_context_closes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Text framing must not execute through a service after its DB closes."""

        class ClosingDatabase:
            closed = False

            def __enter__(self) -> "ClosingDatabase":
                return self

            def __exit__(self, *_args: object) -> None:
                self.closed = True

        class ContextBoundService:
            def __init__(self, database: ClosingDatabase) -> None:
                self.database = database

            def get_pending(self, **_kwargs: object) -> list[dict[str, object]]:
                assert not self.database.closed
                return [_pending_row(confidence=0.95)]

            def count_pending(self, **_kwargs: object) -> int:
                assert not self.database.closed, "count ran after the DB context closed"
                return 1

        database = ClosingDatabase()

        def _database_factory(**_kwargs: object) -> ClosingDatabase:
            return database

        monkeypatch.setattr(
            "moneybin.cli.commands.transactions.matches.get_database",
            _database_factory,
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.transactions.matches.MatchingService",
            ContextBoundService,
        )

        result = runner.invoke(app, ["pending"])

        assert result.exit_code == 0, result.output

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_empty(
        self, mock_pending: MagicMock, mock_get_db: MagicMock
    ) -> None:
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = []
        result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0
        assert "No pending matches" in result.stdout

        quiet_result = runner.invoke(app, ["pending", "--quiet"])
        assert quiet_result.exit_code == 0
        assert "No pending matches" in quiet_result.stdout

    def test_pending_help_offers_no_pager(self) -> None:
        """A finite pending queue can be printed directly for review logs."""
        result = runner.invoke(app, ["pending", "--help"])

        assert result.exit_code == 0
        assert "--no-pager" in result.stdout

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.count_pending")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_pages_the_complete_answer_unless_no_pager_is_requested(
        self,
        mock_pending: MagicMock,
        mock_count: MagicMock,
        mock_get_db: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Paging receives the whole framed answer; --no-pager prints it once."""
        from moneybin.cli import pager
        from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols

        policy = TerminalPolicy(
            output="text",
            interactive=True,
            page=True,
            color=False,
            style=False,
            animate_progress=False,
            stage_chatter=True,
            ascii=True,
            width=20,
            height=1,
            symbols=TerminalSymbols("OK", "!", "X", ">"),
            minus="-",
        )

        def _pager_policy(**_kwargs: object) -> TerminalPolicy:
            return policy

        monkeypatch.setattr(
            "moneybin.cli.commands.transactions.matches.get_terminal_policy",
            _pager_policy,
        )
        paged: list[str] = []

        def _capture_page(text: str, *, color: bool, wide: bool) -> bool:
            del color, wide
            paged.append(text)
            return True

        monkeypatch.setattr(
            pager,
            "page_text",
            _capture_page,
        )
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_count.return_value = 1
        mock_pending.return_value = [_pending_row(confidence=0.95)]

        paged_result = runner.invoke(app, ["pending"])
        direct_result = runner.invoke(app, ["pending", "--no-pager"])

        assert paged_result.exit_code == 0, paged_result.output
        assert "Pending matches" in paged[0]
        assert "decide a match" in paged[0]
        assert direct_result.exit_code == 0, direct_result.output
        assert "Pending matches" in direct_result.stdout

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.count_pending")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_names_the_limited_scope_and_preserves_full_match_id(
        self,
        mock_pending: MagicMock,
        mock_count: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        """A bounded review answer says how much remains and keeps a usable ID."""
        match_id = "match_0123456789abcdef"
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_count.return_value = 2
        mock_pending.return_value = [
            {**_pending_row(confidence=0.95), "match_id": match_id}
        ]

        result = runner.invoke(app, ["pending", "--limit", "1"])

        assert result.exit_code == 0, result.output
        assert match_id in result.stdout
        assert "Showing 1 of 2 pending matches" in result.stdout

    @staticmethod
    def _show(
        monkeypatch: pytest.MonkeyPatch,
        rows: list[dict[str, object]],
        *,
        width: int,
        total: int | None = None,
    ) -> str:
        """Text output for ``rows`` on a terminal ``width`` columns wide."""
        policy = replace(get_terminal_policy(), width=width, ascii=False)

        def _policy(**_kwargs: object) -> TerminalPolicy:
            return policy

        monkeypatch.setattr(
            "moneybin.cli.commands.transactions.matches.get_terminal_policy", _policy
        )
        monkeypatch.setattr("moneybin.cli.utils.get_terminal_policy", _policy)
        service = "moneybin.services.matching_service.MatchingService"
        with (
            patch("moneybin.cli.commands.transactions.matches.get_database"),
            patch(f"{service}.get_pending", return_value=rows),
            patch(f"{service}.count_pending", return_value=total or len(rows)),
        ):
            result = runner.invoke(app, ["pending"])
        assert result.exit_code == 0, result.output
        return result.stdout

    def test_pending_shows_both_transactions_of_every_match_in_one_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [
            _pending_row(
                match_id=f"m_{n}",
                match_type="transfer",
                component_key=f"m_{n}",
                transaction_a=_side("To savings", f"-{n}500.00"),
                transaction_b={
                    **_side("From checking", f"{n}500.00"),
                    "account_name": "Rainy day",
                    "transaction_date": date(2026, 3, 2),
                },
            )
            for n in (1, 2)
        ]

        output = self._show(monkeypatch, rows, width=140)

        assert output.count("match id") == 1
        assert "Possible copies" not in output
        lines = output.splitlines()
        for n in (1, 2):
            at = next(i for i, line in enumerate(lines) if f"m_{n}" in line)
            for expected in ("2026-03-01", "Everyday", f"{n},500.00", "To savings"):
                assert expected in lines[at]
            for expected in (
                "2026-03-02",
                "Rainy day",
                f"+{n},500.00 USD",
                "From checking",
            ):
                assert expected in lines[at + 1]

    def test_pending_keeps_the_evidence_whole_on_an_80_column_terminal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The columns that give way are the match's own, never a side's."""
        output = self._show(
            monkeypatch,
            [
                _pending_row(
                    match_id="0123456789ab",
                    transaction_a=_side("Transfer to savings", "-12500.00"),
                )
            ],
            width=80,
        )

        for expected in (
            "0123456789ab",
            "2026-03-01",
            "Everyday",
            "12,500.00 USD",
            "Transfer to savings",
        ):
            assert expected in output
        assert max(len(line) for line in output.splitlines() if "│" in line) <= 80

    def test_pending_heads_only_a_cluster_of_two_or_more_matches(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [
            _pending_row(match_id="m_yy", component_key="m_yy"),
            _pending_row(match_id="m_ab", component_key="m_ab"),
            _pending_row(match_id="m_zz", component_key="m_zz"),
            _pending_row(match_id="m_bc", component_key="m_ab"),
        ]

        output = self._show(monkeypatch, rows, width=140)

        assert output.count("match id") == 1
        assert output.count("Possible copies of one transaction:") == 1
        order = ["m_yy", "2 matches", "m_ab", "m_bc", "m_zz"]
        assert sorted(order, key=output.index) == order

    @pytest.mark.parametrize("match_type", ["dedup", "transfer"])
    def test_pending_says_a_cut_page_may_hide_more_copies(
        self, monkeypatch: pytest.MonkeyPatch, match_type: str
    ) -> None:
        """A cluster split by --limit looks like a lone match, so the page says so."""
        output = self._show(
            monkeypatch, [_pending_row(match_type=match_type)], width=140, total=2
        )

        assert "raise --limit" in output
        assert ("other copies" in output) is (match_type == "dedup")

    def test_pending_marks_a_side_that_is_not_loaded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        output = self._show(monkeypatch, [_pending_row(transaction_b=None)], width=140)

        assert "Coffee" in output
        assert output.count("Transaction not loaded") == 1

    def test_pending_drops_a_column_no_row_fills(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        unscored = _pending_row(confidence=None)

        assert "score" not in self._show(monkeypatch, [unscored], width=140)
        mixed = self._show(
            monkeypatch,
            [unscored, _pending_row(match_id="m_zz", component_key="m_zz")],
            width=140,
        )
        assert "score" in mixed

    @patch(
        "moneybin.services.matching_service.MatchingService.count_pending_dedup_groups"
    )
    @patch("moneybin.services.matching_service.MatchingService.count_pending")
    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_json_output_includes_component_key(
        self,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
        mock_count: MagicMock,
        mock_groups: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """--output json is the standard envelope, and component_key survives it."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_count.return_value = 3
        mock_groups.return_value = 1
        mock_pending.return_value = [
            _pending_row(
                transaction_a=_side("Card purchase", "-12.34"), transaction_b=None
            )
        ]
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

        result = runner.invoke(app, ["pending", "--output", "json"])

        assert result.exit_code == 0
        data = json.loads(result.output)
        assert data["data"]["matches"][0]["component_key"] == "csv|t1"
        assert data["data"]["matches"][0]["transaction_a"] == {
            "account_id": "acc1",
            "account_name": "Everyday",
            "transaction_date": "2026-03-01",
            "amount": -12.34,
            "currency_code": "USD",
            "description": "Card purchase",
        }
        assert data["data"]["matches"][0]["transaction_b"] is None
        assert data["summary"]["display_currency"] == "USD"
        assert data["data"]["n_dedup_groups"] == 1
        # The queue is paginated, so the count beyond this page is the whole
        # point of routing it through the envelope.
        assert data["summary"]["total_count"] == 3
        assert data["summary"]["has_more"] is True
        assert captured["classes_returned"] == [
            "account_identifier",
            "aggregate",
            "currency",
            "description",
            "record_id",
            "txn_amount",
            "txn_date",
            "txn_type",
            "user_note",
        ]

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_log")
    def test_history_json_output_carries_every_column_the_table_renders(
        self,
        mock_log: MagicMock,
        mock_get_db: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """cli.md: the JSON branch may carry more fields than the text table, never fewer.

        `matches history` renders tier and both source types, so a payload
        without them would be a narrower answer than the terminal's.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_log.return_value = [
            {
                "match_id": "m_ab",
                "match_type": "dedup",
                "match_status": "accepted",
                "match_tier": "3",
                "confidence_score": 0.95,
                "decided_by": "user",
                "decided_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
                "source_type_a": "csv",
                "source_type_b": "ofx",
            }
        ]
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

        result = runner.invoke(app, ["history", "--output", "json"])

        assert result.exit_code == 0, result.output
        row = json.loads(result.output)["data"]["matches"][0]
        assert row["match_id"] == "m_ab"
        assert row["match_tier"] == "3"
        assert row["source_type_a"] == "csv"
        assert row["source_type_b"] == "ofx"
        assert captured["classes_returned"]

    @patch(
        "moneybin.services.matching_service.MatchingService.count_pending_dedup_groups"
    )
    @patch("moneybin.services.matching_service.MatchingService.count_pending")
    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_text_path_counts_rows_without_rebuilding_dedup_groups(
        self,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
        mock_count: MagicMock,
        mock_groups: MagicMock,
    ) -> None:
        """Text framing needs the total, but not the expensive group recount.

        `count_pending_dedup_groups` reloads the entire pending queue and
        rebuilds the component graph `get_pending` has already walked, so
        computing it unconditionally doubled the work of every text-mode run.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_count.return_value = 1
        mock_pending.return_value = [_pending_row(confidence=0.95)]

        result = runner.invoke(app, ["pending"])

        assert result.exit_code == 0
        mock_count.assert_called_once_with(match_type=None)
        mock_groups.assert_not_called()

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_text_prints_a_dash_for_an_unscored_match(
        self, mock_pending: MagicMock, mock_get_db: MagicMock
    ) -> None:
        """An exact-id match records no score, and the table has always said so."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_pending.return_value = [_pending_row(confidence=None)]

        result = runner.invoke(app, ["pending"])

        assert result.exit_code == 0
        assert "0.00" not in result.output

    @patch(
        "moneybin.services.matching_service.MatchingService.count_pending_dedup_groups"
    )
    @patch("moneybin.services.matching_service.MatchingService.count_pending")
    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_pending")
    def test_pending_json_reports_an_unscored_match_as_null_not_zero(
        self,
        mock_pending: MagicMock,
        mock_get_db: MagicMock,
        mock_count: MagicMock,
        mock_groups: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """0.0 would claim the engine compared the pair and found nothing in common.

        The text table prints a dash for the same row, so a coerced zero here is
        also a CLI/MCP divergence on one field.
        """
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_count.return_value = 1
        mock_groups.return_value = 1
        mock_pending.return_value = [_pending_row(confidence=None)]
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

        result = runner.invoke(app, ["pending", "--output", "json"])

        assert result.exit_code == 0, result.output
        assert (
            json.loads(result.output)["data"]["matches"][0]["confidence_score"] is None
        )

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.get_log")
    def test_history_json_reports_an_unscored_decision_as_null_not_zero(
        self,
        mock_log: MagicMock,
        mock_get_db: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The history adapter carried the same coercion as the pending one."""
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_log.return_value = [
            {
                "match_id": "m_ab",
                "match_type": "dedup",
                "match_status": "accepted",
                "match_tier": None,
                "confidence_score": None,
                "decided_by": "user",
                "decided_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
                "source_type_a": "csv",
                "source_type_b": "ofx",
            }
        ]
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

        result = runner.invoke(app, ["history", "--output", "json"])

        assert result.exit_code == 0, result.output
        assert (
            json.loads(result.output)["data"]["matches"][0]["confidence_score"] is None
        )


class TestMatchesSet:
    """The confirmation must name the status that committed, not the requested one.

    Accepting a match runs the transfer reconciliation, which walks every
    accepted transfer including the row this call just wrote. When that row
    loses the earliest-decided-first tiebreak it is reversed inside the same
    transaction, so the requested status is the one thing that cannot be trusted
    to describe the outcome.
    """

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.set_status")
    def test_set_confirms_an_accept_that_committed(
        self,
        mock_set_status: MagicMock,
        mock_get_db: MagicMock,
    ) -> None:
        from moneybin.services.matching_service import MatchDecisionOutcome

        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_set_status.return_value = MatchDecisionOutcome(
            match_status="accepted", transfers_retired=0
        )

        result = runner.invoke(app, ["set", "dd_100000001", "--status", "accepted"])

        assert result.exit_code == 0
        assert "Set match dd_100000001 to accepted" in result.stdout

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.set_status")
    def test_set_receipt_never_opens_a_pager(
        self,
        mock_set_status: MagicMock,
        mock_get_db: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A mutation receipt remains direct even when a pager is installed."""
        from moneybin.cli import pager
        from moneybin.services.matching_service import MatchDecisionOutcome

        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_set_status.return_value = MatchDecisionOutcome(
            match_status="accepted", transfers_retired=0
        )
        paged: list[str] = []

        def _capture_page(text: str, *, color: bool, wide: bool) -> bool:
            del color, wide
            paged.append(text)
            return True

        monkeypatch.setattr(
            pager,
            "page_text",
            _capture_page,
        )

        result = runner.invoke(app, ["set", "dd_100000001", "--status", "accepted"])

        assert result.exit_code == 0, result.output
        assert paged == []

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.set_status")
    def test_set_does_not_claim_success_when_the_accept_was_reversed(
        self,
        mock_set_status: MagicMock,
        mock_get_db: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Twin of the case above, decided against the caller.

        A ✅ here tells the user their request landed when the committed row says
        the opposite, and the generic retirement warning that follows names a
        count rather than this decision — so nothing on screen contradicts it.
        """
        from moneybin.services.matching_service import MatchDecisionOutcome

        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_set_status.return_value = MatchDecisionOutcome(
            match_status="reversed", transfers_retired=1
        )

        with caplog.at_level(logging.INFO):
            result = runner.invoke(
                app, ["set", "tx_stale00001", "--status", "accepted"]
            )

        # The requested status is not what committed, so the exit code says so
        # too: an agent that only checks status would otherwise record an accept
        # that the reconciliation refused.
        assert result.exit_code == 1
        assert not any("✅" in m for m in caplog.messages)
        assert any("reversed" in m for m in caplog.messages)


class TestMatchesUndo:
    """Tests for the matches undo command."""

    @patch("moneybin.cli.commands.transactions.matches.get_database")
    @patch("moneybin.services.matching_service.MatchingService.undo")
    def test_undo_calls_service(
        self, mock_undo: MagicMock, mock_get_db: MagicMock
    ) -> None:
        mock_get_db.return_value = MagicMock()
        result = runner.invoke(app, ["undo", "abc123", "--yes"])
        assert result.exit_code == 0
        mock_undo.assert_called_once()
