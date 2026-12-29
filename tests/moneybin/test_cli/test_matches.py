"""Tests for matches CLI commands."""

import json
import logging
from dataclasses import fields
from unittest.mock import MagicMock, patch

import duckdb
import pytest
import typer
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.commands.transactions.matches import app, matches_undo
from moneybin.services.matching_service import PENDING_MATCHES_HINT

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


@pytest.mark.parametrize("command", ["run", "backfill"])
@patch("moneybin.cli.commands.transactions.matches.get_database")
@patch("moneybin.services.matching_service.MatchingService.run")
def test_matching_json_has_the_fields_a_refresh_returns(
    mock_run: MagicMock, mock_get_db: MagicMock, command: str
) -> None:
    from moneybin.matching.engine import MatchResult
    from moneybin.privacy.payloads.system import RefreshRunPayload

    db = mock_get_db.return_value.__enter__.return_value
    db.execute.return_value.fetchone.return_value = (5,)
    mock_run.return_value = MatchResult(auto_merged=3, pending_review=1)

    result = runner.invoke(app, [command, "--skip-transform", "--output", "json"])

    assert result.exit_code == 0, result.output
    document = json.loads(result.stdout)
    assert set(document["data"]) == {f.name for f in fields(RefreshRunPayload)}
    (stage,) = document["data"]["stages"]
    assert stage["step"] == "match"
    assert stage["counts"]["auto_merged"] == 3
    assert stage["counts"]["pending_review"] == 1
    assert document["actions"] == [PENDING_MATCHES_HINT]


@pytest.mark.parametrize("command", ["run", "backfill"])
@patch("moneybin.cli.commands.transactions.matches.get_database")
@patch("moneybin.services.matching_service.MatchingService.run")
def test_matching_json_without_built_tables_is_one_error(
    mock_run: MagicMock, mock_get_db: MagicMock, command: str
) -> None:
    db = mock_get_db.return_value.__enter__.return_value
    db.execute.return_value.fetchone.return_value = (5,)
    mock_get_db.return_value.__exit__.return_value = False
    mock_run.side_effect = duckdb.CatalogException("no table")

    result = runner.invoke(app, [command, "--skip-transform", "--output", "json"])

    assert result.exit_code == 1, result.output
    error = json.loads(result.stdout)["error"]
    assert error["code"] == error_codes.INFRA_SETUP_REQUIRED
    assert "moneybin transform apply" in error["message"]


@patch("moneybin.cli.commands.transactions.matches.get_database")
@patch("moneybin.services.matching_service.MatchingService.undo")
def test_undo_json_reports_the_match_and_how_to_undo_it(
    mock_undo: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value.__exit__.return_value = False
    command = ["undo", "match_123", "--output", "json"]

    refused = runner.invoke(app, command)
    assert refused.exit_code == 2, refused.output
    code = json.loads(refused.stdout)["error"]["code"]
    assert code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    mock_undo.assert_not_called()

    result = runner.invoke(app, [*command, "--yes"])
    assert result.exit_code == 0, result.output
    document = json.loads(result.stdout)
    operation_id = document["data"].pop("undo_operation_id")
    assert document["data"] == {"match_id": "match_123", "status": "reversed"}
    assert document["actions"] == [
        f"Undo with: moneybin system audit undo {operation_id}"
    ]
