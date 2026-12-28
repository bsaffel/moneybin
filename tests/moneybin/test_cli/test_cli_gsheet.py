"""Tests for the `moneybin gsheet` CLI subgroup."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.connectors.gsheet.adapters.base import (
    DetectionResult,
    GSheetConnection,
    LoadResult,
)
from moneybin.connectors.gsheet.connection_service import ConnectResult
from moneybin.connectors.gsheet.pull_service import PullResult
from moneybin.database import Database
from moneybin.privacy.classification import classify
from moneybin.privacy.payloads.gsheet import GsheetConnectionsPayload
from moneybin.services.import_service import CreatedAccount

runner = CliRunner()


@pytest.mark.parametrize("output", ["text", "json"])
@pytest.mark.parametrize("outcome", ["transient", "refusal", "pending"])
def test_gsheet_pull_preserves_investment_stage_recovery(
    monkeypatch: pytest.MonkeyPatch,
    output: str,
    outcome: str,
) -> None:
    from moneybin import error_codes
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.refresh_outcome import StageOutcome

    service = MagicMock()
    service.pull_all_healthy.return_value = [
        PullResult(
            connection_id="test", status="complete", load_result=_make_load_result()
        )
    ]
    context = MagicMock()
    context.__enter__.return_value = (service, MagicMock())
    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet._build_pull_service",
        MagicMock(return_value=context),
    )
    stage = StageOutcome(
        step="investment_match",
        ran=True,
        counts={"pending_unique": 1} if outcome == "pending" else {},
        error=None if outcome == "pending" else "Investment matching failed",
        error_code=error_codes.INVESTMENT_MATCH_COMPONENT_TOO_LARGE
        if outcome == "refusal"
        else None,
    )
    monkeypatch.setattr(
        "moneybin.orchestration.refresh.refresh",
        MagicMock(
            return_value=RefreshResult(
                applied=outcome == "pending",
                duration_seconds=0.1 if outcome == "pending" else None,
                stages=(stage,),
                requested_steps=("investment_match", "transform"),
            )
        ),
    )
    result = runner.invoke(app, ["gsheet", "pull", "--output", output])
    assert result.exit_code == (0 if outcome == "pending" else 1), result.output
    if output == "json":
        envelope = json.loads(result.stdout)
        assert envelope["data"]["refresh_error"] is None
        retries = [
            a["arguments"]
            for a in envelope.get("recovery_actions", [])
            if a["tool"] == "refresh_run"
        ]
        prose = " ".join(envelope["actions"])
        if outcome == "transient":
            assert retries == [{"steps": ["transform"]}]
        elif outcome == "refusal":
            assert retries == []
            assert "refresh_run" not in prose and "unchanged" in prose
        else:
            assert 'reviews(kind="investment_matches", status="pending")' in prose


def _make_connection(
    *,
    connection_id: str = "conn_abc123",
    adapter: str = "transactions",
    status: str = "healthy",
    last_status_reason: str | None = None,
) -> GSheetConnection:
    return GSheetConnection(
        connection_id=connection_id,
        spreadsheet_id="ssid_xyz",
        sheet_gid=0,
        sheet_name="Sheet1",
        workbook_name="My Budget",
        adapter=adapter,
        alias=None,
        account_id=None,
        account_name="Checking",
        column_mapping={"Date": "date", "Amount": "amount"},
        header_signature=["Date", "Amount"],
        date_format="%Y-%m-%d",
        sign_convention="negative_expense",
        number_format="plain",
        skip_rows=0,
        skip_trailing_patterns=[],
        status=status,
        last_pull_at=None,
        last_pull_import_id=None,
        last_success_at=None,
        last_status_reason=last_status_reason,
        consecutive_failure_count=0,
    )


def _make_detection() -> DetectionResult:
    return DetectionResult(
        confidence="high",
        column_mapping={"Date": "date", "Amount": "amount"},
        header_signature=["Date", "Amount"],
        date_format="%Y-%m-%d",
        sign_convention="negative_expense",
        number_format="plain",
        skip_rows=0,
        skip_trailing_patterns=[],
        notes=[],
    )


def _make_load_result(*, rows_inserted: int = 5, rows_upserted: int = 0) -> LoadResult:
    return LoadResult(
        rows_inserted=rows_inserted,
        rows_soft_deleted=0,
        rows_upserted=rows_upserted,
        accounts_created=(
            CreatedAccount(
                account_id="acct00000001", account_name="Checking", currency_code="USD"
            ),
        ),
    )


# -------------------------------------------------------------------- auth ---


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_auth_command_runs_oauth(mock_build: MagicMock) -> None:
    client = MagicMock()
    client.is_authorized.return_value = False
    mock_build.return_value = client
    result = runner.invoke(app, ["gsheet", "auth"])
    assert result.exit_code == 0, result.output
    client.authorize.assert_called_once()


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_auth_short_circuits_when_already_authorized(
    mock_build: MagicMock,
) -> None:
    """Mirror of the MCP gsheet_auth short-circuit: don't re-open the browser."""
    client = MagicMock()
    client.is_authorized.return_value = True
    mock_build.return_value = client
    result = runner.invoke(app, ["gsheet", "auth"])
    assert result.exit_code == 0, result.output
    client.authorize.assert_not_called()
    assert "Already authorized" in result.stdout
    assert "--force" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_auth_force_reauthenticates_when_already_authorized(
    mock_build: MagicMock,
) -> None:
    """--force bypasses the short-circuit even with a refresh token on file."""
    client = MagicMock()
    client.is_authorized.return_value = True
    mock_build.return_value = client
    result = runner.invoke(app, ["gsheet", "auth", "--force"])
    assert result.exit_code == 0, result.output
    client.authorize.assert_called_once()


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_auth_json_output(mock_build: MagicMock) -> None:
    client = MagicMock()
    client.is_authorized.return_value = False
    mock_build.return_value = client
    result = runner.invoke(app, ["gsheet", "auth", "--output", "json"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)["data"]
    assert payload["status"] == "authorized"


# ----------------------------------------------------------------- connect ---


@pytest.mark.unit
def test_gsheet_connect_help_describes_role_derived_sign_behavior() -> None:
    result = runner.invoke(app, ["gsheet", "connect", "--help"])
    help_text = " ".join(result.output.split())

    assert result.exit_code == 0, result.output
    assert "positive_is_expense" not in help_text
    assert "detected debit or credit role" in help_text
    assert "cannot derive polarity" in help_text


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_text_output(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--new-account",
            "Checking",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Connected" in result.stdout
    assert "conn_abc123" in result.stdout
    assert "Created account: Checking (acct00000001), USD" in result.stderr


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_failure_receipt_and_detection_notes_use_ascii_symbols(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Warnings in a stateful connect receipt honor the same ASCII policy."""
    service = MagicMock()
    detection = replace(_make_detection(), notes=["renamed duplicate header"])
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=detection,
        initial_pull=None,
        initial_pull_status="drift_detected",
        initial_pull_error="header changed",
    )
    mock_build.return_value.__enter__.return_value = service

    def ascii_policy(*, no_pager: bool = False) -> object:
        return MagicMock(
            symbols=MagicMock(success="OK", attention="!", failure="X"),
            output="text",
            page=False,
            width=80,
            style=False,
        )

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        ascii_policy,
    )

    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
        ],
    )

    assert result.exit_code == 0, result.output
    assert "⚠️" not in result.output
    assert "! renamed duplicate header" in result.stderr
    assert "! Initial pull returned status=drift_detected" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_json_output(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=_make_load_result(rows_inserted=3),
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--output",
            "json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)["data"]
    assert payload["connection"]["connection_id"] == "conn_abc123"
    assert payload["initial_pull"]["rows_inserted"] == 3


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_no_initial_pull(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=None,
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--no-initial-pull",
        ],
    )
    assert result.exit_code == 0, result.output
    req = service.connect.call_args.args[0]
    assert req.no_initial_pull is True


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_column_mapping_json(mock_build: MagicMock) -> None:
    """--column-mapping accepts JSON form."""
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=None,
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--column-mapping",
            '{"Date":"date","Amount":"amount"}',
            "--no-initial-pull",
        ],
    )
    assert result.exit_code == 0, result.output
    req = service.connect.call_args.args[0]
    assert req.column_mapping == {"Date": "date", "Amount": "amount"}


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_column_mapping_kv(mock_build: MagicMock) -> None:
    """--column-mapping accepts comma-separated key=value pairs."""
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=None,
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--column-mapping",
            "Date=date,Amount=amount",
            "--no-initial-pull",
        ],
    )
    assert result.exit_code == 0, result.output
    req = service.connect.call_args.args[0]
    assert req.column_mapping == {"Date": "date", "Amount": "amount"}


# -------------------------------------------------------------------- pull ---


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_single_connection_runs_refresh(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,  # patched for namespace presence
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """Pull <connection_id> runs the refresh chain by default.

    The list is explicit, and an explicit list is never widened by a newly
    added canonical step — so every stage a pulled row needs has to be named
    here. `rates` is named for the same reason `transform` is: a Sheet can
    carry foreign-currency rows, and leaving the rate cache empty would defeat
    the offline-conversion guarantee until some later unrelated refresh.
    """
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = db

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123"])
    assert result.exit_code == 0, result.output
    service.pull_connection.assert_called_once_with("conn_abc123")
    mock_refresh.assert_called_once()
    assert mock_refresh.call_args.kwargs["steps"] == [
        "match",
        "transform",
        "categorize",
        "rates",
    ]
    assert callable(mock_refresh.call_args.kwargs["progress"])


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_nonzero_exit_on_failed_pull(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,  # --no-refresh isolates the pull-exit path
) -> None:
    """A non-complete pull status makes `gsheet pull` exit 1 (CI/agent signal)."""
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="auth_expired",
        error_message="OAuth token revoked.",
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--no-refresh"])
    assert result.exit_code == 1, result.output


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_requested_drift_is_partial_and_nonzero_in_text_and_json(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """A requested connection skipped for drift cannot look like a successful pull."""
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="drift_detected",
        drift_reason="header changed",
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    text = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--no-refresh"])
    machine = runner.invoke(
        app, ["gsheet", "pull", "conn_abc123", "--no-refresh", "--output", "json"]
    )

    assert text.exit_code == 1, text.output
    assert "drift detected" in text.stdout
    assert machine.exit_code == 1, machine.output
    payload = json.loads(machine.stdout)["data"]["pulls"]
    assert payload == [
        {
            "connection_id": "conn_abc123",
            "status": "drift_detected",
            "rows_inserted": 0,
            "rows_upserted": 0,
            "rows_soft_deleted": 0,
            "drift_reason": "header changed",
            "error_message": None,
            "accounts_created": [],
        }
    ]


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_mixed_success_and_drift_preserves_saved_counts(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """Partial results keep the successful connection's known saved counts."""
    service = MagicMock()
    service.pull_all_healthy.return_value = [
        PullResult(
            "conn_saved",
            status="complete",
            load_result=_make_load_result(rows_inserted=3, rows_upserted=2),
        ),
        PullResult(
            "conn_drift", status="drift_detected", drift_reason="header changed"
        ),
    ]
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(app, ["gsheet", "pull", "--no-refresh", "--output", "json"])

    assert result.exit_code == 1, result.output
    pulls = json.loads(result.stdout)["data"]["pulls"]
    assert pulls[0]["rows_inserted"] == 3
    assert pulls[0]["rows_upserted"] == 2
    assert pulls[1]["status"] == "drift_detected"


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_requested_refresh_shortfall_is_partial_and_nonzero(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """A clean apply cannot hide a requested best-effort refresh shortfall."""
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.rate_backfill import RateBackfillResult
    from moneybin.services.refresh_outcome import StageOutcome

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123", status="complete", load_result=_make_load_result()
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True,
        duration_seconds=0.1,
        rate_backfill=RateBackfillResult(rates_written=0, pairs_failed=("EUR/USD",)),
        stages=(StageOutcome(step="rates", ran=True, counts={"rates_written": 0}),),
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--output", "json"])

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)["data"]
    assert payload["rate_pairs_failed"] == ["EUR/USD"]
    assert payload["pulls"][0]["rows_inserted"] == 5


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_pull_service")
def test_gsheet_pull_interruption_reports_unknown_saved_scope(
    mock_build: MagicMock,
) -> None:
    """Ctrl+C after pull start never invents a rollback or zero saved rows."""
    service = MagicMock()
    service.pull_connection.side_effect = KeyboardInterrupt
    mock_build.return_value.__enter__.return_value = (service, MagicMock())

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--no-refresh"])

    assert result.exit_code == 130
    assert "Google Sheets pull cancelled" in result.stdout
    assert "saved scope is unknown" in result.stdout.lower()
    assert "moneybin gsheet status" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_pull_service")
def test_gsheet_pull_interruption_json_keeps_a_structured_unknown_saved_scope(
    mock_build: MagicMock,
) -> None:
    """Scripts receive the same honest cancellation state as human terminals."""
    service = MagicMock()
    service.pull_connection.side_effect = KeyboardInterrupt
    mock_build.return_value.__enter__.return_value = (service, MagicMock())

    result = runner.invoke(
        app, ["gsheet", "pull", "conn_abc123", "--no-refresh", "--output", "json"]
    )

    assert result.exit_code == 130
    error = json.loads(result.stdout)["error"]
    assert error["details"] == {"outcome": "cancelled", "saved_scope": "unknown"}


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh", side_effect=KeyboardInterrupt)
@patch("moneybin.cli.commands.gsheet._build_pull_service")
def test_gsheet_pull_interruption_during_refresh_retains_known_counts(
    mock_build: MagicMock, mock_refresh: MagicMock
) -> None:
    """Only freshness is unknown once the completed pull already returned counts."""
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(rows_inserted=3),
    )
    mock_build.return_value.__enter__.return_value = (service, MagicMock())

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--output", "json"])

    assert result.exit_code == 130
    error = json.loads(result.stdout)["error"]
    assert error["details"]["pulls"] == [
        {
            "connection_id": "conn_abc123",
            "status": "complete",
            "rows_inserted": 3,
            "rows_upserted": 0,
            "rows_soft_deleted": 0,
        }
    ]
    assert error["details"]["freshness"] == "unknown"
    assert "saved_scope" not in error["details"]


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_auth_receipt_never_uses_a_pager(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stateful authorization receipts never enter the finite-read pager."""
    from moneybin.cli import pager

    client = MagicMock()
    client.is_authorized.return_value = True
    mock_build.return_value = client
    page_text = MagicMock(return_value=True)
    monkeypatch.setattr(pager, "page_text", page_text)

    def tiny_paging_policy(*, no_pager: bool = False) -> object:
        return MagicMock(
            output="text", page=True, width=80, height=1, color=False, style=False
        )

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        tiny_paging_policy,
    )

    result = runner.invoke(app, ["gsheet", "auth"])

    assert result.exit_code == 0, result.output
    assert "Already authorized" in result.stdout
    page_text.assert_not_called()


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_no_refresh_skips_pipeline(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """--no-refresh skips the refresh pipeline call."""
    service = MagicMock()
    service.pull_all_healthy.return_value = []
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(app, ["gsheet", "pull", "--no-refresh"])
    assert result.exit_code == 0, result.output
    service.pull_all_healthy.assert_called_once()
    mock_refresh.assert_not_called()


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_json_output(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(rows_inserted=7),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app,
        ["gsheet", "pull", "conn_abc123", "--output", "json", "--no-refresh"],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)["data"]
    # Payload shape: {"pulls": [...], "refresh_error": str | None}
    assert payload["refresh_error"] is None
    assert payload["pulls"][0]["connection_id"] == "conn_abc123"
    assert payload["pulls"][0]["status"] == "complete"
    assert payload["pulls"][0]["rows_inserted"] == 7


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_reports_a_transfer_its_refresh_retired(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,  # patched for namespace presence
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """A pull's refresh runs `match`, so it can reverse an accepted transfer.

    `gsheet pull` was the one embedded-refresh caller still reading only
    `error` off the RefreshResult, so a routine "✅ pulled N rows" could sit on
    top of a reversed user decision with nothing naming it or the way back.
    """
    from moneybin.orchestration.refresh import RefreshResult

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True, duration_seconds=0.05, transfers_retired=2
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123"])
    assert result.exit_code == 0, result.output
    assert "Retired 2 previously accepted transfer(s)" in result.output
    assert "moneybin system audit undo" in result.output


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_json_carries_transfers_retired(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """The agent parsing JSON is owed the same count the human is told."""
    from moneybin.orchestration.refresh import RefreshResult

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True, duration_seconds=0.05, transfers_retired=2
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"]["transfers_retired"] == 2


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_reports_a_crashed_rates_step(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """A crashed rates step is the case `applied` cannot report.

    The pull names `rates` in its step list, so it reaches the network. SQLMesh
    still applies when the backfill crashes, so the command's own
    `applied`/`error` check stays silent and only this signal remains.
    """
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.refresh_outcome import StageOutcome

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True,
        duration_seconds=0.05,
        # ran=False: the crash left no backfill behind, so the step named no
        # pair and this error is the only signal it failed at all.
        stages=(StageOutcome(step="rates", ran=False, error="provider timeout"),),
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123"])
    assert result.exit_code == 1, result.output
    assert "Exchange rate backfill failed" in result.output


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_names_an_unsupported_pair_and_its_remedy(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """A pair no provider publishes carries its own remedy, not a retry hint.

    Distinct from the crash above on purpose: the rates stage here ran and
    carries no error, so it isolates the per-pair lines rather than passing on
    the crash warning.
    """
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.rate_backfill import RateBackfillResult
    from moneybin.services.refresh_outcome import StageOutcome

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True,
        duration_seconds=0.05,
        rate_backfill=RateBackfillResult(
            rates_written=0,
            pairs_failed=(),
            pairs_unsupported=("EUR/XTS",),
        ),
        stages=(StageOutcome(step="rates", ran=True, counts={"rates_written": 0}),),
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123"])
    assert result.exit_code == 1, result.output
    assert "EUR/XTS" in result.output
    assert "moneybin fx set" in result.output


@pytest.mark.unit
@patch("moneybin.orchestration.refresh.refresh")
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_json_carries_the_rate_backfill_outcome(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
    mock_refresh: MagicMock,
) -> None:
    """The agent parsing JSON is owed the same outcome the human is told.

    Field names match ``refresh_envelope`` so a caller reading one surface does
    not have to learn a second spelling for the same outcome.
    """
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.rate_backfill import RateBackfillResult
    from moneybin.services.refresh_outcome import StageOutcome

    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_refresh.return_value = RefreshResult(
        applied=True,
        duration_seconds=0.05,
        rate_backfill=RateBackfillResult(
            rates_written=7,
            pairs_failed=("EUR/USD",),
            pairs_discarded=("GBP/USD",),
        ),
        stages=(StageOutcome(step="rates", ran=True, counts={"rates_written": 7}),),
    )

    result = runner.invoke(app, ["gsheet", "pull", "conn_abc123", "--output", "json"])
    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)["data"]
    rates = next(s for s in payload["stages"] if s["step"] == "rates")
    assert rates["counts"]["rates_written"] == 7
    assert payload["rate_pairs_failed"] == ["EUR/USD"]
    assert payload["rate_pairs_discarded"] == ["GBP/USD"]
    assert payload["rate_pairs_unsupported"] == []
    assert rates["error"] is None


@pytest.mark.unit
@patch("moneybin.database.get_database")
@patch("moneybin.connectors.gsheet.sheets_api.SheetsClient")
@patch("moneybin.connectors.gsheet.pull_service.GSheetPullService")
@patch("moneybin.cli.commands.gsheet._build_oauth_client")
def test_gsheet_pull_json_omits_the_rates_stage_when_it_did_not_run(
    mock_oauth: MagicMock,
    mock_service_cls: MagicMock,
    mock_sheets_cls: MagicMock,
    mock_get_db: MagicMock,
) -> None:
    """An absent stage and a zero count are different answers; only one is true.

    A step's row is the did-it-run signal on this envelope — the three pair
    lists are empty whether the step ran clean or never ran at all. Under
    ``--no-refresh`` it did not run, so a row reporting zero rates written
    would tell a script that rate coverage was checked and found complete, and
    it would skip the refresh that is actually owed.
    """
    service = MagicMock()
    service.pull_connection.return_value = PullResult(
        connection_id="conn_abc123",
        status="complete",
        load_result=_make_load_result(),
    )
    mock_service_cls.return_value = service
    mock_oauth.return_value = MagicMock()
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app, ["gsheet", "pull", "conn_abc123", "--no-refresh", "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)["data"]
    # The key is emitted whether or not a refresh ran, so a missing key never
    # has to be told apart from a clean step; the step that never ran simply
    # has no row, and so reports neither a count nor an error.
    assert payload["stages"] == []


# -------------------------------------------------------------------- list ---


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_empty_outputs_no_connections_message(
    mock_build: MagicMock,
) -> None:
    service = MagicMock()
    service.list_connections.return_value = []
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "list"])
    assert result.exit_code == 0, result.output
    assert "No Google Sheets connections" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_text_output(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.list_connections.return_value = [_make_connection()]
    mock_build.return_value.__enter__.return_value = service
    for args in ([], ["--quiet"]):
        result = runner.invoke(app, ["gsheet", "list", *args])
        assert result.exit_code == 0, result.output
        assert "conn_abc123" in result.stdout
        assert "My Budget" in result.stdout


@pytest.mark.parametrize("command", ["list", "status"])
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_human_instants_use_saved_calendar(
    mock_build: MagicMock, command: str, db: Database
) -> None:
    from contextlib import nullcontext

    db.execute(
        "UPDATE app.profile_settings SET reporting_timezone = 'America/New_York'"
    )
    connection = replace(
        _make_connection(), last_success_at="2025-11-02T05:30:00.123456Z"
    )
    service = MagicMock()
    service.list_connections.return_value = [connection]
    mock_build.return_value.__enter__.return_value = service
    with patch("moneybin.database.get_database", return_value=nullcontext(db)):
        result = runner.invoke(app, ["gsheet", command, "--no-pager"])
    assert result.exit_code == 0, result.output
    assert "2025-11-02 01:30:00.123456-04:00 [America/New_York]" in " ".join(
        result.stdout.split()
    )


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_long_finite_result_uses_the_pager(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A long list pages the already-read connections without another fetch."""
    from moneybin.cli import pager

    service = MagicMock()
    service.list_connections.return_value = [
        _make_connection(connection_id=f"conn_{index:03d}") for index in range(80)
    ]
    mock_build.return_value.__enter__.return_value = service
    captured: list[str] = []

    def paging_policy(*, no_pager: bool = False) -> object:
        return MagicMock(output="text", page=True, width=80, height=4, color=False)

    def capture_page(text: str, *, color: bool, wide: bool) -> bool:
        captured.append(text)
        return True

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        paging_policy,
    )
    monkeypatch.setattr(pager, "page_text", capture_page)

    result = runner.invoke(app, ["gsheet", "list"])

    assert result.exit_code == 0, result.output
    assert len(captured) == 1
    assert "conn_000" in captured[0]
    assert "conn_079" in captured[0]
    service.list_connections.assert_called_once_with()


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_no_pager_prints_the_same_finite_result(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--no-pager preserves every returned row on stdout."""
    service = MagicMock()
    service.list_connections.return_value = [
        _make_connection(connection_id=f"conn_{index:03d}") for index in range(80)
    ]
    mock_build.return_value.__enter__.return_value = service

    def paging_policy(*, no_pager: bool = False) -> object:
        return MagicMock(output="text", page=True, width=80, height=4, color=False)

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        paging_policy,
    )

    result = runner.invoke(app, ["gsheet", "list", "--no-pager"])

    assert result.exit_code == 0, result.output
    assert "conn_000" in result.stdout
    assert "conn_079" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_json_output(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.list_connections.return_value = [_make_connection()]
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "list", "--output", "json"])
    assert result.exit_code == 0, result.output
    rows = json.loads(result.stdout)["data"]["connections"]
    assert rows[0]["connection_id"] == "conn_abc123"


# ------------------------------------------------------------------ status ---


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_status_unknown_connection_exits_nonzero(
    mock_build: MagicMock,
) -> None:
    service = MagicMock()
    service.get.return_value = None
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "status", "conn_missing"])
    assert result.exit_code == 1


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_status_unknown_connection_audits_as_gsheet_status(
    mock_build: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The failure row names the same command and payload the success row does.

    `handle_cli_errors` defaults to `cli.unknown` at the conservative `high`
    tier with no classes; the success path below it records `cli.gsheet_status`
    off `GsheetConnectionsPayload`. Left unwired, one command wrote two
    different provenances into `privacy.log.jsonl` depending only on whether
    the id existed.
    """
    log_dir = tmp_path / "profile"
    log_dir.mkdir(mode=0o700)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: log_dir,
    )
    service = MagicMock()
    service.get.return_value = None
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(
        app, ["gsheet", "status", "conn_missing", "--output", "json"]
    )

    assert result.exit_code == 1
    expected = classify(GsheetConnectionsPayload)
    event = json.loads((log_dir / "privacy.log.jsonl").read_text().splitlines()[0])
    assert event["actor"] == "cli.gsheet_status"
    assert event["sensitivity"] == expected.sensitivity
    assert event["classes_returned"] == expected.classes_returned


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_status_single_connection(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.get.return_value = _make_connection(last_status_reason="header mismatch")
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "status", "conn_abc123"])
    assert result.exit_code == 0, result.output
    assert "conn_abc123" in result.stdout
    assert "header mismatch" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_status_long_result_pages_and_no_pager_prints_all_rows(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Status is a finite composed read with the same pager contract as list."""
    from moneybin.cli import pager

    service = MagicMock()
    service.list_connections.return_value = [
        _make_connection(connection_id=f"conn_{index:03d}") for index in range(80)
    ]
    mock_build.return_value.__enter__.return_value = service
    captured: list[str] = []

    def policy(*, no_pager: bool = False) -> object:
        return MagicMock(output="text", page=True, width=80, height=4, color=False)

    def capture(text: str, *, color: bool, wide: bool) -> bool:
        captured.append(text)
        return True

    monkeypatch.setattr("moneybin.cli.commands.gsheet.get_terminal_policy", policy)
    monkeypatch.setattr(pager, "page_text", capture)
    paged = runner.invoke(app, ["gsheet", "status"])
    direct = runner.invoke(app, ["gsheet", "status", "--no-pager"])

    assert paged.exit_code == 0, paged.output
    assert "conn_000" in captured[0] and "conn_079" in captured[0]
    assert direct.exit_code == 0, direct.output
    assert "conn_000" in direct.stdout and "conn_079" in direct.stdout


# --------------------------------------------------------------- reconnect ---


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_reconnect_command_invokes_service(mock_build: MagicMock) -> None:
    service = MagicMock()
    service.reconnect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "reconnect", "conn_abc123", "--yes"])
    assert result.exit_code == 0, result.output
    service.reconnect.assert_called_once_with(
        "conn_abc123", yes=True, sign=None, actor="cli"
    )
    assert "Reconnected" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_reconnect_forwards_sign_flag(mock_build: MagicMock) -> None:
    """--sign on reconnect threads through to the service call.

    Closes the unrecoverable wrong-default path the prior review flagged:
    a split→single mapping reconnect with positive_is_expense source data
    needs an explicit way to set the saved sign convention.
    """
    service = MagicMock()
    service.reconnect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app,
        [
            "gsheet",
            "reconnect",
            "conn_abc123",
            "--yes",
            "--sign",
            "positive_is_expense",
        ],
    )
    # Typer rejects an enum value not in SignConventionType — assert one of the
    # accepted values reaches the service call.
    assert result.exit_code != 0, "positive_is_expense is not a valid choice"

    result = runner.invoke(
        app,
        [
            "gsheet",
            "reconnect",
            "conn_abc123",
            "--yes",
            "--sign",
            "negative_is_income",
        ],
    )
    assert result.exit_code == 0, result.output
    service.reconnect.assert_called_once_with(
        "conn_abc123", yes=True, sign="negative_is_income", actor="cli"
    )


# -------------------------------------------------------------- disconnect ---


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_disconnect_soft(mock_build: MagicMock) -> None:
    service = MagicMock()
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(app, ["gsheet", "disconnect", "conn_abc123"])
    assert result.exit_code == 0, result.output
    service.disconnect.assert_called_once_with("conn_abc123", purge=False, actor="cli")
    assert "Disconnected" in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_disconnect_purge_requires_confirmation_or_yes(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In a TTY context, --purge without --yes prompts; declining aborts."""
    service = MagicMock()
    from moneybin.connectors.gsheet.connection_service import GSheetPurgePlan

    service.plan_purge.return_value = GSheetPurgePlan(
        "conn_abc123",
        {"adapter": "transactions"},
        (),
        (),
        {"connections": 1, "raw_rows": 0, "raw_account_rows": 0, "views": 0},
    )
    mock_build.return_value.__enter__.return_value = service

    def interactive_policy(*, no_pager: bool = False) -> object:
        return MagicMock(interactive=True)

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        interactive_policy,
    )
    # Provide stdin "n\n" to decline the typer.confirm prompt.
    result = runner.invoke(
        app, ["gsheet", "disconnect", "conn_abc123", "--purge"], input="n\n"
    )
    assert result.exit_code == 0
    service.disconnect.assert_not_called()
    service.purge_confirmed.assert_not_called()


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_disconnect_purge_with_yes_proceeds(mock_build: MagicMock) -> None:
    from moneybin.connectors.gsheet.connection_service import GSheetPurgePlan

    service = MagicMock()
    service.plan_purge.return_value = GSheetPurgePlan(
        "conn_abc123",
        {"adapter": "transactions"},
        tuple({"row": n} for n in range(1200)),
        tuple({"row": n} for n in range(34)),
        {"connections": 1, "raw_rows": 1200, "raw_account_rows": 34, "views": 1},
    )
    mock_build.return_value.__enter__.return_value = service
    result = runner.invoke(
        app, ["gsheet", "disconnect", "conn_abc123", "--purge", "--yes"]
    )
    assert result.exit_code == 0, result.output
    assert "Purge conn_abc123: 1,234 raw row(s)" in result.stderr
    service.plan_purge.assert_called_once_with("conn_abc123")
    service.purge_confirmed.assert_called_once()
    assert service.purge_confirmed.call_args.args == ("conn_abc123",)


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_disconnect_purge_rejects_a_stale_preview(mock_build: MagicMock) -> None:
    """A changed destructive scope refuses the purge before any deletion."""
    from moneybin.connectors.gsheet.connection_service import GSheetPurgePlan

    planned = GSheetPurgePlan(
        "conn_abc123",
        {"adapter": "transactions"},
        (),
        (),
        {"connections": 1, "raw_rows": 0, "raw_account_rows": 0, "views": 0},
    )
    service = MagicMock()
    service.plan_purge.return_value = planned

    def reject(_connection_id: str, *, verify: object, actor: str) -> None:
        assert callable(verify)
        verify(
            GSheetPurgePlan(
                "conn_abc123",
                {"adapter": "transactions", "changed": True},
                (),
                (),
                {"connections": 1, "raw_rows": 0, "raw_account_rows": 0, "views": 0},
            )
        )

    service.purge_confirmed.side_effect = reject
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(
        app, ["gsheet", "disconnect", "conn_abc123", "--purge", "--yes"]
    )

    assert result.exit_code == 1
    assert "changed" in result.output.lower()


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_disconnect_purge_non_tty_requires_yes(
    mock_build: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In non-TTY (script/agent), --purge without --yes must fail loudly, not auto-confirm."""
    from moneybin.connectors.gsheet.connection_service import GSheetPurgePlan

    service = MagicMock()
    service.plan_purge.return_value = GSheetPurgePlan(
        "conn_abc123",
        {"adapter": "transactions"},
        (),
        (),
        {"connections": 1, "raw_rows": 1200, "raw_account_rows": 34, "views": 1},
    )
    mock_build.return_value.__enter__.return_value = service

    def noninteractive_policy(*, no_pager: bool = False) -> object:
        return MagicMock(interactive=False)

    monkeypatch.setattr(
        "moneybin.cli.commands.gsheet.get_terminal_policy",
        noninteractive_policy,
    )
    result = runner.invoke(app, ["gsheet", "disconnect", "conn_abc123", "--purge"])
    assert result.exit_code == 1
    service.disconnect.assert_not_called()
    assert "--yes" in result.stderr or "--yes" in result.output


def _make_detection_with_note() -> DetectionResult:
    detection = _make_detection()
    return replace(
        detection,
        notes=[
            "Duplicate header(s) renamed: Amount -> Amount_duplicated_0. "
            "Only the first column of each duplicated name is matched to a "
            "field; the renamed copies are not imported."
        ],
    )


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_connect_text_output_shows_detection_notes(
    mock_build: MagicMock,
) -> None:
    """Text is the default surface, so a note only in --output json is invisible."""
    service = MagicMock()
    service.connect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection_with_note(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(
        app,
        [
            "gsheet",
            "connect",
            "https://docs.google.com/spreadsheets/d/ssid_xyz/edit#gid=0",
            "--new-account",
            "Checking",
        ],
    )

    assert result.exit_code == 0, result.output
    # cli.md routes diagnostics to stderr so stdout stays pure data: a warning
    # mixed into stdout is captured by a redirect as though it were output.
    assert "Amount_duplicated_0" in (result.stderr or "")
    assert "Amount_duplicated_0" not in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_reconnect_text_output_shows_detection_notes(
    mock_build: MagicMock,
) -> None:
    """Reconnect renames duplicates too, and its text output never said so."""
    service = MagicMock()
    service.reconnect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection_with_note(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(app, ["gsheet", "reconnect", "conn_abc123"])

    assert result.exit_code == 0, result.output
    # cli.md routes diagnostics to stderr so stdout stays pure data: a warning
    # mixed into stdout is captured by a redirect as though it were output.
    assert "Amount_duplicated_0" in (result.stderr or "")
    assert "Amount_duplicated_0" not in result.stdout


@pytest.mark.unit
@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_reconnect_json_output_carries_detection_notes(
    mock_build: MagicMock,
) -> None:
    """The reconnect JSON payload omitted notes entirely; connect's carries them."""
    service = MagicMock()
    service.reconnect.return_value = ConnectResult(
        connection=_make_connection(),
        detection=_make_detection_with_note(),
        initial_pull=_make_load_result(),
    )
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(
        app, ["gsheet", "reconnect", "conn_abc123", "--output", "json"]
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)["data"]
    notes = " ".join(payload["detection"]["detection_notes"])
    assert "Amount_duplicated_0" in notes
