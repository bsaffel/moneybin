"""Tests for the `system status` CLI command."""

import json
from datetime import date
from typing import get_args
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.config import get_current_profile
from moneybin.privacy.payloads.reviews import ReviewQueueKind
from moneybin.services.review_service import ReviewStatus
from moneybin.services.system_service import SystemStatus

runner = CliRunner()


def test_system_status_help() -> None:
    result = runner.invoke(app, ["system", "status", "--help"])
    assert result.exit_code == 0
    assert "--output" in result.output
    assert "--quiet" in result.output


@patch("moneybin.cli.commands.system.get_database")
def test_system_status_text_output(mock_get_db: MagicMock) -> None:
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    # SystemService runs 3 queries + 2 service-delegated queries; mock all to 0
    mock_db.execute.return_value.fetchone.return_value = (0, None, None)

    result = runner.invoke(app, ["system", "status"])
    assert result.exit_code == 0
    out = result.output.lower()
    assert "system status" in out
    assert "accounts" in out
    assert "transactions" in out
    assert "matches pending" in out
    assert "uncategorized" in out
    assert "reviews pending" in out
    assert "local:exports" in out
    assert "ready" in out


def _fixed_status() -> SystemStatus:
    return SystemStatus(
        profile_kind="sample",
        accounts_count=2,
        transactions_count=5,
        transactions_date_range=(date(2025, 1, 1), date(2025, 3, 31)),
        last_import_at=None,
        review=ReviewStatus({
            "matches": 1,
            "categorization": 2,
            "account_links": 3,
            "merchant_links": 4,
            "security_links": 5,
            "investment_matches": 6,
            "account_names": 7,
            "auto_rules": 8,
            "rule_conflicts": 9,
            "source_categories": 10,
        }),
        categorize_pending=3,
        transforms_pending=False,
        transforms_last_apply_at=None,
        schema_drift={},
    )


@pytest.fixture
def _status_reads(monkeypatch: pytest.MonkeyPatch) -> MagicMock:  # pyright: ignore[reportUnusedFunction]  # fixture used by name
    """Stub the reads behind `system status --output json` with fixed values."""

    def fixed_status(_self: object) -> SystemStatus:
        return _fixed_status()

    def no_gsheets(_self: object) -> list[dict[str, object]]:
        return []

    def no_connections(_path: object) -> dict[str, list[dict[str, object]]]:
        return {"writers": [], "readers": []}

    service = "moneybin.services.system_service"
    monkeypatch.setattr(f"{service}.SystemService.status", fixed_status)
    monkeypatch.setattr(f"{service}.SystemService.gsheet_connections", no_gsheets)
    monkeypatch.setattr(f"{service}.database_connections", no_connections)
    get_db = MagicMock()
    monkeypatch.setattr("moneybin.cli.commands.system.get_database", get_db)
    return get_db


@pytest.mark.usefixtures("_status_reads")
def test_system_status_text_names_the_profile_and_marks_sample_data() -> None:
    result = runner.invoke(app, ["system", "status"])
    assert result.exit_code == 0, result.output
    assert f"{get_current_profile()} (sample data)" in result.stdout


@pytest.mark.usefixtures("_status_reads")
def test_system_status_json_output_is_the_mcp_sectioned_shape() -> None:
    """The CLI emits `system_status(sections=["overview", "exports"])`'s data."""
    result = runner.invoke(app, ["system", "status", "--output", "json"])
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["summary"]["sensitivity"] == "medium"
    assert envelope["summary"]["total_count"] == 2
    data = envelope["data"]
    assert data["kind"] == "sections"
    overview, exports = data["sections"]
    assert overview["kind"] == "overview"
    assert overview["overview"]["profile"] == {
        "name": get_current_profile(),
        "kind": "sample",
    }
    assert overview["overview"]["accounts"] == {"count": 2, "withheld": 0}
    assert overview["overview"]["transactions"]["date_range"] == [
        "2025-01-01",
        "2025-03-31",
    ]
    assert overview["overview"]["matches"] == {"pending_review": 1}
    assert overview["overview"]["categorization"] == {
        "uncategorized": 3,
        "pending_review": 2,
    }
    assert exports == {
        "kind": "exports",
        "destinations": [
            {
                "name": "local:exports",
                "kind": "local",
                "ready": True,
                "write_capable": True,
                "reasons": [],
            }
        ],
    }


@pytest.mark.usefixtures("_status_reads")
def test_system_status_json_counts_every_review_queue() -> None:
    """Each `reviews` kind has its own block, and `reviews` lists them all."""
    result = runner.invoke(app, ["system", "status", "--output", "json"])
    assert result.exit_code == 0, result.output
    overview = json.loads(result.stdout)["data"]["sections"][0]["overview"]

    counts = {
        kind: overview[kind]["pending_review"] for kind in get_args(ReviewQueueKind)
    }
    assert counts == {
        "matches": 1,
        "categorization": 2,
        "account_links": 3,
        "merchant_links": 4,
        "security_links": 5,
        "investment_matches": 6,
        "account_names": 7,
        "auto_rules": 8,
        "rule_conflicts": 9,
        "source_categories": 10,
    }
    assert overview["reviews"] == {
        "pending_review": 47,
        "suggestions": 8,
        "queues": counts,
    }


def test_system_status_json_reports_a_held_lock_as_an_error_envelope(
    _status_reads: MagicMock,
) -> None:
    """Unlike MCP's degraded overview, the CLI surfaces the lock and exits 1."""
    from moneybin.database import DatabaseLockError

    _status_reads.side_effect = DatabaseLockError("held by another process")

    result = runner.invoke(app, ["system", "status", "--output", "json"])

    assert result.exit_code == 1
    envelope = json.loads(result.stdout)
    assert envelope["status"] == "error"
    assert envelope["data"] == []


@pytest.mark.usefixtures("_status_reads")
def test_system_status_json_uses_typed_privacy_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_event: dict[str, object] = {}

    monkeypatch.setattr(
        "moneybin.cli.output.write_privacy_event",
        captured_event.update,
    )

    result = runner.invoke(app, ["system", "status", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert captured_event["sensitivity"] == "medium"
    assert "user_note" in captured_event["classes_returned"]  # type: ignore[operator]


@pytest.mark.usefixtures("_status_reads")
def test_system_status_text_and_json_share_export_readiness_reasons() -> None:
    from moneybin.exports.service import (
        ExportDestinationReadiness,
        ExportReadinessStatus,
    )

    readiness = ExportReadinessStatus(
        destinations=(
            ExportDestinationReadiness(
                name="dashboard",
                kind="sheets",
                ready=False,
                write_capable=False,
                reasons=(
                    "invalid_managed_tab_prefix",
                    "sheets_write_authorization_required",
                ),
            ),
        )
    )

    with patch(
        "moneybin.exports.service.ExportService.status",
        return_value=readiness,
    ):
        text_result = runner.invoke(app, ["system", "status"])
        json_result = runner.invoke(
            app,
            ["system", "status", "--output", "json"],
        )

    assert text_result.exit_code == 0
    assert "invalid_managed_tab_prefix" in text_result.stdout
    assert "sheets_write_authorization_required" in text_result.stdout
    exports = json.loads(json_result.stdout)["data"]["sections"][1]
    assert exports["destinations"][0]["reasons"] == [
        "invalid_managed_tab_prefix",
        "sheets_write_authorization_required",
    ]


@patch("moneybin.cli.commands.system.get_database")
def test_system_status_pages_all_configured_destinations_and_no_pager_keeps_them(
    mock_get_db: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Destination status is unbounded configuration, so it stays one pageable answer."""
    from moneybin.exports.service import (
        ExportDestinationReadiness,
        ExportReadinessStatus,
    )

    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_db.execute.return_value.fetchone.return_value = (0, None, None)
    readiness = ExportReadinessStatus(
        destinations=tuple(
            ExportDestinationReadiness(
                name=f"destination-{index}",
                kind="local",
                ready=True,
                write_capable=True,
                reasons=(),
            )
            for index in range(8)
        )
    )
    policy = TerminalPolicy(
        output="text",
        interactive=True,
        page=True,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=80,
        height=1,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )
    monkeypatch.setattr(
        "moneybin.cli.commands.system.get_terminal_policy",
        lambda *, no_pager=False: policy,
    )
    pages: list[str] = []

    def capture_page(text: str, **_kwargs: object) -> bool:
        pages.append(text)
        return True

    monkeypatch.setattr("moneybin.cli.pager.page_text", capture_page)
    with patch("moneybin.exports.service.ExportService.status", return_value=readiness):
        paged = runner.invoke(app, ["system", "status"])
        direct = runner.invoke(app, ["system", "status", "--no-pager"])

    assert paged.exit_code == direct.exit_code == 0
    assert pages and "destination-7" in pages[0]
    assert "destination-7" in direct.stdout
