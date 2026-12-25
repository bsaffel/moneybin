"""Tests for the top-level `moneybin review` command and deprecated `transactions review` alias."""

import json
import re
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.adapters import system_status_adapters as status_adapters
from moneybin.cli.commands.transactions import review as review_command_module
from moneybin.cli.main import app
from moneybin.services import review_service
from moneybin.services.review_queues import REVIEW_QUEUES, ReviewQueue
from moneybin.services.review_service import ReviewStatus

runner = CliRunner()


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_status_flag(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --status` returns counts including account_links_pending."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(app, ["review", "--status"])
    assert result.exit_code == 0
    out = result.output.lower()
    # Labels are the text view's only record of a queue, so check each one.
    for queue in REVIEW_QUEUES:
        assert queue.label.lower() in out


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_json_output(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --status --output json` counts every queue."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(app, ["review", "--status", "--output", "json"])
    assert result.exit_code == 0
    envelope = json.loads(result.stdout)
    payload = envelope["data"]
    total = payload.pop("total")
    suggestions = payload.pop("suggestions")
    assert set(payload) == {queue.count_field for queue in REVIEW_QUEUES}
    assert total + suggestions == sum(payload.values())


def test_review_help_includes_standard_flags() -> None:
    """`moneybin review --help` shows the same flags as `transactions review`."""
    result = runner.invoke(app, ["review", "--help"])
    assert result.exit_code == 0
    out = result.output
    assert "--status" in out
    assert "--type" in out
    assert "--no-pager" in out


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_transactions_review_alias_warns_deprecated(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin transactions review --status` emits a deprecation warning to stderr."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    # CliRunner mixes stdout + stderr into result.output
    result = runner.invoke(app, ["transactions", "review", "--status"])
    assert result.exit_code == 0
    combined = result.output.lower()
    assert "deprecated" in combined or "moneybin review" in combined


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_transactions_review_alias_still_works(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin transactions review --status` still runs and exits 0 (backward compat)."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(app, ["transactions", "review", "--status"])
    assert result.exit_code == 0


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_type_account_links_status_text(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --type account-links --status` shows only the account-link count (text)."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(app, ["review", "--type", "account-links", "--status"])
    assert result.exit_code == 0
    out = result.output.lower()
    # Only the account-links queue appears in text output for --type account-links
    assert "account" in out or "link" in out or "decision" in out
    # The other queues must NOT appear when --type filters to account-links
    assert "match" not in out
    assert "categori" not in out


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_type_account_links_status_json(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --type account-links --status --output json` returns only account_links_pending."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(
        app, ["review", "--type", "account-links", "--status", "--output", "json"]
    )
    assert result.exit_code == 0
    envelope = json.loads(result.stdout)
    payload = envelope["data"]
    assert "account_links_pending" in payload
    # Per-type JSON must NOT include the other queue fields
    assert "matches_pending" not in payload
    assert "categorize_pending" not in payload


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_type_security_links_status_text(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --type security-links --status` shows only the security-link count (text)."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(app, ["review", "--type", "security-links", "--status"])
    assert result.exit_code == 0
    out = result.output.lower()
    assert "security-link" in out
    # The other queues must NOT appear when --type filters to security-links
    assert "match" not in out
    assert "categori" not in out


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.config.get_settings")
def test_review_type_security_links_status_json(
    mock_get_settings: MagicMock, mock_get_db: MagicMock
) -> None:
    """`moneybin review --type security-links --status --output json` returns only security_links_pending."""
    mock_db = MagicMock()
    mock_get_db.return_value.__enter__.return_value = mock_db
    mock_get_settings.return_value = MagicMock()
    mock_db.execute.return_value.fetchone.return_value = (0,)

    result = runner.invoke(
        app, ["review", "--type", "security-links", "--status", "--output", "json"]
    )
    assert result.exit_code == 0
    envelope = json.loads(result.stdout)
    payload = envelope["data"]
    assert "security_links_pending" in payload
    # Per-type JSON must NOT include the other queue fields
    assert "matches_pending" not in payload
    assert "categorize_pending" not in payload


_STATUS = ReviewStatus({
    queue.kind: count for count, queue in enumerate(REVIEW_QUEUES, start=1)
})


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.services.review_service.ReviewService.status", return_value=_STATUS)
def test_review_text_counts_suggestions_apart(
    _status: MagicMock, _get_db: MagicMock
) -> None:
    result = runner.invoke(app, ["review"])

    assert result.exit_code == 0, result.output
    assert re.search(r"Total:?\s+45\b", result.output)
    needed, suggestions = result.output.split("Optional suggestions")
    assert "Suggested automatic rules" not in needed
    assert re.search(r"Suggested automatic rules:?\s+10\b", suggestions)
    assert "moneybin review --interactive" in result.output


@pytest.mark.parametrize("queue", REVIEW_QUEUES, ids=lambda queue: queue.kind)
@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.services.review_service.ReviewService.status", return_value=_STATUS)
def test_review_type_filters_to_any_declared_queue(
    _status: MagicMock, _get_db: MagicMock, queue: ReviewQueue
) -> None:
    result = runner.invoke(
        app, ["review", "--type", queue.cli_type, "--output", "json"]
    )

    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)["data"]
    assert data[queue.count_field] == _STATUS.counts[queue.kind]


def test_a_newly_declared_queue_reaches_every_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One entry in the registry shows up in all three places people look."""
    from moneybin.mcp.tools import reviews as mcp_reviews

    added = ReviewQueue(
        kind=cast(Any, "receipts"),
        cli_type="receipts",
        label="Receipts to match",
        count_field="receipts_pending",
        count_pending=lambda _db: 7,
        count_history=lambda _db: 0,
    )
    for module in (review_service, review_command_module, status_adapters):
        monkeypatch.setattr(module, "REVIEW_QUEUES", (added,))
    get_db = MagicMock()
    monkeypatch.setattr(review_command_module, "get_database", get_db)

    review = json.loads(runner.invoke(app, ["review", "--output", "json"]).stdout)

    assert review["data"] == {"receipts_pending": 7, "total": 7, "suggestions": 0}
    assert (
        mcp_reviews._review_count(  # pyright: ignore[reportPrivateUsage]
            get_db, added, "pending"
        )
        == 7
    )
    overview = status_adapters.locked_overview_payload(
        status_adapters.database_connections_info({"writers": [], "readers": []})
    )
    assert overview.reviews.queues == {"receipts": 0}
