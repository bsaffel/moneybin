"""Tests for the top-level `moneybin review` command and deprecated `transactions review` alias."""

import dataclasses
import json
import re
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.transactions.review import (
    _QUEUES,  # pyright: ignore[reportPrivateUsage]  # pinned to ReviewStatus
)
from moneybin.cli.main import app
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
    for _field, label in _QUEUES.values():
        assert label.lower() in out


def test_review_types_cover_every_counted_queue() -> None:
    """A queue in the total must have its own row and `--type` value."""
    assert {field for field, _label in _QUEUES.values()} == {
        field.name for field in dataclasses.fields(ReviewStatus)
    }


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
    assert set(payload) == {field.name for field in dataclasses.fields(ReviewStatus)}
    assert total == sum(payload.values())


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


_STATUS = ReviewStatus(
    matches_pending=0,
    categorize_pending=0,
    account_links_pending=0,
    merchant_links_pending=0,
    security_links_pending=0,
    investment_matches_pending=0,
    account_names_pending=0,
    auto_rules_pending=2,
    rule_conflicts_pending=3,
    source_categories_pending=4,
)
_SCRIPTED_QUEUES = [
    ("auto-rules", "auto_rules_pending", 2, "categorize auto review"),
    ("rule-conflicts", "rule_conflicts_pending", 3, "rules list-conflicts"),
    ("source-categories", "source_categories_pending", 4, "mappings pending"),
]


@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.services.review_service.ReviewService.status", return_value=_STATUS)
def test_review_text_names_the_command_for_queues_it_cannot_walk(
    _status: MagicMock, _get_db: MagicMock
) -> None:
    result = runner.invoke(app, ["review"])

    assert result.exit_code == 0, result.output
    assert re.search(r"Total:?\s+9\b", result.output)
    for _type, _field, _count, command in _SCRIPTED_QUEUES:
        assert command in " ".join(result.output.split())


@pytest.mark.parametrize("type_,field,count,command", _SCRIPTED_QUEUES)
@patch("moneybin.cli.commands.transactions.review.get_database")
@patch("moneybin.services.review_service.ReviewService.status", return_value=_STATUS)
def test_review_type_filters_to_a_scripted_queue(
    _status: MagicMock,
    _get_db: MagicMock,
    type_: str,
    field: str,
    count: int,
    command: str,
) -> None:
    result = runner.invoke(app, ["review", "--type", type_, "--output", "json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"] == {field: count}


@pytest.mark.parametrize("type_,field,count,command", _SCRIPTED_QUEUES)
def test_review_interactive_points_a_scripted_queue_at_its_command(
    type_: str, field: str, count: int, command: str
) -> None:
    result = runner.invoke(app, ["review", "--interactive", "--type", type_])

    assert result.exit_code == 2
    assert command in " ".join(result.output.replace("│", " ").split())
