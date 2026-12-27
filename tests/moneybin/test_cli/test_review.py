"""Tests for the top-level `moneybin review` command."""

import json
import re
import shlex
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.adapters import system_status_adapters as status_adapters
from moneybin.cli.commands import review as review_command_module
from moneybin.cli.main import app
from moneybin.services import review_service
from moneybin.services.matching_service import PENDING_MATCHES_HINT
from moneybin.services.review_queues import REVIEW_QUEUES, ReviewQueue
from moneybin.services.review_service import ReviewStatus

runner = CliRunner()


@patch("moneybin.cli.commands.review.get_database")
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


@patch("moneybin.cli.commands.review.get_database")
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
    """`moneybin review --help` offers the shared flags."""
    result = runner.invoke(app, ["review", "--help"])
    assert result.exit_code == 0
    out = result.output
    assert "--status" in out
    assert "--type" in out
    assert "--no-pager" in out


@patch("moneybin.cli.commands.review.get_database")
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


@patch("moneybin.cli.commands.review.get_database")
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


@patch("moneybin.cli.commands.review.get_database")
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


@patch("moneybin.cli.commands.review.get_database")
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


@patch("moneybin.cli.commands.review.get_database")
@patch("moneybin.services.review_service.ReviewService.status", return_value=_STATUS)
def test_review_quiet_drops_only_the_next_step(
    _status: MagicMock, _get_db: MagicMock
) -> None:
    """`--quiet` keeps the counts and leaves out the suggestion."""
    full = runner.invoke(app, ["review", "--status"])
    quiet = runner.invoke(app, ["review", "--status", "--quiet"])
    assert full.exit_code == quiet.exit_code == 0
    assert "moneybin review" in full.stdout
    assert "moneybin review" not in quiet.stdout
    for queue in REVIEW_QUEUES:
        assert queue.label in quiet.stdout


@patch("moneybin.cli.commands.review.get_database")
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
@patch("moneybin.cli.commands.review.get_database")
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


def test_review_type_invalid() -> None:
    result = runner.invoke(app, ["review", "--type", "bogus", "--status"])
    assert result.exit_code != 0


def test_interactive_requires_a_terminal() -> None:
    """A scripted call fails before the terminal workflow can ask for input."""
    result = runner.invoke(app, ["review", "--interactive"])
    assert result.exit_code == 2
    assert "requires a terminal" in result.output.lower()


def test_status_and_interactive_are_not_combined() -> None:
    result = runner.invoke(app, ["review", "--status", "--interactive"])
    assert result.exit_code == 2
    assert "different modes" in result.output


@patch("moneybin.cli.commands.review.get_database")
def test_pending_matches_hint_is_runnable(_get_db: MagicMock) -> None:
    """Run the commands the hint prints; a usage error means a published dead end."""
    commands = re.findall(r"'moneybin (review [^']+)'", PENDING_MATCHES_HINT)
    assert len(commands) == 2
    for command in commands:
        args = shlex.split(command.replace("<match-id>", "deadbeefcafe"))
        result = runner.invoke(app, args)
        assert result.exit_code != 2, f"`moneybin {command}`: {result.output}"


def test_scripted_categorization_discovery_and_rejection_persists_versioned_status(
    db: object,
) -> None:
    from contextlib import nullcontext
    from typing import cast

    from moneybin.database import Database
    from moneybin.repositories.categorization_decisions_repo import (
        CategorizationDecisionsRepo,
    )
    from tests.moneybin.db_helpers import create_core_tables

    database = cast(Database, db)
    create_core_tables(database)
    database.execute("""
        INSERT INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, amount,
             currency_code, description, source_type)
        VALUES ('scripted-transaction', 'synthetic-account', DATE '2026-10-15',
                -1.00, 'USD', 'Synthetic purchase', 'manual')
    """)
    database.execute("""INSERT INTO core.dim_accounts (account_id, account_name, archived)
                       VALUES ('synthetic-account', 'Synthetic account', FALSE)""")
    from tests.moneybin.db_helpers import derive_is_categorizable

    database.execute("UPDATE core.fct_transactions SET is_transfer = FALSE")
    derive_is_categorizable(database)
    with (
        patch(
            "moneybin.cli.commands.review.get_database",
            return_value=nullcontext(database),
        ),
        patch(
            "moneybin.cli.commands.transactions.categorize.get_database",
            return_value=nullcontext(database),
        ) as read_database,
    ):
        pending = runner.invoke(
            app, ["transactions", "categorize", "pending", "--output", "json"]
        )
        assert pending.exit_code == 0, pending.output
        pending_row = json.loads(pending.stdout)["data"]["transactions"][0]
        assert pending_row["transaction_id"] == "scripted-transaction"
        decision_id = pending_row["decision_id"]
        assert decision_id
        repo = CategorizationDecisionsRepo(database)
        assert repo.fetch_by_id(decision_id) is None
        assert read_database.call_args.kwargs == {"read_only": True}
        text_pending = runner.invoke(app, ["transactions", "categorize", "pending"])
        assert text_pending.exit_code == 0, text_pending.output
        assert decision_id in text_pending.stdout

        rejected = runner.invoke(
            app,
            [
                "review",
                "decide",
                decision_id,
                "reject",
                "--type",
                "categorize",
                "--output",
                "json",
            ],
        )
        assert rejected.exit_code == 0, rejected.output
        receipt = json.loads(rejected.stdout)["data"]
        stored = repo.fetch_by_id(decision_id)
        assert stored is not None
        assert stored["status"] == "rejected"
        assert stored["attempt_number"] == 1
        assert receipt["results"][0]["decision_id"] == decision_id
        assert receipt["results"][0]["status"] == stored["status"]
        audit_operation = database.execute(
            "SELECT DISTINCT operation_id FROM app.audit_log WHERE target_table = 'categorization_decisions' AND target_id = ?",
            [decision_id],
        ).fetchall()
        assert audit_operation == [(receipt["operation_id"],)]
        after = runner.invoke(
            app, ["transactions", "categorize", "pending", "--output", "json"]
        )
        after_row = json.loads(after.stdout)["data"]["transactions"][0]
        assert after_row["transaction_id"] == "scripted-transaction"
        assert after_row["decision_id"] is None

        for invalid_id in (decision_id, "cat_missing"):
            invalid = runner.invoke(
                app,
                [
                    "review",
                    "decide",
                    invalid_id,
                    "reject",
                    "--type",
                    "categorize",
                    "--output",
                    "json",
                ],
            )
            assert invalid.exit_code == 1, invalid.output
            assert json.loads(invalid.stdout)["error"] is not None
        assert database.execute(
            "SELECT COUNT(*) FROM app.categorization_decisions"
        ).fetchone() == (1,)


def test_scripted_categorization_rejection_refuses_transaction_no_longer_eligible(
    db: object,
) -> None:
    """A queued decision cannot suppress categorization after eligibility moves."""
    from contextlib import nullcontext
    from typing import cast

    from moneybin.database import Database
    from moneybin.repositories.categorization_decisions_repo import (
        CategorizationDecisionsRepo,
    )
    from tests.moneybin.db_helpers import (
        create_core_tables,
        derive_is_categorizable,
    )

    database = cast(Database, db)
    create_core_tables(database)
    database.execute("""
        INSERT INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, amount,
             currency_code, description, source_type, is_transfer)
        VALUES ('stale-scripted-transaction', 'synthetic-account', DATE '2026-10-15',
                -1.00, 'USD', 'Synthetic purchase', 'manual', FALSE)
    """)
    database.execute("""INSERT INTO core.dim_accounts (account_id, account_name, archived)
                       VALUES ('synthetic-account', 'Synthetic account', FALSE)""")
    derive_is_categorizable(database)
    with (
        patch(
            "moneybin.cli.commands.review.get_database",
            return_value=nullcontext(database),
        ),
        patch(
            "moneybin.cli.commands.transactions.categorize.get_database",
            return_value=nullcontext(database),
        ),
    ):
        pending = runner.invoke(
            app, ["transactions", "categorize", "pending", "--output", "json"]
        )
        assert pending.exit_code == 0, pending.output
        decision_id = json.loads(pending.stdout)["data"]["transactions"][0][
            "decision_id"
        ]
        assert decision_id

        database.execute("""
            UPDATE core.fct_transactions
            SET is_transfer = TRUE
            WHERE transaction_id = 'stale-scripted-transaction'
        """)
        derive_is_categorizable(database)

        rejected = runner.invoke(
            app,
            [
                "review",
                "decide",
                decision_id,
                "reject",
                "--type",
                "categorize",
                "--output",
                "json",
            ],
        )

    assert rejected.exit_code == 1, rejected.output
    assert json.loads(rejected.stdout)["error"] is not None
    assert CategorizationDecisionsRepo(database).fetch_by_id(decision_id) is None
