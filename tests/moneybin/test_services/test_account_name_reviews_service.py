"""The queue of accounts whose names MoneyBin suggested (account-names.md R19-20)."""

from __future__ import annotations

import json
from contextlib import nullcontext
from dataclasses import replace
from datetime import date
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.interactive_review import run_review
from moneybin.cli.main import app
from moneybin.cli.utils import get_terminal_policy
from moneybin.database import Database
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.services.account_name_reviews_service import AccountNameReviewsService
from moneybin.services.account_service import AccountService
from moneybin.services.doctor_service import DoctorService
from tests.moneybin.db_helpers import create_core_tables, name_account


@pytest.fixture()
def named(db: Database) -> Database:
    """Two accounts asked about; the first has transactions."""
    create_core_tables(db)
    db.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, account_name, account_type, institution_name, source_type)
        VALUES
            ('acct_a', 'Example Checking', 'CHECKING', 'Example Bank', 'ofx'),
            ('acct_b', 'Example Savings', 'SAVINGS', 'Example Bank', 'ofx')
        """
    )
    name_account(db, "acct_a", "Example Checking")
    name_account(db, "acct_b", "Example Savings")
    for transaction_id, day in (("t1", "2026-02-03"), ("t2", "2026-05-06")):
        db.execute(
            """
            INSERT INTO core.fct_transactions
                (transaction_id, account_id, transaction_date, amount,
                 currency_code, source_type)
            VALUES (?, 'acct_a', ?, -1.00, 'USD', 'ofx')
            """,
            [transaction_id, day],
        )
    reviews = AccountNameReviewsRepo(db)
    reviews.open("acct_a", actor="system")
    reviews.open("acct_b", actor="system")
    return db


def _propose_merge(db: Database, *, status: str = "pending") -> None:
    repo = AccountLinkDecisionsRepo(db)
    repo.insert(
        decision_id="d1",
        provisional_account_id="acct_a",
        candidate_account_id="acct_b",
        confidence_score=0.8,
        match_signals={"signal": "institution_last4", "value": "synthetic"},
        decided_by="auto",
        actor="test",
    )
    if status != "pending":
        repo.update_status(
            "d1",
            status=status,
            decided_by="user",
            actor="test",
            provisional_account_name="Example Checking",
            candidate_account_name="Example Savings",
        )


def test_pending_carries_what_identifies_the_account(named: Database) -> None:
    named.execute(
        "UPDATE core.dim_accounts SET last_four = '1234' WHERE account_id = 'acct_a'"
    )
    first, second = AccountNameReviewsService(named).pending()
    assert (first.account_id, first.account_name) == ("acct_a", "Example Checking")
    assert first.institution_name == "Example Bank"
    assert first.account_subtype == "CHECKING"
    assert first.last_four == "1234"
    assert first.first_transaction_date == date(2026, 2, 3)
    assert first.last_transaction_date == date(2026, 5, 6)
    assert first.transaction_count == 2
    # An account with no transactions is still asked about.
    assert (second.account_id, second.transaction_count) == ("acct_b", 0)
    assert second.first_transaction_date is None


def test_limit_bounds_the_rows_not_the_count(named: Database) -> None:
    service = AccountNameReviewsService(named)
    assert [row.account_id for row in service.pending(limit=1)] == ["acct_a"]
    assert service.count_pending() == 2


@pytest.mark.parametrize(
    ("name", "status"), [("Example Checking", "kept"), ("Household", "renamed")]
)
def test_naming_the_account_moves_it_to_history(
    named: Database, name: str, status: str
) -> None:
    AccountService(named).settings_update("acct_a", actor="cli", account_name=name)
    service = AccountNameReviewsService(named)
    assert [row.account_id for row in service.pending()] == ["acct_b"]
    (settled,) = service.history()
    assert (settled.account_id, settled.status) == ("acct_a", status)
    assert settled.decided_by == "cli"
    assert service.count_history() == 1


def test_an_undecided_merge_holds_back_both_accounts(named: Database) -> None:
    _propose_merge(named)
    service = AccountNameReviewsService(named)
    assert service.pending() == []
    assert service.count_pending() == 0


def test_a_rejected_merge_lets_the_question_through(named: Database) -> None:
    _propose_merge(named, status="rejected")
    assert AccountNameReviewsService(named).count_pending() == 2


def test_an_account_core_has_not_built_waits(named: Database) -> None:
    AccountNameReviewsRepo(named).open("acct_unbuilt", actor="system")
    assert AccountNameReviewsService(named).count_pending() == 2


def test_no_tables_is_an_empty_queue(db: Database) -> None:
    db.execute("DROP TABLE app.account_name_reviews")
    service = AccountNameReviewsService(db)
    assert (service.count_pending(), service.count_history()) == (0, 0)
    assert (service.pending(), service.history()) == ([], [])


def test_doctor_does_not_report_an_open_review(named: Database) -> None:
    def outcomes() -> dict[str, str]:
        return {r.name: r.status for r in DoctorService(named).run_all().invariants}

    with_open = outcomes()
    assert with_open["app_audit_coverage_account_name_reviews"] == "pass"
    for account_id in ("acct_a", "acct_b"):
        AccountNameReviewsRepo(named).close(account_id, status="kept", actor="test")
    assert outcomes() == with_open


def _review(
    db: Database, *actions: str, typed: tuple[str, ...] = ()
) -> list[tuple[str, str]]:
    """Walk the queue in the CLI; return each account's stored name and status."""
    policy = replace(get_terminal_policy(), interactive=True)
    module = "moneybin.cli.commands.interactive_review"
    with (
        patch(
            f"{module}.get_database", side_effect=[nullcontext(db) for _ in range(20)]
        ),
        patch(f"{module}.choose_required", side_effect=actions),
        patch(f"{module}.typer.prompt", side_effect=typed),
    ):
        run_review("account-names", 10, policy)
    return db.execute(
        """
        SELECT n.account_name, r.status
        FROM app.account_name_reviews AS r
        JOIN app.account_names AS n ON n.account_id = r.account_id AND n.is_current
        ORDER BY r.account_id
        """
    ).fetchall()


def test_cli_review_keeps_one_name_and_changes_the_other(
    named: Database, capsys: pytest.CaptureFixture[str]
) -> None:
    """A name another account holds is refused and asked for again."""
    assert _review(
        named, "keep", "rename", typed=("Example Checking", "Rainy Day")
    ) == [("Example Checking", "kept"), ("Rainy Day", "renamed")]
    captured = capsys.readouterr()
    assert "Another account has, or used to have, that name." in captured.err
    assert "2026-02-03 to 2026-05-06" in captured.out


def test_cli_review_skip_leaves_the_question_open(named: Database) -> None:
    assert _review(named, "skip", "quit") == [
        ("Example Checking", "pending"),
        ("Example Savings", "pending"),
    ]


@pytest.mark.parametrize("output", ["text", "json"])
def test_cli_review_lists_the_accounts_to_name(named: Database, output: str) -> None:
    with patch(
        "moneybin.cli.commands.transactions.review.get_database",
        return_value=nullcontext(named),
    ):
        result = CliRunner().invoke(
            app, ["review", "--type", "account-names", "--output", output]
        )
    assert result.exit_code == 0, result.output
    if output == "text":
        assert "Example Checking" in result.output
        assert "--account-name" in result.output
        return
    data = json.loads(result.stdout)["data"]
    assert data["account_names_pending"] == 2
    assert [a["account_id"] for a in data["accounts"]] == ["acct_a", "acct_b"]
