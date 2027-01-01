"""`moneybin review --interactive` decides every queue it counts."""

from collections.abc import Generator
from contextlib import nullcontext
from dataclasses import replace
from typing import Any
from unittest.mock import patch

import pytest

from moneybin import error_codes
from moneybin.cli.commands import interactive_review
from moneybin.cli.commands.interactive_review import (
    LeftPendingError,
    ReviewItem,
    SavedDecisionError,
    apply_decision,
    load_items,
    run_review,
)
from moneybin.cli.terminal import TerminalPolicy
from moneybin.cli.utils import get_terminal_policy
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization._shared import CategorizationRuleInput
from moneybin.services.review_queues import REVIEW_QUEUES
from tests.moneybin.db_helpers import (
    add_user_categories,
    create_core_tables,
    ensure_category,
)


@pytest.fixture
def policy() -> TerminalPolicy:
    return replace(get_terminal_policy(), interactive=True)


@pytest.fixture
def review_db(db: Database) -> Generator[Database, None, None]:
    """One connection behind both the reads and the writes of a session."""
    create_core_tables(db)
    with patch.object(interactive_review, "get_database", return_value=nullcontext(db)):
        yield db


def _choosing(*answers: str):  # a patch object
    return patch.object(interactive_review, "choose_required", side_effect=answers)


def _conflict(db: Database) -> ReviewItem:
    add_user_categories(db, "Food & Drink", "Travel")
    service = CategorizationService(db)
    for category in ("Food & Drink", "Travel"):
        service.create_rules(
            [
                CategorizationRuleInput(
                    name=category,
                    merchant_pattern="COFFEE",
                    category=category,
                    subcategory=None,
                    match_type="contains",
                    priority=100,
                )
            ],
            created_by="user",
        )
    (item,) = load_items("rule-conflicts")
    return item


def _active_rules(db: Database) -> list[tuple[str, int]]:
    return db.execute(
        "SELECT category, priority FROM app.categorization_rules JOIN core.dim_categories USING (category_id) "
        "WHERE categorization_rules.is_active ORDER BY priority"
    ).fetchall()


def _term(db: Database) -> ReviewItem:
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE prep.int_transactions__matched (transaction_id VARCHAR, "
        "source_transaction_id VARCHAR, source_type VARCHAR, "
        "source_origin VARCHAR, category VARCHAR, subcategory VARCHAR)"
    )
    db.execute(
        "INSERT INTO prep.int_transactions__matched VALUES "
        "('t1', 't1', 'csv', 'exporter', 'Coffee Shops', NULL)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, amount, "
        "transaction_date) VALUES ('t1', -4.50, '2026-01-01')"
    )
    (item,) = load_items("source-categories")
    return item


def _suggested_rule(db: Database, pattern: str = "ACME COFFEE") -> ReviewItem:
    db.execute(
        """
        INSERT INTO app.proposed_rules (proposed_rule_id, merchant_pattern, match_type, category_id, trigger_count, sample_txn_ids)
        VALUES ('proposal', ?, 'contains', ?, 3, ['t1'])
        """,
        [pattern, ensure_category(db, "Food & Drink")],
    )
    (item,) = load_items("auto-rules")
    return item


@pytest.mark.parametrize("queue", REVIEW_QUEUES, ids=lambda queue: queue.kind)
def test_every_declared_queue_can_be_walked(db: Database, queue: object) -> None:
    """A queue that is counted but has no loader would strand its items."""
    assert load_items(queue.cli_type, db=db) == []  # type: ignore[attr-defined]


def test_an_undeclared_queue_is_not_read_as_another(db: Database) -> None:
    with pytest.raises(ValueError, match="receipts"):
        load_items("receipts", db=db)


@pytest.mark.parametrize(
    "action,active",
    [
        ("replace", [("Travel", 100)]),
        ("reprioritize", [("Travel", 5), ("Food & Drink", 100)]),
        ("cancel", [("Food & Drink", 100)]),
    ],
)
def test_rule_conflict_resolutions(
    review_db: Database,
    policy: TerminalPolicy,
    action: str,
    active: list[tuple[str, int]],
) -> None:
    item = _conflict(review_db)
    # The first answer is out of range, so it is asked again.
    with patch.object(interactive_review.typer, "prompt", side_effect=[-1, 5]):
        assert apply_decision(item, action, policy)

    assert _active_rules(review_db) == active
    assert load_items("rule-conflicts") == []


def test_rule_conflict_shows_both_rules(review_db: Database) -> None:
    evidence = dict(_conflict(review_db).evidence)

    assert evidence["Active rule"] == "Food & Drink: Food & Drink (priority 100)"
    assert evidence["Refused rule"] == "Travel: Travel (priority 100)"


def test_imported_term_maps_to_a_new_category(
    review_db: Database, policy: TerminalPolicy, capsys: pytest.CaptureFixture[str]
) -> None:
    item = _term(review_db)
    with patch.object(interactive_review.typer, "prompt", return_value="Coffee"):
        assert apply_decision(item, "new", policy)

    assert "Transactions categorized: 1" in capsys.readouterr().out
    assert load_items("source-categories") == []


def test_imported_term_maps_to_the_chosen_category(
    review_db: Database, policy: TerminalPolicy
) -> None:
    category_id = CategorizationService(review_db).applier.create_category(
        "Coffee", actor="test"
    )
    item = _term(review_db)
    with _choosing(category_id):
        assert apply_decision(item, "map", policy)

    (mapping,) = CategorizationService(review_db).queries.list_source_term_mappings()
    assert mapping.category_id == category_id


def test_ignored_term_leaves_the_queue(
    review_db: Database, policy: TerminalPolicy
) -> None:
    item = _term(review_db)
    assert apply_decision(item, "ignore", policy)

    (mapping,) = CategorizationService(review_db).queries.list_source_term_mappings()
    assert mapping.category_id is None
    assert load_items("source-categories") == []


def test_taken_category_name_leaves_the_term_pending(
    review_db: Database, policy: TerminalPolicy, capsys: pytest.CaptureFixture[str]
) -> None:
    CategorizationService(review_db).applier.create_category("Coffee", actor="test")
    item = _term(review_db)
    with (
        patch.object(interactive_review.typer, "prompt", return_value="Coffee"),
        pytest.raises(LeftPendingError),
    ):
        apply_decision(item, "new", policy)

    assert "stays pending" in capsys.readouterr().err
    assert load_items("source-categories") == [item]


def test_term_saved_before_a_failed_sweep_counts_as_saved(
    review_db: Database, policy: TerminalPolicy
) -> None:
    item = _term(review_db)
    failure = UserError("sweep", code=error_codes.REFRESH_CATEGORIZE_FAILED)
    save = CategorizationService.resolve_source_term

    def save_then_fail(service: CategorizationService, **kwargs: Any) -> None:
        save(service, **kwargs)
        raise failure

    with (
        patch.object(CategorizationService, "resolve_source_term", save_then_fail),
        pytest.raises(SavedDecisionError) as saved,
    ):
        apply_decision(item, "ignore", policy)
    assert saved.value.error is failure


def test_suggested_rule_is_created_or_dismissed(
    review_db: Database, policy: TerminalPolicy
) -> None:
    item = _suggested_rule(review_db)
    assert apply_decision(item, "accept", policy)
    assert [category for category, _ in _active_rules(review_db)] == ["Food & Drink"]

    review_db.execute("DELETE FROM app.proposed_rules")
    item = _suggested_rule(review_db, "OTHER SHOP")
    assert apply_decision(item, "reject", policy)
    assert len(_active_rules(review_db)) == 1
    assert load_items("auto-rules") == []


@pytest.mark.parametrize("answer,created", [("keep", 0), ("allow", 1)])
def test_risky_suggested_rule_needs_a_second_answer(
    review_db: Database, policy: TerminalPolicy, answer: str, created: int
) -> None:
    item = _suggested_rule(review_db, "TO")
    with _choosing(answer):
        if created:
            assert apply_decision(item, "accept", policy)
        else:
            with pytest.raises(LeftPendingError):
                apply_decision(item, "accept", policy)

    assert len(_active_rules(review_db)) == created


def test_a_risky_rule_left_pending_counts_as_skipped(
    review_db: Database, policy: TerminalPolicy, capsys: pytest.CaptureFixture[str]
) -> None:
    _suggested_rule(review_db, "TO")
    with _choosing("accept", "keep"):
        run_review("auto-rules", 5, policy)

    receipt = " ".join(capsys.readouterr().out.split("Review session")[-1].split())
    assert "Decisions saved: 0" in receipt
    assert "Skipped: 1" in receipt


def test_a_session_estimates_each_rules_reach_once(
    review_db: Database, policy: TerminalPolicy
) -> None:
    """The estimate reads every transaction, so rechecking an item must not."""
    _suggested_rule(review_db)
    with (
        _choosing("reject"),
        patch.object(
            AutoRuleService, "review", autospec=True, side_effect=AutoRuleService.review
        ) as review,
    ):
        run_review("auto-rules", 5, policy)
    assert review.call_count == 1


def test_all_walks_suggestions_last(review_db: Database) -> None:
    _suggested_rule(review_db)
    _conflict(review_db)
    _term(review_db)

    queues = [item.queue for item in load_items("all")]

    assert set(queues) >= {"rule-conflicts", "source-categories", "auto-rules"}
    assert queues[-1] == "auto-rules"


def test_changed_item_is_not_decided(
    review_db: Database, policy: TerminalPolicy, capsys: pytest.CaptureFixture[str]
) -> None:
    item = _suggested_rule(review_db)
    review_db.execute(
        "UPDATE app.proposed_rules SET category_id = ?",
        [ensure_category(review_db, "Travel")],
    )

    assert not apply_decision(item, "accept", policy)
    assert "no decision saved" in capsys.readouterr().err
    assert _active_rules(review_db) == []
