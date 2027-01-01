"""`moneybin review list` and `review decide` reach every declared queue."""

from __future__ import annotations

import json
import shlex
from collections.abc import Callable, Generator
from contextlib import nullcontext
from dataclasses import replace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner, Result

from moneybin import error_codes
from moneybin.cli.commands import interactive_review, review
from moneybin.cli.commands.review_answers import ANSWERS
from moneybin.cli.main import app
from moneybin.database import Database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.privacy.payloads.reviews import (
    InvestmentFieldChoice,
    InvestmentFieldChoiceOption,
)
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.categorization_decisions_repo import (
    categorization_decision_id,
)
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.repositories.security_link_decisions_repo import SecurityLinkDecisionsRepo
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.account_service import AccountService
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization._shared import CategorizationRuleInput
from moneybin.services.refresh_outcome import StageOutcome
from moneybin.services.review_queues import REVIEW_QUEUES
from tests.moneybin.db_helpers import (
    add_user_categories,
    create_core_tables,
    ensure_category,
    link_dim_accounts,
    name_account,
    seed_pending_dedup_pair,
)

# Column widths are not what these tests are about.
pytestmark = pytest.mark.usefixtures("wide_terminal")


@pytest.fixture
def review_db(db: Database) -> Generator[Database]:
    """One connection behind both the reads and the writes of a command."""
    create_core_tables(db)
    with (
        patch.object(review, "get_database", return_value=nullcontext(db)),
        patch.object(interactive_review, "get_database", return_value=nullcontext(db)),
        patch.object(
            AccountLinksService,
            "rematch_after_merge",
            return_value=RefreshResult(
                applied=True,
                duration_seconds=0.0,
                stages=(
                    StageOutcome(
                        "match",
                        ran=True,
                        counts={
                            "auto_merged": 0,
                            "pending_review": 0,
                            "pending_transfers": 0,
                        },
                    ),
                ),
            ),
        ),
    ):
        yield db


def _run(*args: str) -> Result:
    return CliRunner().invoke(app, ["review", *args])


def _json(*args: str) -> dict[str, Any]:
    result = _run(*args, "--output", "json")
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def _category_id(db: Database, name: str) -> str:
    row = db.execute(
        "SELECT category_id FROM app.user_categories WHERE category = ?", [name]
    ).fetchone()
    assert row is not None
    return str(row[0])


def _match(db: Database) -> tuple[str, ...]:
    seed_pending_dedup_pair(db)
    return ("match00000001", "accept")


def _categorize(db: Database) -> tuple[str, ...]:
    db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, amount, "
        "transaction_date, description, is_categorizable) "
        "VALUES ('t1', -4.50, '2026-01-01', 'SYNTHETIC SHOP', true)"
    )
    add_user_categories(db, "Synthetic")
    return (
        categorization_decision_id("t1"),
        "accept",
        "--into",
        _category_id(db, "Synthetic"),
    )


def _accounts(db: Database) -> None:
    for account_id, name in (("acct_a", "Imported"), ("acct_b", "Everyday")):
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, account_name, account_type, "
            "institution_name) VALUES (?, ?, 'CHECKING', 'Example Bank')",
            [account_id, name],
        )
        name_account(db, account_id, name)
    link_dim_accounts(db)


def _account_link(db: Database) -> tuple[str, ...]:
    _accounts(db)
    AccountLinkDecisionsRepo(db).insert(
        decision_id="link1",
        provisional_account_id="acct_a",
        candidate_account_id="acct_b",
        confidence_score=0.8,
        match_signals={"signal": "institution_last4", "value": "synthetic"},
        decided_by="auto",
        actor="test",
    )
    return ("link1", "accept", "--into", "Everyday", "--yes")


def _merchant_link(db: Database) -> tuple[str, ...]:
    # One provider merchant with two candidates: `list` shows a single item.
    for number in ("1", "2"):
        db.execute(
            "INSERT INTO app.user_merchants (merchant_id, match_type, "
            "canonical_name, created_by) VALUES (?, 'oneOf', ?, 'user')",
            [f"merchant{number}", f"Merchant {number}"],
        )
        db.execute(
            "INSERT INTO app.merchant_link_decisions (decision_id, ref_kind, "
            "ref_value, source_type, provider_merchant_name, candidate_merchant_id, "
            "confidence_score, match_signals, status, decided_by, decided_at) "
            "VALUES (?, 'merchant_entity_id', 'entity', 'plaid', 'Provider', ?, "
            "0.62, '{}', 'pending', 'auto', CURRENT_TIMESTAMP)",
            [f"decision{number}", f"merchant{number}"],
        )
    # The first candidate's id, answered with the second candidate.
    return ("decision1", "accept", "--into", "merchant2")


def _security_link(db: Database) -> tuple[str, ...]:
    target = (
        SecuritiesRepo(db)
        .upsert(security_id=None, name="Synthetic", security_type="etf", actor="test")
        .target_id
    )
    assert target is not None
    SecurityLinkDecisionsRepo(db).insert(
        decision_id="feed1",
        ref_kind="tiingo_ticker",
        ref_value="SYN",
        source_type="tiingo",
        candidate_security_id=target,
        actor="test",
    )
    return ("feed1", "accept", "--into", target)


def _account_name(db: Database) -> tuple[str, ...]:
    _accounts(db)
    AccountNameReviewsRepo(db).open("acct_a", actor="system")
    return ("acct_a", "rename", "--name", "Renamed")


def _rule_conflict(db: Database) -> tuple[str, ...]:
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
    (item,) = interactive_review.load_items("rule-conflicts")
    return (item.item_id, "reprioritize", "--priority", "50")


def _source_category(db: Database) -> tuple[str, ...]:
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
    add_user_categories(db, "First", "Second")
    term = CategorySourceMapRepo.target_id("csv", "exporter", "Coffee Shops", "")
    return (term, "map", "--into", _category_id(db, "First"))


def _auto_rule(db: Database, pattern: str = "ACME COFFEE") -> tuple[str, ...]:
    db.execute(
        """
        INSERT INTO app.proposed_rules (proposed_rule_id, merchant_pattern, match_type, category_id, trigger_count, sample_txn_ids)
        VALUES ('proposal', ?, 'contains', ?, 3, ['t1'])
        """,
        [pattern, ensure_category(db, "Food & Drink")],
    )
    return ("proposal", "accept")


# Investment matches need the comparison models, so their test is
# test_investments/test_investment_match_routes.py.
_ELSEWHERE = {"investment-matches"}
_SEEDS: dict[str, Callable[[Database], tuple[str, ...]]] = {
    "matches": _match,
    "categorize": _categorize,
    "account-links": _account_link,
    "merchant-links": _merchant_link,
    "security-links": _security_link,
    "account-names": _account_name,
    "rule-conflicts": _rule_conflict,
    "source-categories": _source_category,
    "auto-rules": _auto_rule,
}


def test_every_declared_queue_has_answers_and_a_test() -> None:
    declared = {queue.cli_type for queue in REVIEW_QUEUES}
    assert set(ANSWERS) == declared
    assert set(_SEEDS) | _ELSEWHERE == declared


@pytest.mark.parametrize("type_", _SEEDS)
def test_a_queue_is_listed_decided_and_remembered(
    review_db: Database, type_: str
) -> None:
    answer = _SEEDS[type_](review_db)
    item_id = answer[0]

    waiting = _json("list", "--type", type_)
    assert waiting["summary"]["total_count"] == 1
    assert [row["decision_id"] for row in waiting["data"]["rows"]] == [item_id]
    text = _run("list", "--type", type_)
    assert text.exit_code == 0, text.output
    assert item_id in text.stdout
    assert f"--type {type_}" in text.stdout

    decided = _json("decide", *answer, "--type", type_)
    assert decided["data"]["answer"] == answer[1]
    assert decided["data"]["applied_count"] == 1
    assert decided["actions"] == [
        f"Undo with: moneybin system audit undo {decided['data']['operation_id']}"
    ]

    assert _json("list", "--type", type_)["data"]["rows"] == []
    assert _run("list", "--type", type_).exit_code == 0
    history = _json("list", "--type", type_, "--history")
    assert history["data"]["rows"]
    assert _run("list", "--type", type_, "--history").exit_code == 0


@pytest.mark.parametrize("type_", _SEEDS)
def test_a_queue_is_decided_in_text(review_db: Database, type_: str) -> None:
    result = _run("decide", *_SEEDS[type_](review_db), "--type", type_)
    assert result.exit_code == 0, result.output
    assert f"{type_} answered" in result.stdout


def test_any_candidates_id_reaches_the_chosen_merchant(review_db: Database) -> None:
    _json("decide", *_merchant_link(review_db), "--type", "merchant-links")
    assert review_db.execute(
        "SELECT candidate_merchant_id FROM app.merchant_link_decisions "
        "WHERE status = 'accepted'"
    ).fetchall() == [("merchant2",)]


def test_a_mapped_category_changes_in_one_step(review_db: Database) -> None:
    term, *answer = _source_category(review_db)
    _json("decide", term, *answer, "--type", "source-categories")
    second = _category_id(review_db, "Second")
    changed = _json(
        "decide", term, "map", "--into", second, "--type", "source-categories"
    )
    assert changed["data"]["categories_withdrawn"] == 1
    assert review_db.execute(
        "SELECT category FROM app.transaction_categories JOIN core.dim_categories USING (category_id)"
    ).fetchall() == [("Second",)]


def test_a_merge_without_confirmation_writes_nothing(review_db: Database) -> None:
    *answer, _yes = _account_link(review_db)
    result = _run("decide", *answer, "--type", "account-links", "--output", "json")
    assert result.exit_code == 2
    error = json.loads(result.stdout)["error"]
    assert error["code"] == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert "--yes" in error["hint"]
    assert "Everyday" in result.stderr
    assert _json("list", "--type", "account-links")["summary"]["total_count"] == 1


@pytest.mark.parametrize("interactive", [True, False])
def test_an_account_name_cannot_forge_a_line_of_the_merge_prompt(
    review_db: Database, monkeypatch: pytest.MonkeyPatch, interactive: bool
) -> None:
    *answer, _yes = _account_link(review_db)
    name_account(review_db, "acct_a", "Imported\nNothing moves.\x1b[2J")
    policy = replace(review.get_terminal_policy(), interactive=interactive)
    monkeypatch.setattr(review, "get_terminal_policy", MagicMock(return_value=policy))
    monkeypatch.setattr(
        interactive_review.typer, "confirm", MagicMock(return_value=False)
    )

    result = _run("decide", *answer, "--type", "account-links")

    assert "ImportedNothing moves." in result.stderr
    assert "\x1b" not in result.stderr


def test_a_merge_that_changed_while_asking_writes_nothing(
    review_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    *answer, _yes = _account_link(review_db)
    policy = replace(review.get_terminal_policy(), interactive=True)

    def rename_then_agree(*_args: object, **_kwargs: object) -> bool:
        AccountService(review_db).settings_update(
            "acct_a", account_name="Renamed meanwhile", actor="test"
        )
        return True

    monkeypatch.setattr(review, "get_terminal_policy", MagicMock(return_value=policy))
    monkeypatch.setattr(interactive_review.typer, "confirm", rename_then_agree)
    result = _run("decide", *answer, "--type", "account-links")
    assert result.exit_code == 1, result.output
    assert "This merge changed while the confirmation was open" in result.stderr
    assert _json("list", "--type", "account-links")["summary"]["total_count"] == 1


def test_a_risky_rule_stays_pending_until_allowed(review_db: Database) -> None:
    proposal, answer = _auto_rule(review_db, "AB")
    refused = _run("decide", proposal, answer, "--type", "auto-rules", "-o", "json")
    assert refused.exit_code == 1
    body = json.loads(refused.stdout)
    assert body["status"] == "error"
    assert body["data"]["applied_count"] == 0
    assert body["data"]["results"][0]["reason"]
    allowed = _json("decide", proposal, answer, "--allow-broad", "--type", "auto-rules")
    assert allowed["data"]["applied_count"] == 1


def test_all_rejects_every_suggested_rule(review_db: Database) -> None:
    _auto_rule(review_db)
    assert _json("decide", "--all", "reject", "--type", "auto-rules")["data"][
        "results"
    ] == [{"decision_id": "proposal", "status": "rejected", "reason": None}]
    empty = _run("decide", "--all", "reject", "--type", "auto-rules")
    assert empty.exit_code != 0
    assert "No auto-rules items are waiting" in empty.output


def test_listing_suggested_rules_counts_their_reach_once(
    review_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _auto_rule(review_db)
    calls: list[int] = []
    estimate = AutoRuleService._estimate_match_counts  # pyright: ignore[reportPrivateUsage]

    def counted(
        self: AutoRuleService, proposals: list[dict[str, Any]]
    ) -> dict[str, int]:
        calls.append(len(proposals))
        return estimate(self, proposals)

    monkeypatch.setattr(AutoRuleService, "_estimate_match_counts", counted)
    listed = _run("list", "--type", "auto-rules")
    assert "Transactions it matches" in listed.stdout
    assert calls == [1]


def test_a_conflicting_investment_field_shows_the_option_that_answers_it(
    review_db: Database,
) -> None:
    conflict = InvestmentFieldChoice(
        conflict_id="conflict1",
        leg_role="buy",
        field="trade_date",
        choices=[
            InvestmentFieldChoiceOption(
                choice_id=choice_id,
                value=value,
                source_type="ofx",
                source_origin="synthetic",
                native_reference="n1",
                observation_version="v1",
            )
            for choice_id, value in (
                ("choice1", "2026-01-01"),
                ("choice2", "2026-01-02"),
            )
        ],
    )
    item = interactive_review.ReviewItem(
        "investment-matches", "d1", (), field_choices=(conflict,)
    )
    with patch.object(interactive_review, "load_items", return_value=[item]):
        shown = interactive_review.evidence_by_decision(
            review_db, "investment-matches", []
        )
    assert shown["d1"] == (
        ("To take buy trade_date 2026-01-01", "--field-choice conflict1=choice1"),
        ("To take buy trade_date 2026-01-02", "--field-choice conflict1=choice2"),
    )


def test_a_page_prints_the_command_for_the_next(review_db: Database) -> None:
    _accounts(review_db)
    for account_id in ("acct_a", "acct_b"):
        AccountNameReviewsRepo(review_db).open(account_id, actor="system")
    first = _run("list", "--type", "account-names", "--limit", "1", "-o", "json")
    page = json.loads(first.stdout)
    (command,) = [
        action.removeprefix("Continue with: ")
        for action in page["actions"]
        if action.startswith("Continue with: ")
    ]
    _moneybin, _review, *arguments = shlex.split(command)
    following = _json(*arguments)
    assert {
        row["decision_id"] for body in (page, following) for row in body["data"]["rows"]
    } == {"acct_a", "acct_b"}
    assert following["summary"]["has_more"] is False


@pytest.mark.parametrize(
    "arguments,expected",
    [
        (("x", "accept", "--type", "nothing"), "--type must be one of"),
        (("x", "confirm", "--type", "matches"), "accept, reject"),
        (("accept", "--type", "matches"), "item ids or --all"),
        (("x", "--all", "accept", "--type", "matches"), "item ids or --all"),
        (("--all", "reject", "--type", "matches"), "name each item"),
        (("x", "accept", "--type", "merchant-links"), "needs --into"),
        (("x", "reprioritize", "--type", "rule-conflicts"), "needs --priority"),
        (("x", "reject", "--into", "y", "--type", "matches"), "does not apply"),
        (("x", "accept", "--yes", "--type", "matches"), "does not apply"),
        (("x", "y", "accept", "--type", "investment-matches"), "at a time"),
        (
            (
                *("x", "accept", "--type", "investment-matches"),
                *("--field-choice", "nothing"),
            ),
            "conflict-id=choice-id",
        ),
    ],
)
def test_a_wrong_command_is_refused_before_the_database_opens(
    arguments: tuple[str, ...], expected: str
) -> None:
    with patch.object(review, "get_database") as database:
        result = _run("decide", *arguments, "--output", "json")
    assert result.exit_code == 2, result.output
    assert expected in json.loads(result.stdout)["error"]["message"]
    database.assert_not_called()
