"""Investment pending counts remain visible in the cross-domain CLI queue."""

import json
from collections.abc import Generator
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from typing import Any
from unittest.mock import Mock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands import interactive_review
from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy
from moneybin.cli.utils import get_terminal_policy
from moneybin.database import Database
from moneybin.privacy.payloads.reviews import (
    InvestmentFieldChoice,
    InvestmentFieldChoiceOption,
)
from moneybin.services.review_decisions_service import ReviewDecisionsService
from moneybin.services.review_service import ReviewService
from tests.moneybin.test_investments.test_investment_match_decisions import (
    planned_investment,
)


def test_status_total_includes_real_pending_investment_proposals(
    comparison_db: Database,
) -> None:
    planned_investment(comparison_db, competing=True)
    result = ReviewService(comparison_db).status()
    assert result.counts["investment_matches"] == 2


@pytest.mark.parametrize("output", ["text", "json"])
def test_cli_investment_status_reads_its_queue(
    comparison_db: Database, monkeypatch: pytest.MonkeyPatch, output: str
) -> None:
    planned_investment(comparison_db, competing=True)

    @contextmanager
    def connection(*args: Any, **kwargs: Any) -> Generator[Database, None, None]:
        yield comparison_db

    monkeypatch.setattr(
        "moneybin.cli.commands.transactions.review.get_database", connection
    )
    args = ["review", "--type", "investment-matches", "--status"]
    if output == "json":
        args += ["--output", "json"]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    if output == "json":
        assert json.loads(result.stdout)["data"]["investment_matches_pending"] == 2
    else:
        assert "Investment matches pending: 2" in result.output


def _session_policy() -> TerminalPolicy:
    return replace(get_terminal_policy(), interactive=True)


def test_review_session_rejects_an_investment_match(comparison_db: Database) -> None:
    _, decision_id = planned_investment(comparison_db)
    with patch.object(
        interactive_review, "get_database", return_value=nullcontext(comparison_db)
    ):
        (item,) = interactive_review.load_items("investment-matches")
        assert item.item_id == decision_id
        assert interactive_review.apply_decision(item, "reject", _session_policy())
        assert interactive_review.load_items("investment-matches") == []


def test_review_session_asks_for_every_conflicting_field(
    comparison_db: Database,
) -> None:
    planned_investment(comparison_db)
    conflict = InvestmentFieldChoice(
        conflict_id="conflict",
        leg_role="trade",
        field="trade_date",
        choices=[
            InvestmentFieldChoiceOption(
                choice_id=choice,
                value="2026-01-02",
                source_type="plaid",
                source_origin="origin",
                native_reference="native",
                observation_version="1",
            )
            for choice in ("first", "second")
        ],
    )
    with (
        patch.object(
            interactive_review, "get_database", return_value=nullcontext(comparison_db)
        ),
        patch.object(
            interactive_review, "choose_required", return_value="second"
        ) as choose,
        patch.object(ReviewDecisionsService, "apply_ordinary") as apply,
    ):
        (loaded,) = interactive_review.load_items("investment-matches")
        item = replace(loaded, field_choices=(conflict,))
        apply.return_value = Mock(
            items=[Mock(status="accepted")], transfers_retired=None
        )
        with patch.object(interactive_review, "load_items", return_value=[item]):
            assert interactive_review.apply_decision(item, "accept", _session_policy())

    labels = [choice.label for choice in choose.call_args.kwargs["choices"]]
    assert len(set(labels)) == 2
    (request,) = apply.call_args.args[0]
    assert [(c.conflict_id, c.choice_id) for c in request.field_choices] == [
        ("conflict", "second")
    ]
