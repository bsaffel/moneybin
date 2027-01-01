"""How `moneybin review list` lays out the matches queue."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy
from moneybin.cli.utils import get_terminal_policy

runner = CliRunner()


def _side(description: str = "Coffee", amount: str = "-4.50") -> dict[str, object]:
    """One side's transaction, as `get_pending` attaches it."""
    return {
        "account_id": "acc1",
        "account_name": "Everyday",
        "transaction_date": date(2026, 3, 1),
        "amount": Decimal(amount),
        "currency_code": "USD",
        "description": description,
    }


def _match(
    match_id: str = "m_ab", *, score: float | None = 0.9, **overrides: object
) -> dict[str, object]:
    """One pending pair; `score=None` is the exact-id (unscored) case."""
    return {
        "match_id": match_id,
        "match_type": "dedup",
        "match_tier": "3",
        "confidence_score": score,
        "source_type_a": "csv",
        "source_transaction_id_a": "t1",
        "source_type_b": "ofx",
        "source_transaction_id_b": "t2",
        "match_status": "pending",
        "component_key": match_id,
        "decided_at": None,
        "transaction_a": _side(),
        "transaction_b": _side(),
        **overrides,
    }


def _list(
    monkeypatch: pytest.MonkeyPatch,
    matches: list[dict[str, object]],
    *options: str,
    width: int = 140,
) -> str:
    policy = replace(get_terminal_policy(), width=width, ascii=False)

    def _policy(**_kwargs: object) -> TerminalPolicy:
        return policy

    monkeypatch.setattr("moneybin.cli.commands.review.get_terminal_policy", _policy)
    with (
        patch("moneybin.cli.commands.review.get_database"),
        patch(
            "moneybin.services.matching_service.MatchingService.get_pending",
            return_value=matches,
        ),
    ):
        result = runner.invoke(app, ["review", "list", "--type", "matches", *options])
    assert result.exit_code == 0, result.output
    return result.stdout


def test_both_transactions_of_every_match_stand_in_one_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = _list(
        monkeypatch,
        [
            _match(
                f"m_{n}",
                match_type="transfer",
                transaction_a=_side("To savings", f"-{n}500.00"),
                transaction_b={
                    **_side("From checking", f"{n}500.00"),
                    "account_name": "Rainy day",
                    "transaction_date": date(2026, 3, 2),
                },
            )
            for n in (1, 2)
        ],
    )

    assert "Possible copies" not in output
    lines = output.splitlines()
    for n in (1, 2):
        at = next(i for i, line in enumerate(lines) if f"m_{n}" in line)
        for expected in ("2026-03-01", "Everyday", f"{n},500.00", "To savings"):
            assert expected in lines[at]
        for expected in ("2026-03-02", "Rainy day", f"+{n},500.00 USD", "From check"):
            assert expected in lines[at + 1]


def test_a_match_fits_an_80_column_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The columns that give way are the match's own, never a side's."""
    output = _list(
        monkeypatch,
        [
            _match(
                "0123456789ab", transaction_a=_side("Transfer to savings", "-12500.00")
            )
        ],
        width=80,
    )

    for expected in (
        "0123456789ab",
        "2026-03-01",
        "Everyday",
        "12,500.00 USD",
        "Transfer to savings",
    ):
        assert expected in output
    assert max(len(line) for line in output.splitlines() if "│" in line) <= 80


def test_only_copies_of_one_transaction_share_a_heading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = _list(
        monkeypatch,
        [
            _match("m_yy"),
            _match("m_ab", component_key="cluster"),
            _match("m_zz"),
            _match("m_bc", component_key="cluster"),
        ],
    )

    # The heading wraps to fit 80 columns, so match its first line.
    assert output.count("Possible copies of one") == 1
    order = ["2 matches", "m_ab", "m_bc"]
    assert sorted(order, key=output.index) == order


@pytest.mark.parametrize("match_type", ["dedup", "transfer"])
def test_a_cut_page_says_it_may_hide_more_copies(
    monkeypatch: pytest.MonkeyPatch, match_type: str
) -> None:
    """A cluster split by --limit looks like a lone match, so the page says so."""
    output = _list(
        monkeypatch,
        [_match("m_1", match_type=match_type), _match("m_2", match_type=match_type)],
        "--limit",
        "1",
    )

    assert "Items: 1 of 2" in output
    assert ("more copies" in output) is (match_type == "dedup")


def test_a_side_that_is_not_loaded_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    output = _list(monkeypatch, [_match(transaction_b=None)])

    assert "Coffee" in output
    assert output.count("Transaction not loaded") == 1


def test_a_score_shows_only_where_one_was_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unscored = _match(score=None)

    assert "score" not in _list(monkeypatch, [unscored])
    mixed = _list(monkeypatch, [unscored, _match("m_zz")])
    assert "score" in mixed
    assert "0.90" in mixed
    assert "0.00" not in mixed
