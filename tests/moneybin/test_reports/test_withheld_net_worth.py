"""`core:net_worth` says why it has no total, and settling the cause clears it."""

from __future__ import annotations

from collections.abc import Callable, Generator, Mapping
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import JsonValue

from moneybin.database import Database
from moneybin.errors import NextStep
from moneybin.mcp.remote.egress import (
    _authorize_metadata,  # pyright: ignore[reportPrivateUsage]
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.catalog import (
    get_report_catalog,
    profile_home_currency,
)
from moneybin.reports._framework.cli_register import report_note_lines
from moneybin.reports._framework.execute import CatalogReportResult
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from tests.moneybin.test_reports.test_net_worth_models import (
    _account,  # pyright: ignore[reportPrivateUsage]
    _balance,  # pyright: ignore[reportPrivateUsage]
    _home,  # pyright: ignore[reportPrivateUsage]
    _install_net_worth_sources,  # pyright: ignore[reportPrivateUsage]
    _install_report,  # pyright: ignore[reportPrivateUsage]
    _rate,  # pyright: ignore[reportPrivateUsage]
)
from tests.moneybin.test_reports.test_net_worth_models import model_db as _model_db

model_db = _model_db

pytestmark = pytest.mark.unit

_DAY = "2026-01-05"


@pytest.fixture()
def db(model_db: Database) -> Generator[Database, None, None]:
    """One USD account worth 100, with the net-worth views over it."""
    _install_net_worth_sources(model_db)
    _install_report(model_db, "net_worth")
    _install_report(model_db, "net_worth_accounts")
    _account(model_db, "acct-a", "Checking", "USD")
    _balance(model_db, "acct-a", _DAY, "100.00", "USD")
    yield model_db


def _read(
    db: Database, *, limit: int | None = 100, **parameters: JsonValue
) -> CatalogReportResult:
    return get_report_catalog().execute(
        db,
        report_id="core:net_worth",
        parameters=parameters,
        limit=limit,
        home_currency=profile_home_currency(db),
    )


def _withheld(result: CatalogReportResult) -> dict[str, Any]:
    return result.to_envelope().to_dict()["summary"]["withheld_total"]


def _commands(result: CatalogReportResult) -> list[tuple[str, ...]]:
    return [action.cli for action in result.actions if isinstance(action, NextStep)]


def _identity(db: Database, day: str = _DAY) -> None:
    _home(db, "USD")
    _rate(db, "USD", "USD", day, "1.0", source="identity")


def _missing_balance(db: Database) -> Callable[[], object]:
    _identity(db)
    _account(db, "acct-b", "Brokerage", "USD")
    _balance(db, "acct-b", _DAY, None, "USD")
    return lambda: db.execute(
        "UPDATE core.fct_balances_daily SET balance = 50 WHERE account_id = 'acct-b'"
    )


def _home_unset(db: Database) -> Callable[[], object]:
    _rate(db, "USD", "USD", _DAY, "1.0", source="identity")
    return lambda: ProfileSettingsRepo(db).set_home_currency("USD", actor="test")


def _missing_rate(db: Database) -> Callable[[], object]:
    _identity(db)
    _account(db, "acct-b", "Euro savings", "EUR")
    _balance(db, "acct-b", _DAY, "10.00", "EUR")
    return lambda: _rate(db, "EUR", "USD", _DAY, "1.10")


def _unknown_currency(db: Database) -> Callable[[], object]:
    _identity(db)
    _account(db, "acct-b", "Old savings", None)
    _balance(db, "acct-b", _DAY, "10.00", None)
    return lambda: db.execute(
        "UPDATE core.fct_balances_daily SET currency_code = 'USD' "
        "WHERE account_id = 'acct-b'"
    )


_USD_KNOWN = {
    "currency_code": "USD",
    "known_balance": Decimal("100.00"),
    "account_count": 1,
    "missing_account_count": 0,
}


@pytest.mark.parametrize(
    ("arrange", "cause", "fields", "reason", "command", "total"),
    [
        pytest.param(
            _missing_balance,
            "missing_balance",
            {
                "accounts_without_balance": [
                    {"account_id": "acct-b", "account_name": "Brokerage"}
                ],
                "known_subtotals": [{**_USD_KNOWN, "missing_account_count": 1}],
            },
            "1 account has no recorded balance",
            ("accounts", "balance", "assert"),
            "150.00",
            id="missing-balance",
        ),
        pytest.param(
            _home_unset,
            "home_currency_unset",
            {"known_subtotals": [_USD_KNOWN]},
            "no home currency is set",
            ("profile", "set", "home_currency"),
            "100.00",
            id="home-currency-unset",
        ),
        pytest.param(
            _missing_rate,
            "missing_rate",
            {
                "currencies_without_rate": ["EUR"],
                "known_subtotals": [
                    {
                        **_USD_KNOWN,
                        "currency_code": "EUR",
                        "known_balance": Decimal("10.00"),
                    },
                    _USD_KNOWN,
                ],
            },
            "no exchange rate into USD for EUR",
            ("refresh",),
            "111.00",
            id="missing-rate",
        ),
        pytest.param(
            _unknown_currency,
            "unknown_currency",
            {
                "accounts_without_currency": [
                    {"account_id": "acct-b", "account_name": "Old savings"}
                ],
                "known_subtotals": [_USD_KNOWN],
            },
            "1 account has no known currency",
            ("accounts", "set"),
            "110.00",
            id="unknown-currency",
        ),
    ],
)
def test_each_cause_is_named_and_settling_it_updates_the_same_report(
    db: Database,
    arrange: Callable[[Database], Callable[[], object]],
    cause: str,
    fields: Mapping[str, Any],
    reason: str,
    command: tuple[str, ...],
    total: str,
) -> None:
    settle = arrange(db)

    before = _read(db)

    assert before.records[0]["net_worth"] is None
    assert before.degraded_reason == f"No complete net worth total: {reason}"
    empty = {
        "accounts_without_balance": [],
        "accounts_without_currency": [],
        "currencies_without_rate": [],
    }
    withheld = _withheld(before)
    assert {**withheld, "balance_date": str(withheld["balance_date"])} == {
        "balance_date": _DAY,
        "dates_without_total": 1,
        "causes": [cause],
        **empty,
        **fields,
    }
    assert _commands(before)[0][: len(command)] == command

    settle()
    after = _read(db)

    assert after.records[0]["net_worth"] == Decimal(total)
    assert after.degraded is False
    assert "withheld_total" not in after.to_envelope().to_dict()["summary"]


def test_every_cause_present_is_reported_together(db: Database) -> None:
    _missing_balance(db)
    _account(db, "acct-c", "Euro savings", "EUR")
    _balance(db, "acct-c", _DAY, "10.00", "EUR")
    _account(db, "acct-d", "Old savings", None)
    _balance(db, "acct-d", _DAY, None, None)

    result = _read(db)

    assert _withheld(result)["causes"] == [
        "missing_balance",
        "unknown_currency",
        "missing_rate",
    ]
    assert result.degraded_reason == (
        "No complete net worth total: 2 accounts have no recorded balance, and "
        "1 account has no known currency, and no exchange rate into USD for EUR"
    )
    assert _commands(result)[:3] == [
        ("accounts", "balance", "assert", "<ACCOUNT>", "<YYYY-MM-DD>", "<AMOUNT>"),
        ("accounts", "set", "<ACCOUNT>", "--currency", "<CODE>"),
        ("refresh",),
    ]


def test_an_unset_home_currency_does_not_also_claim_rates_are_missing(
    db: Database,
) -> None:
    _account(db, "acct-b", "Euro savings", "EUR")
    _balance(db, "acct-b", _DAY, "10.00", "EUR")

    result = _read(db)

    assert _withheld(result)["causes"] == ["home_currency_unset"]
    assert _withheld(result)["currencies_without_rate"] == []
    homes = [
        c for c in _commands(result) if c[:3] == ("profile", "set", "home_currency")
    ]
    assert len(homes) == 1
    assert ("refresh",) in _commands(result)


def test_a_currency_the_provider_lacks_asks_for_a_recorded_rate(db: Database) -> None:
    _missing_rate(db)
    db.execute(
        "INSERT INTO raw.exchange_rate_currencies (source_type, currency_code) "
        "VALUES ('frankfurter', 'USD')"
    )

    commands = _commands(_read(db))

    assert commands[0] == ("fx", "set", "EUR", "USD", "<YYYY-MM-DD>", "<RATE>")
    assert ("refresh",) not in commands


def test_an_account_outside_net_worth_is_not_named(db: Database) -> None:
    _identity(db)
    _account(db, "acct-x", "Excluded", "USD", include=False)
    _balance(db, "acct-x", _DAY, None, "USD", in_net_worth=False)

    result = _read(db)

    assert result.records[0]["net_worth"] == Decimal("100.00")
    assert result.withheld_total is None


def test_a_series_explains_its_latest_blank_date_that_was_returned(
    db: Database,
) -> None:
    _identity(db)
    for day, balance in (("2026-01-06", None), ("2026-01-07", None)):
        _rate(db, "USD", "USD", day, "1.0", source="identity")
        _balance(db, "acct-a", day, balance, "USD")

    full = _read(db, interval="daily")
    cut = _read(db, interval="daily", limit=2)
    complete = _read(db, interval="daily", limit=1)

    assert str(_withheld(full)["balance_date"]) == "2026-01-07"
    assert full.degraded_reason == (
        "No complete net worth total for 2 of 3 dates shown. On the latest of "
        "them, 1 account has no recorded balance"
    )
    assert str(_withheld(cut)["balance_date"]) == "2026-01-06"
    assert cut.degraded_reason is not None
    assert "for 1 of 2 dates shown: 1 account" in cut.degraded_reason
    assert complete.withheld_total is None


def test_the_terminal_names_the_gap_without_wide(db: Database) -> None:
    _missing_balance(db)

    lines = report_note_lines(_read(db), include_actions=False)

    assert any("1 account has no recorded balance" in line for line in lines)
    assert "Without a balance: Brokerage" in lines
    assert (
        f"Known balances on {_DAY}, not a total: 100.00 USD (1 of 2 accounts)" in lines
    )


def test_the_terminal_caps_a_long_list_of_accounts(db: Database) -> None:
    _identity(db)
    for number in range(1, 8):
        _account(db, f"acct-{number}", f"Account {number}", "USD")
        _balance(db, f"acct-{number}", _DAY, None, "USD")

    result = _read(db)

    assert (
        "Without a balance: Account 1, Account 2, Account 3, Account 4, Account 5, "
        "and 2 more"
    ) in report_note_lines(result, include_actions=False)
    assert len(_withheld(result)["accounts_without_balance"]) == 7


def test_the_durable_reason_carries_no_name_amount_or_date(db: Database) -> None:
    _missing_balance(db)

    result = _read(db)

    assert result.degraded_reason is not None
    for private in ("Brokerage", "acct-b", "100", "2026"):
        assert private not in result.degraded_reason


def test_the_explanation_passes_the_callers_read_gate_and_is_disclosed(
    db: Database,
) -> None:
    _missing_balance(db)
    read: list[str] = []

    result = get_report_catalog().execute(
        db,
        report_id="core:net_worth",
        parameters={},
        limit=10,
        home_currency="USD",
        read_gate=lambda _db, sql: read.append(sql),
    )
    envelope = result.to_envelope()

    assert any("reports.net_worth_accounts" in sql for sql in read)
    assert DataClass.USER_NOTE.value in result.classes_returned
    # A remote AI app gets the note only when every field proves its class.
    classes, _ = _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)
    assert DataClass.USER_NOTE in classes


async def test_the_reports_tool_carries_the_note_to_an_agent(db: Database) -> None:
    from moneybin.mcp.tools.reports import reports

    _missing_balance(db)
    opened = MagicMock()
    opened.__enter__.return_value = db

    with (
        patch("moneybin.mcp.tools.reports.get_database", return_value=opened),
        patch("moneybin.mcp.decorator.write_privacy_event"),
    ):
        response = await reports(report_id="core:net_worth")

    summary = response.to_dict()["summary"]
    assert summary["degraded"] is True
    assert summary["withheld_total"]["causes"] == ["missing_balance"]
    assert any("accounts_balance_assert(" in action for action in response.actions)
