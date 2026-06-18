"""Unit tests for the Tier-B account-label parser (Decision 8)."""

from __future__ import annotations

import pytest

from moneybin.extractors.tabular.account_label import parse_account_label


@pytest.mark.parametrize(
    ("label", "expected_name", "expected_last4"),
    [
        ("Daily Expense (...5101)", "Daily Expense", "5101"),
        ("Checking ····5101", "Checking", "5101"),  # noqa: RUF001  # U+00B7 mask dots are the input under test
        ("Savings x5101", "Savings", "5101"),
        ("Card ending in 5101", "Card", "5101"),
        ("Card ending 5101", "Card", "5101"),
        ("Card ends in 5101", "Card", "5101"),  # "ends in" must strip like "ending in"
        ("Checking end in 5103", "Checking", "5103"),  # "end in" variant
        ("WF CHECKING 5108", "WF CHECKING", "5108"),  # bare trailing 4-digit group
        ("Joint (xxxx5103)", "Joint", "5103"),
        ("365 Savings", "365 Savings", None),  # 3 digits → no last4
        ("Brokerage", "Brokerage", None),
        ("", "", None),
    ],
)
def test_parse_account_label(
    label: str, expected_name: str, expected_last4: str | None
) -> None:
    name, last4 = parse_account_label(label)
    assert (name, last4) == (expected_name, expected_last4)


def test_parse_account_label_none() -> None:
    assert parse_account_label(None) == ("", None)
