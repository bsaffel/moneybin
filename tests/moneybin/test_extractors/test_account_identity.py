"""Account names, their handles, and the first name MoneyBin writes."""

from __future__ import annotations

import pytest

from moneybin.extractors.account_identity import (
    MAX_ACCOUNT_NAME_LENGTH,
    UNNAMED_ACCOUNT_LABEL,
    account_category,
    account_handle,
    derived_last_four,
    first_account_name,
    handle_refusal,
    numbered_name,
    written_label,
)


@pytest.mark.parametrize(
    ("name", "handle"),
    [
        ("Joint Checking", "joint-checking"),
        ("  JOINT   checking ", "joint-checking"),
        ("Joint_Checking!", "joint-checking"),
        ("Alex's Savings", "alexs-savings"),
        ("Alex\u2019s Savings", "alexs-savings"),
        ("Ｊｏｉｎｔ Checking", "joint-checking"),
        ("储蓄账户", "储蓄账户"),
        ("Сбережения 2", "сбережения-2"),
        ("401(k) \u2014 Rollover", "401-k-rollover"),
        ("...", ""),
    ],
)
def test_handle_is_the_typeable_form_of_a_name(name: str, handle: str) -> None:
    assert account_handle(name) == handle
    assert account_handle(handle) == handle


@pytest.mark.parametrize("name", ["हिन्दी खाता", "บัญชีออมทรัพย์"])
def test_a_handle_keeps_combining_marks(name: str) -> None:
    assert account_handle(name) == name.replace(" ", "-")


@pytest.mark.parametrize(
    "name", ["1234", "...", "", UNNAMED_ACCOUNT_LABEL, "New", "0123456789ab"]
)
def test_a_name_whose_handle_cannot_be_used_is_refused(name: str) -> None:
    assert handle_refusal(account_handle(name)) is not None


def test_an_ordinary_handle_is_not_refused() -> None:
    assert handle_refusal("joint-checking") is None
    assert handle_refusal("0123456789abc") is None  # thirteen characters


@pytest.mark.parametrize(
    ("label", "written"),
    [
        ("Everyday Spending", "Everyday Spending"),
        ("401k Plan", "401k Plan"),
        ("401k 2024", "401k"),
        ("Checking AB123-CD456", "Checking"),
        ("Checking AB123 CD456", "Checking"),
        ("AB12-CD-34 Checking", "Checking"),
        ("AB1.CD2/EF3_GH4 Savings", "Savings"),
        ("360 Checking 360", "360 Checking 360"),
        ("5/1 ARM", "5/1 ARM"),
        ("Checking (...7777)", "Checking"),
        ("Primary ****٦٧٨٩ account", "Primary account"),
        ("Acct 12-34-56", "Acct"),
        ("Savings 123 456", "Savings"),
        ("Savings ٠١٢٣٤٥", "Savings"),
        ("Brokerage 12AB34CD56", "Brokerage"),
        ("CD 2024", "CD"),
        ("987654321098", None),
        ("CC00BANK123456789012", None),
        (UNNAMED_ACCOUNT_LABEL, None),
        ("  ", None),
        (None, None),
    ],
)
def test_a_label_loses_every_word_or_stretch_with_four_digits(
    label: str | None, written: str | None
) -> None:
    assert written_label(label) == written


def test_the_first_name_prefers_what_a_person_gave() -> None:
    first = first_account_name(
        given_name="Vacation Fund 2024", source_label="Savings", category="savings"
    )
    assert (first.name, first.origin, first.ask) == (
        "Vacation Fund 2024",
        "confirmed",
        False,
    )


def test_a_source_label_is_asked_about_only_when_part_of_it_was_dropped() -> None:
    whole = first_account_name(source_label="Everyday  Spending")
    assert (whole.name, whole.origin, whole.ask) == (
        "Everyday Spending",
        "source_label",
        False,
    )
    cut = first_account_name(source_label="Checking (...7777)")
    assert (cut.name, cut.ask) == ("Checking", True)


@pytest.mark.parametrize(
    ("institution", "category", "name"),
    [
        ("Northbank", "credit card", "Northbank Credit Card"),
        ("Northbank", "ira", "Northbank IRA"),
        ("Northbank", "depository", "Northbank"),
        ("Northbank", None, "Northbank"),
        (None, "checking", "Checking"),
        (None, None, "Account"),
    ],
)
def test_without_a_label_the_name_is_suggested_and_asked_about(
    institution: str | None, category: str | None, name: str
) -> None:
    first = first_account_name(institution_name=institution, category=category)
    assert (first.name, first.origin, first.ask) == (name, "suggested", True)


def test_a_number_never_completes_a_run_of_four_digits() -> None:
    assert numbered_name("Checking", 2) == "Checking 2"
    assert numbered_name("Savings 123", 4) == "Savings 4"
    long = numbered_name("x" * MAX_ACCOUNT_NAME_LENGTH, 12)
    assert len(long) == MAX_ACCOUNT_NAME_LENGTH
    assert long.endswith("x 12")
    assert numbered_name("Checking", 1000) == "Checking 1000"


@pytest.mark.parametrize(
    ("source_spelling", "expected"),
    [
        ("CREDITCARD", "credit card"),
        ("CHECKING", "checking"),
        ("SAVINGS", "savings"),
        # The registry has no finer distinction than the canonical type here, so
        # the model's COALESCE(subtype, type) falls through to the type itself.
        ("DEPOSITORY", "depository"),
        ("CREDIT", "credit"),
        # Unregistered spellings keep their own word, lowercased — the staging
        # model's ELSE branch. A guess at a canonical type would be worse.
        ("Christmas Club", "christmas club"),
        ("", None),
        (None, None),
    ],
)
def test_the_category_comes_from_the_shared_type_map(
    source_spelling: str | None, expected: str | None
) -> None:
    """``seeds/account_type_map.csv`` is read directly, so no second copy can drift."""
    assert account_category(source_spelling) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("4738291056474242", "4242"),
        ("****1234", "1234"),
        ("1111", "1111"),
        ("12-34", "1234"),
        # Fewer than four digits survive: the model emits NULL rather than a
        # short mask, so an alphanumeric PDF identifier never becomes a "last
        # four" that looks like a bank's.
        ("ACCT-9Z", None),
        ("", None),
        (None, None),
    ],
)
def test_the_last_four_is_digits_only_and_needs_four_of_them(
    value: str | None, expected: str | None
) -> None:
    """Mirrors the ``REGEXP_REPLACE(..., '[^0-9]', '')`` guard in every source arm."""
    assert derived_last_four(value) == expected
