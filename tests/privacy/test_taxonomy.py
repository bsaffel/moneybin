"""Tests for the DataClass taxonomy and tier mapping."""

import pytest

from moneybin.privacy.taxonomy import DataClass, Tier


def test_tier_is_ordered_low_to_critical() -> None:
    assert Tier.LOW < Tier.MEDIUM < Tier.HIGH < Tier.CRITICAL
    assert int(Tier.LOW) == 1
    assert int(Tier.CRITICAL) == 4


def test_every_dataclass_has_a_tier() -> None:
    for member in DataClass:
        assert isinstance(member.tier, Tier), f"{member.name} is missing a Tier mapping"


def test_account_identifier_is_critical() -> None:
    assert DataClass.ACCOUNT_IDENTIFIER.tier is Tier.CRITICAL


def test_record_id_is_low() -> None:
    assert DataClass.RECORD_ID.tier is Tier.LOW


def test_composite_identifier_is_critical() -> None:
    assert DataClass.COMPOSITE_IDENTIFIER.tier is Tier.CRITICAL


def test_internal_is_low() -> None:
    assert DataClass.INTERNAL.tier is Tier.LOW


def test_a_stored_floored_class_loads_as_internal() -> None:
    """Saved reports written before the value-shape scan was removed hold this name."""
    assert DataClass("floored") is DataClass.INTERNAL
    with pytest.raises(ValueError, match="no_such_class"):
        DataClass("no_such_class")


def test_dataclass_values_are_lowercase_snake() -> None:
    for member in DataClass:
        assert member.value == member.name.lower(), (
            f"{member.name} value {member.value!r} must be lowercase of name"
        )
