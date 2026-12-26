"""``classify``: the data classes a contract type declares, and their max tier."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated

import pytest

from moneybin.privacy.classification import (
    classify,
    tier_sensitivity,
)
from moneybin.privacy.introspection import (
    PrivacyContractError,
)
from moneybin.privacy.sensitivity import tier_to_sensitivity
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.protocol.row_set import row_set


@dataclass(frozen=True)
class _AccountRow:
    """CRITICAL payload — carries an account identifier that must be masked."""

    account_id: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    institution: Annotated[str, DataClass.INSTITUTION]


@row_set("rows")
@dataclass(frozen=True)
class _AccountView:
    rows: list[_AccountRow]
    total: Annotated[int, DataClass.AGGREGATE]


@dataclass(frozen=True)
class _CategoryView:
    """LOW payload — nothing here has an active redaction transform."""

    category: Annotated[str, DataClass.CATEGORY]
    total: Annotated[int, DataClass.AGGREGATE]


@dataclass(frozen=True)
class _MerchantView:
    """MEDIUM payload."""

    merchant: Annotated[str, DataClass.MERCHANT_NAME]


class _Unclassified:
    """Intentionally lacks Annotated metadata — a contract violation."""

    x: str


# --- classify() -----------------------------------------------------------


def test_classify_unions_classes_across_contract_types() -> None:
    result = classify(_CategoryView, _MerchantView)

    assert result.classes == frozenset({
        DataClass.CATEGORY,
        DataClass.AGGREGATE,
        DataClass.MERCHANT_NAME,
    })


def test_classify_tier_is_the_max_across_the_union() -> None:
    assert classify(_CategoryView, _AccountView).tier is Tier.CRITICAL


def test_classify_defaults_to_the_single_contract_type() -> None:
    assert classify(_CategoryView).tier is Tier.LOW


def test_classes_returned_is_sorted_data_class_values() -> None:
    assert classify(_AccountRow).classes_returned == [
        "account_identifier",
        "institution",
    ]


def test_sensitivity_agrees_with_the_mcp_tier_mapping() -> None:
    """Pins the two spellings of the tier-to-string mapping together."""
    for tier in Tier:
        assert tier_sensitivity(tier) == tier_to_sensitivity(tier).value


def test_classes_returned_is_empty_for_an_unclassified_type() -> None:
    """Reporting no classes is honest; claiming a tier for them is not."""
    assert classify(_Unclassified).classes_returned == []


def test_tier_raises_for_an_unclassified_type() -> None:
    with pytest.raises(PrivacyContractError):
        _ = classify(_Unclassified).tier


def test_sensitivity_raises_for_an_unclassified_type() -> None:
    with pytest.raises(PrivacyContractError):
        _ = classify(_Unclassified).sensitivity
