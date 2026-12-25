"""Typed cells shared by the investment and currency model loaders."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from moneybin.investments.model_cells import opt_decimal, opt_str, opt_timestamp


def test_timestamps_normalize_to_utc_and_refuse_a_missing_offset() -> None:
    assert opt_timestamp("2026-01-02 03:04:05.6+02") == datetime(
        2026, 1, 2, 1, 4, 5, 600000, tzinfo=UTC
    )
    assert opt_timestamp(None) is None
    for naive in ("2026-01-02 03:04:05", datetime(2026, 1, 2, 3, 4, 5)):
        with pytest.raises(ValueError, match="UTC offset"):
            opt_timestamp(naive)


def test_nulls_and_nan_are_absent_and_decimals_exact() -> None:
    assert opt_str(float("nan")) is None
    assert opt_decimal(None) is None
    assert opt_decimal("0.1234567891") == Decimal("0.1234567891")
