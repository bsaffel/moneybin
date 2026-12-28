"""Cursor snapshot provenance comes from the original scoped SQL source."""

from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.services.transaction_service import TransactionService
from tests.moneybin.test_services.test_transaction_get import txn_db as _txn_db

txn_db = _txn_db


def test_later_page_snapshot_is_verified_against_the_scoped_source(
    txn_db: Database,
) -> None:
    result = TransactionService(txn_db).query_operational(
        category="Food & Drink",
        snapshot=("2026-04-10", "T1"),
        after=("2026-04-10", "T1"),
        limit=1,
    )
    assert result.verified_snapshot == ("2026-04-10", "T1")
    assert [row.transaction_id for row in result.transactions] == ["T3"]


@pytest.mark.parametrize(
    "filters",
    [
        {"snapshot": ("2026-04-10", "unminted-private-input")},
        {"snapshot": ("2026-04-11", "T1")},
        {"snapshot": ("2026-04-15", "T2"), "category": "Food & Drink"},
        {"snapshot": ("2026-04-10", "T1"), "account_id": "A2"},
        {"snapshot": ("2026-04-10", "T1"), "amount_min": Decimal("0")},
        {"snapshot": ("2026-04-10", "T1"), "text": "Rent"},
    ],
)
def test_missing_or_out_of_scope_snapshot_has_no_provenance(
    txn_db: Database, filters: dict[str, Any]
) -> None:
    result = TransactionService(txn_db).query_operational(**filters)
    assert result.verified_snapshot is None


def test_unverified_snapshot_does_not_change_local_query_behavior(
    txn_db: Database,
) -> None:
    result = TransactionService(txn_db).query_operational(snapshot=("2026-04-10", "T0"))
    assert result.verified_snapshot is None
    assert [row.transaction_id for row in result.transactions] == ["T1", "T3", "T4"]
