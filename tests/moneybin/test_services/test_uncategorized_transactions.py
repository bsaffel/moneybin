"""Order, filters and empty states of the uncategorized-transactions list."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.services.categorization import CategorizationService
from tests.moneybin.db_helpers import (
    create_core_tables,
    insert_three_pending_transactions,
)


@pytest.fixture
def pending(db: Database) -> CategorizationService:
    """T1 (-25.00, oldest), T2 (-500.00) and T3 (-5.00, newest, other account)."""
    create_core_tables(db)
    insert_three_pending_transactions(db)
    return CategorizationService(db)


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ({}, ["T3", "T2", "T1"]),
        ({"sort": "impact"}, ["T2", "T1", "T3"]),
        ({"min_amount": Decimal("-25.00")}, ["T3", "T1"]),
        ({"max_amount": Decimal("-25.00")}, ["T2", "T1"]),
        ({"account_id": "ACC002"}, ["T3"]),
    ],
)
def test_the_list_orders_and_filters(
    pending: CategorizationService, arguments: dict[str, Any], expected: list[str]
) -> None:
    rows = pending.queries.list_uncategorized_transactions(limit=50, **arguments)

    assert rows is not None
    assert [row["transaction_id"] for row in rows] == expected


def test_a_profile_without_transactions_is_not_an_empty_queue(db: Database) -> None:
    """``None`` tells the caller to import first; ``[]`` would claim all is done."""
    db.execute("DROP TABLE IF EXISTS core.fct_transactions")

    assert (
        CategorizationService(db).queries.list_uncategorized_transactions(limit=50)
        is None
    )
