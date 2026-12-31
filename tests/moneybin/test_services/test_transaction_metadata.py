"""Cursor snapshot provenance comes from the original scoped SQL source."""

from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.protocol.pagination import encode_keyset_cursor
from moneybin.services.transaction_service import (
    TRANSACTION_CURSOR,
    TransactionGetResult,
    TransactionService,
)
from tests.moneybin.test_services.test_transaction_get import txn_db as _txn_db

txn_db = _txn_db


def _continue_from(
    db: Database, snapshot: tuple[str, str], **filters: Any
) -> TransactionGetResult:
    """Read the page after ``snapshot`` with a cursor bound to ``filters``."""
    cursor = encode_keyset_cursor(
        namespace=TRANSACTION_CURSOR,
        scope=TransactionService._get_cursor_scope(**filters),  # pyright: ignore[reportPrivateUsage]
        snapshot=snapshot,
        after=snapshot,
        total=4,
    )
    return TransactionService(db).get(cursor=cursor, **filters)


def test_first_page_snapshot_is_its_first_row(txn_db: Database) -> None:
    result = TransactionService(txn_db).get(limit=1)
    assert result.snapshot == ("2026-04-15", "T2")


def test_later_page_snapshot_is_verified_against_the_scoped_source(
    txn_db: Database,
) -> None:
    result = _continue_from(txn_db, ("2026-04-10", "T1"), categories=["Food & Drink"])
    assert result.snapshot == ("2026-04-10", "T1")
    assert [row.transaction_id for row in result.transactions] == ["T3"]


@pytest.mark.parametrize(
    ("snapshot", "filters"),
    [
        (("2026-04-10", "unminted-private-input"), {}),
        (("2026-04-11", "T1"), {}),
        (("2026-04-15", "T2"), {"categories": ["Food & Drink"]}),
        (("2026-04-10", "T1"), {"accounts": ["A2"]}),
        (("2026-04-10", "T1"), {"amount_min": Decimal("0")}),
        (("2026-04-10", "T1"), {"description": "Rent"}),
        (("2026-04-10", "T1"), {"uncategorized_only": True}),
    ],
)
def test_missing_or_out_of_scope_snapshot_has_no_provenance(
    txn_db: Database, snapshot: tuple[str, str], filters: dict[str, Any]
) -> None:
    assert _continue_from(txn_db, snapshot, **filters).snapshot is None


def test_unverified_snapshot_does_not_change_local_query_behavior(
    txn_db: Database,
) -> None:
    result = _continue_from(txn_db, ("2026-04-10", "T0"))
    assert result.snapshot is None
    assert [row.transaction_id for row in result.transactions] == ["T1", "T3", "T4"]
