"""The database-free money type must match the tables it stands in for."""

import pytest

from moneybin.database import Database
from moneybin.extractors.raw_money import RAW_MONEY
from moneybin.tables import (
    OFX_BALANCES,
    OFX_TRANSACTIONS,
    TABULAR_TRANSACTIONS,
    TableRef,
)


@pytest.mark.parametrize(
    ("table", "column"),
    [
        (TABULAR_TRANSACTIONS, "amount"),
        (TABULAR_TRANSACTIONS, "balance"),
        (OFX_TRANSACTIONS, "amount"),
        (OFX_BALANCES, "ledger_balance"),
        (OFX_BALANCES, "available_balance"),
    ],
)
def test_raw_money_matches_the_raw_tables(
    db: Database, table: TableRef, column: str
) -> None:
    assert db.table_schema(table.full_name)[column] == RAW_MONEY
