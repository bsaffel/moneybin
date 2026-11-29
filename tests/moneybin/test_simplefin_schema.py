"""Fresh schema and frozen migration agree on immutable SimpleFIN tables."""

from moneybin.database import Database


def test_simplefin_schema_tables_exist(db: Database) -> None:
    names = db.execute(
        "SELECT table_name FROM duckdb_tables() WHERE schema_name='raw' AND table_name LIKE 'simplefin_%' ORDER BY table_name"
    ).fetchall()
    assert names == [
        (f"simplefin_{name}",)
        for name in [
            "accounts",
            "balances",
            "responses",
            "sync_receipts",
            "transactions",
        ]
    ]
