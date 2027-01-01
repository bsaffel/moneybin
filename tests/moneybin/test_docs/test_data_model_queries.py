"""The data-model reference's published joins keep the fact's row grain."""

import re
from decimal import Decimal
from pathlib import Path

from moneybin.database import Database
from moneybin.seeds import refresh_views
from tests.moneybin.db_helpers import create_core_tables

DATA_MODEL = Path(__file__).parents[3] / "docs/reference/data-model.md"


def _published_query(heading: str) -> str:
    """The first SQL block under a heading, without its closing semicolon."""
    section = DATA_MODEL.read_text().split(f"\n### {heading}\n", 1)[1]
    section = section.split("\n### ", 1)[0]
    match = re.search(r"```sql\n(.*?)```", section, re.DOTALL)
    assert match, f"no SQL block under {heading!r}"
    return match.group(1).strip().removesuffix(";")


def test_the_category_query_keeps_row_counts_and_sums_per_currency(
    db: Database,
) -> None:
    create_core_tables(db)
    db.execute("CREATE SCHEMA IF NOT EXISTS seeds")
    db.execute("""
        CREATE OR REPLACE TABLE seeds.categories AS
        SELECT * FROM (VALUES
            ('FND', 'Food & Drink', NULL, 'Food', 'expense'),
            ('FND-COF', 'Food & Drink', 'Coffee', 'Coffee', 'expense'),
            ('FND-GRO', 'Food & Drink', 'Groceries', 'Groceries', 'expense')
        ) AS c(category_id, category, subcategory, description, class)
    """)
    refresh_views(db)
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name) "
        "VALUES ('a1', 'Vacation Fund')"
    )
    db.execute("""
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, amount, currency_code,
            category, subcategory, is_transfer, is_pending
        ) VALUES
            ('t1', 'a1', -5.00, 'USD', 'Food & Drink', 'Coffee', FALSE, FALSE),
            ('t2', 'a1', -40.00, 'USD', 'Food & Drink', 'Groceries', FALSE, FALSE),
            ('t3', 'a1', -7.50, 'EUR', 'Food & Drink', NULL, FALSE, FALSE),
            ('t4', 'a1', 100.00, 'EUR', NULL, NULL, FALSE, FALSE)
    """)

    query = _published_query("Transaction enriched with account + resolved category")
    totals = db.execute(
        f"""
        SELECT currency_code, COUNT(*), SUM(amount)
        FROM ({query})
        GROUP BY currency_code ORDER BY currency_code
        """  # noqa: S608  # the repository's own published SQL
    ).fetchall()

    assert totals == [("EUR", 2, Decimal("92.50")), ("USD", 2, Decimal("-45.00"))]
