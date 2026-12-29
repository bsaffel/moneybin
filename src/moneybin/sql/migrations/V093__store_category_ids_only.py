"""Drop the category names copied beside ``category_id`` in six ``app`` tables.

A row without a usable id gets the category of that name, which is created in
``app.user_categories`` when none exists. No-op where ``init_schemas`` made the
tables without the names. The old images in ``app.audit_log`` keep them.
"""

from typing import Any
from uuid import uuid4

# Table, whether it stores a subcategory, whether every row needs a category.
_TABLES = (
    ("transaction_categories", True, True),
    ("transaction_splits", True, False),
    ("budgets", False, True),
    ("categorization_rules", True, True),
    ("proposed_rules", True, True),
    ("user_merchants", True, False),
)
_INDEXES = {
    "transaction_splits": {"idx_transaction_splits_txn": "transaction_id"},
    "proposed_rules": {
        "idx_proposed_rules_pattern_status": "merchant_pattern, status",
        "idx_proposed_rules_rule_id": "rule_id",
    },
}


def migrate(conn: Any) -> None:
    """Fill every missing id, then drop the names."""
    old = {
        row[0]
        for row in conn.execute(
            """
            SELECT table_name FROM duckdb_columns()
            WHERE schema_name = 'app' AND column_name = 'category'
            """
        ).fetchall()
    }
    tables = [table for table in _TABLES if table[0] in old]
    if not tables:
        return

    _load_categories(conn)
    _create_missing_categories(conn, tables)
    for table, has_subcategory, _ in tables:
        subcategory = "t.subcategory" if has_subcategory else "NULL"
        conn.execute(
            f"""
            UPDATE app.{table} AS t
            SET category_id = (
                SELECT MIN(k.category_id) FROM known_categories AS k
                WHERE k.category = t.category
                  AND k.subcategory IS NOT DISTINCT FROM {subcategory}
            )
            WHERE t.category IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM known_categories AS k
                WHERE k.category_id = t.category_id
              )
            """  # noqa: S608  # table and column names are the literals above
        )
        for index in _INDEXES.get(table, {}):
            conn.execute(f"DROP INDEX IF EXISTS app.{index}")
    conn.execute("DROP TABLE known_categories")

    # DuckDB refuses to alter an indexed table in the transaction that updated
    # it. Stopping between the two is safe: a rerun finds the ids filled.
    conn.execute("COMMIT")
    conn.execute("BEGIN TRANSACTION")
    for table, has_subcategory, required in tables:
        if required:
            conn.execute(f"ALTER TABLE app.{table} ALTER category_id SET NOT NULL")
        conn.execute(f"ALTER TABLE app.{table} DROP COLUMN category")
        if has_subcategory:
            conn.execute(f"ALTER TABLE app.{table} DROP COLUMN subcategory")
        for index, columns in _INDEXES.get(table, {}).items():
            conn.execute(f"CREATE INDEX {index} ON app.{table} ({columns})")


def _load_categories(conn: Any) -> None:
    """Collect the built-in and the user's own categories."""
    conn.execute(
        """
        CREATE OR REPLACE TEMP TABLE known_categories AS
        SELECT category_id, category, subcategory FROM app.user_categories
        """
    )
    # Absent until the first refresh of a profile.
    if conn.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'seeds' AND table_name = 'categories'
        """
    ).fetchone():
        conn.execute(
            """
            INSERT INTO known_categories
            SELECT category_id, category, subcategory FROM seeds.categories
            """
        )


def _create_missing_categories(conn: Any, tables: list[tuple[str, bool, bool]]) -> None:
    """Create a category for each name in use that has none, with its audit row."""
    names = " UNION ".join(
        f"SELECT category, {'subcategory' if has_subcategory else 'NULL'} AS subcategory, "  # noqa: S608  # table names are the literals above
        f"category_id FROM app.{table} WHERE category IS NOT NULL"
        for table, has_subcategory, _ in tables
    )
    missing = conn.execute(
        f"""
        SELECT DISTINCT n.category, n.subcategory FROM ({names}) AS n
        WHERE NOT EXISTS (
            SELECT 1 FROM known_categories AS k
            WHERE k.category_id = n.category_id
               OR (k.category = n.category
                   AND k.subcategory IS NOT DISTINCT FROM n.subcategory)
        )
        ORDER BY ALL
        """  # noqa: S608  # table names are the literals above
    ).fetchall()
    operation_id = f"op_{uuid4().hex}"
    for category, subcategory in missing:
        category_id = uuid4().hex[:12]
        conn.execute(
            """
            INSERT INTO app.user_categories (category_id, category, subcategory)
            VALUES (?, ?, ?)
            """,
            [category_id, category, subcategory],
        )
        conn.execute(
            "INSERT INTO known_categories VALUES (?, ?, ?)",
            [category_id, category, subcategory],
        )
        # system_doctor flags a protected row that no audit event accounts for.
        conn.execute(
            """
            INSERT INTO app.audit_log
                (audit_id, actor, action, target_schema, target_table, target_id,
                 after_value, operation_id)
            SELECT REPLACE(uuid()::VARCHAR, '-', ''), 'system',
                   'user_category.insert', 'app', 'user_categories', c.category_id,
                   to_json(c), ?
            FROM app.user_categories AS c
            WHERE c.category_id = ?
            """,
            [operation_id, category_id],
        )
