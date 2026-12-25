"""Rename the stored account-name columns from ``display_name`` to ``account_name``.

Reports already used ``account_name``; now every account surface does. No-op
where ``init_schemas`` made the table with the new column. Undo reads audit
rows from before this through ``BaseRepo.renamed_columns``.
"""

from typing import Any

_RENAMES = (
    ("account_names", "display_name", "account_name"),
    (
        "account_link_decisions",
        "provisional_display_name",
        "provisional_account_name",
    ),
    ("account_link_decisions", "candidate_display_name", "candidate_account_name"),
)


def migrate(conn: Any) -> None:
    """Rename each column that still has its old name."""
    for table, old, new in _RENAMES:
        has_old = conn.execute(
            """
            SELECT 1 FROM duckdb_columns()
            WHERE schema_name = 'app' AND table_name = ? AND column_name = ?
            """,
            [table, old],
        ).fetchone()
        if has_old:
            conn.execute(f"ALTER TABLE app.{table} RENAME COLUMN {old} TO {new}")
