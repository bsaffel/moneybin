"""Give the name ``raw.pdf_balances`` to the statement-balance table.

A PDF that was not a statement, named ``balances.pdf``, left a seed view under
that name. ``CREATE TABLE IF NOT EXISTS`` does nothing over a view, so the view
moves to ``raw.pdf__balances`` and the table is created here.
"""

from pathlib import Path
from typing import Any

_TABLE_SQL = Path(__file__).parents[1] / "schema" / "raw_pdf_balances.sql"


def migrate(conn: Any) -> None:
    """Rename the old seed view, if any, and create the table in its place."""
    if not conn.execute(
        """
        SELECT 1 FROM duckdb_views()
        WHERE schema_name = 'raw' AND view_name = 'pdf_balances'
        """
    ).fetchone():
        return
    conn.execute("ALTER VIEW raw.pdf_balances RENAME TO pdf__balances")
    conn.execute(_TABLE_SQL.read_text())
