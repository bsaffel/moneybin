"""Copy names people gave their accounts into ``app.account_names``.

``init_schemas`` creates the table; this only fills it. Accounts nobody named
get a name at the end of the next refresh. See docs/specs/account-names.md.
"""

from typing import Any
from uuid import uuid4

from moneybin.extractors.account_identity import (
    account_handle,
    handle_refusal,
    numbered_name,
)


def migrate(conn: Any) -> None:
    """Copy each display-name override, numbering the ones that collide."""
    has_override = conn.execute(
        """
        SELECT 1 FROM duckdb_columns()
        WHERE schema_name = 'app' AND table_name = 'account_settings'
          AND column_name = 'display_name'
        """
    ).fetchone()
    if has_override is None:
        return
    overrides = conn.execute(
        """
        SELECT account_id, TRIM(display_name) FROM app.account_settings
        WHERE display_name IS NOT NULL
          AND account_id NOT IN (SELECT account_id FROM app.account_names)
        ORDER BY account_id
        """
    ).fetchall()
    taken = {
        row[0]
        for row in conn.execute(
            """
            SELECT handle FROM app.account_names
            UNION SELECT account_id FROM app.account_names
            UNION SELECT account_id FROM app.account_links
            UNION SELECT account_id FROM app.account_settings
            """
        ).fetchall()
    }
    # init_schemas may have made the table after V085 renamed this column.
    name_column = conn.execute(
        """
        SELECT column_name FROM duckdb_columns()
        WHERE schema_name = 'app' AND table_name = 'account_names'
          AND column_name IN ('account_name', 'display_name')
        """
    ).fetchone()[0]
    for account_id, wanted in overrides:
        # The naming step suggests a name instead, and asks about it.
        if handle_refusal(account_handle(wanted)) is not None:
            continue
        name, number = wanted, 1
        while account_handle(name) in taken:
            number += 1
            name = numbered_name(wanted, number)
        taken.add(account_handle(name))
        conn.execute(
            f"""
            INSERT INTO app.account_names
                (handle, account_id, {name_column}, is_current, created_at, updated_at)
            VALUES (?, ?, ?, TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,  # noqa: S608  # one of the two literals above
            [account_handle(name), account_id, name],
        )
        if name != wanted:
            conn.execute(
                """
                INSERT INTO app.account_name_reviews (account_id, status, opened_at)
                VALUES (?, 'pending', CURRENT_TIMESTAMP)
                ON CONFLICT DO NOTHING
                """,
                [account_id],
            )
    # system_doctor flags a protected row that no audit event accounts for.
    operation_id = f"op_{uuid4().hex}"
    for table, key, action in (
        ("account_names", "handle", "account_name.set"),
        ("account_name_reviews", "account_id", "account_name_review.open"),
    ):
        conn.execute(
            f"""
            INSERT INTO app.audit_log
                (audit_id, actor, action, target_schema, target_table, target_id,
                 after_value, operation_id)
            SELECT REPLACE(uuid()::VARCHAR, '-', ''), 'system', ?, 'app', ?, t.{key},
                   to_json(t), ?
            FROM app.{table} AS t
            WHERE NOT EXISTS (
                SELECT 1 FROM app.audit_log AS a
                WHERE a.target_table = ? AND a.target_id = t.{key}
            )
            """,  # noqa: S608  # table and key are the literals above
            [action, table, operation_id, table],
        )
