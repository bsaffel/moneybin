"""V088 drops the privacy classes a saved report used to store."""

from __future__ import annotations

from pathlib import Path

from moneybin.database import Database

_MIGRATION = "src/moneybin/sql/migrations/V088__drop_user_report_classes.sql"
_DROPPED = ("classes", "class_downgrades", "class_fingerprint")


def _columns(db: Database) -> list[str]:
    return [
        str(row[0])
        for row in db.execute(
            "SELECT column_name FROM duckdb_columns() "
            "WHERE schema_name = 'app' AND table_name = 'user_reports'"
        ).fetchall()
    ]


def test_v088_drops_the_stored_classes_and_keeps_every_report(db: Database) -> None:
    before = _columns(db)
    for column in _DROPPED:
        db.execute(f"ALTER TABLE app.user_reports ADD COLUMN {column} VARCHAR")
    db.execute(
        "INSERT INTO app.user_reports (report_id, name, query_sql, semantics, classes) "
        "VALUES ('user:r1', 'kept', 'SELECT 1 AS n', '{}', '{}')"
    )
    migration = (Path(__file__).parents[2] / _MIGRATION).read_text()

    # The second run is a profile whose schema file already lacks the columns.
    for _ in range(2):
        db.conn.execute(migration)

    assert _columns(db) == before
    assert db.execute("SELECT name, query_sql FROM app.user_reports").fetchall() == [
        ("kept", "SELECT 1 AS n")
    ]
