"""Sync operational recovery is durable, additive and privacy protected."""

from moneybin.database import Database
from moneybin.privacy.sql_query import execute_sql_query


def test_nested_job_evidence_is_whole_value_protected(db: Database) -> None:
    """A raw native identifier in recovery evidence must not leak through SQL."""
    assert db.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE schema_name='app' AND table_name='sync_job_state'"
    ).fetchone() == (1,), "durable sync recovery table is missing"
    db.execute("""INSERT INTO app.sync_job_state (job_id, consumer_id, job_details)
                  VALUES ('00000000-0000-0000-0000-000000000001', 'synthetic-profile',
                  '{"native":{"account_id":"12-34-56"}}')""")
    result = execute_sql_query(
        db, "SELECT job_details FROM app.sync_job_state", max_rows=10
    )
    (row,) = result.records
    assert row["job_details"].startswith("*****~")
    assert "12-34-56" not in row["job_details"]
