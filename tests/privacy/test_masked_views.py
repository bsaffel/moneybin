"""The views that hide account numbers before a query runs. All values invented."""

from __future__ import annotations

import logging
import re

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy import masked_views, sql_query
from moneybin.privacy.sql_lineage import SqlSchemaError
from moneybin.privacy.sql_query import (
    SqlQueryResult,
    display_classes,
    execute_sql_query,
)

_ONE = "111122225678"
_TWO = "999988885678"
_STAND_IN = re.compile(r"\*\*\*\*5678~[0-9a-f]{8}")


@pytest.fixture()
def links_db(populated_db: Database) -> Database:
    """Two accounts whose numbers share a last four, one of them twice."""
    for link_id, account_id, value in (
        ("l1", "acct_a", _ONE),
        ("l2", "acct_b", _TWO),
        ("l3", "acct_a", _ONE),
    ):
        populated_db.execute(
            "INSERT INTO app.account_links (link_id, account_id, ref_kind, "
            "ref_value, source_type, source_origin, status, decided_by, decided_at) "
            "VALUES (?, ?, 'source_native', ?, ?, 'example', 'accepted', 'auto', "
            "now())",
            [link_id, account_id, value, link_id],
        )
    return populated_db


def _run(db: Database, sql: str) -> SqlQueryResult:
    return execute_sql_query(db, sql, max_rows=100)


def test_accounts_that_share_a_last_four_stay_apart(links_db: Database) -> None:
    result = _run(
        links_db,
        "SELECT ref_value, COUNT(*) AS n FROM app.account_links GROUP BY 1 ORDER BY 2",
    )
    assert [row["n"] for row in result.records] == [1, 2]
    assert all(_STAND_IN.fullmatch(row["ref_value"]) for row in result.records)
    assert result.reads_stand_ins


def test_hidden_columns_join_to_each_other(links_db: Database) -> None:
    links_db.execute(
        "INSERT INTO raw.ofx_accounts (source_account_key, source_file, extracted_at) "
        "VALUES (?, 'a.ofx', now())",
        [_TWO],
    )
    result = _run(
        links_db,
        "SELECT l.account_id FROM raw.ofx_accounts a "
        "JOIN app.account_links l ON l.ref_value = a.source_account_key",
    )
    assert result.records == [{"account_id": "acct_b"}]


@pytest.mark.parametrize(
    "predicate",
    [
        f"ref_value = '{_ONE}'",
        "ref_value LIKE '1111%'",
        f"sha256(ref_value) = sha256('{_ONE}')",
    ],
)
def test_a_guess_cannot_be_confirmed(links_db: Database, predicate: str) -> None:
    result = _run(
        links_db,
        f"SELECT COUNT(*) AS n FROM app.account_links WHERE {predicate}",  # noqa: S608  # test input
    )
    assert result.records == [{"n": 0}]


def test_a_short_value_is_not_shown_as_its_own_tail(links_db: Database) -> None:
    links_db.execute(
        "UPDATE app.account_links SET ref_value = '4321' WHERE link_id = 'l2'"
    )
    result = _run(
        links_db, "SELECT ref_value FROM app.account_links WHERE link_id = 'l2'"
    )
    assert "4321" not in result.records[0]["ref_value"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT ref_value FROM {catalog}.app.account_links",
        'SELECT ref_value FROM "{catalog}"."app"."account_links"',
        "DESCRIBE {catalog}.app.account_links",
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM {catalog}.app.account_links)",
        "WITH x AS (SELECT * FROM {catalog}.app.account_links) SELECT * FROM x",
    ],
)
def test_naming_the_database_is_refused(links_db: Database, sql: str) -> None:
    """The one spelling that would reach past the views."""
    row = links_db.execute("SELECT current_database()").fetchone()
    assert row is not None
    with pytest.raises(UserError) as refused:
        _run(links_db, sql.format(catalog=row[0]))
    assert refused.value.code == error_codes.SQL_SCHEMA_NOT_ALLOWED


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM query('SELECT * FROM {catalog}.app.account_links')",
        "SELECT * FROM query_table('{catalog}.app.account_links')",
        "SELECT * FROM query_table(['{catalog}.app.account_links'])",
        "SELECT * FROM pragma_storage_info('{catalog}.app.account_links')",
        "SELECT l.link_id FROM app.account_links l "
        "WHERE EXISTS (SELECT 1 FROM query_table('{catalog}.app.account_links'))",
        "WITH x AS (SELECT * FROM query('FROM {catalog}.app.account_links')) "
        "SELECT * FROM x",
    ],
)
def test_naming_the_database_inside_a_string_is_refused(
    links_db: Database, sql: str
) -> None:
    """A table function reads a string the table-name check never sees."""
    row = links_db.execute("SELECT current_database()").fetchone()
    assert row is not None
    with pytest.raises(UserError) as refused:
        _run(links_db, sql.format(catalog=row[0]))
    assert refused.value.code == error_codes.SQL_SCHEMA_NOT_ALLOWED


@pytest.mark.parametrize("error", [AssertionError, SqlSchemaError])
def test_a_query_that_cannot_be_traced_still_prints(
    links_db: Database, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    sql = "SELECT account_id FROM app.account_links"
    result = _run(links_db, sql)

    def untraceable(*_: object) -> None:
        raise error("shape")

    monkeypatch.setattr(sql_query, "resolve_output_classes", untraceable)
    assert display_classes(links_db, sql, result.columns) == {}


def test_the_salt_cannot_be_read(
    links_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With it a caller could compute the stand-in of a guessed number."""
    monkeypatch.setattr(masked_views, "_SALT", "example-salt")
    for sql in ("SELECT salt FROM stand_in.salt", "SELECT * FROM memory.stand_in.salt"):
        with pytest.raises(UserError) as refused:
            _run(links_db, sql)
        assert refused.value.code == error_codes.SQL_SCHEMA_NOT_ALLOWED

    # pg_get_viewdef() is the one function that shows a view's text.
    result = execute_sql_query(
        links_db,
        "SELECT pg_get_viewdef(n) AS d FROM app.account_links, "
        "UNNEST(range(0, 100000)) AS t(n) WHERE d IS NOT NULL",
        max_rows=10_000,
    )
    assert any("account_links" in row["d"] for row in result.records)
    assert "example-salt" not in str(result.records)


def test_the_connection_is_restored_after_success_and_after_an_error(
    links_db: Database,
) -> None:
    before = links_db.execute("SELECT current_database()").fetchone()
    _run(links_db, "SELECT ref_value FROM app.account_links")
    with pytest.raises(UserError):
        _run(links_db, "SELECT CAST(ref_value AS BIGINT) FROM app.account_links")

    assert links_db.execute("SELECT current_database()").fetchone() == before
    assert links_db.execute(
        "SELECT COUNT(*) FROM duckdb_views() "
        "WHERE database_name = 'memory' AND NOT internal"
    ).fetchone() == (0,)
    assert links_db.execute(
        "SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = 'memory'"
    ).fetchone() == (0,)
    assert links_db.execute(
        "SELECT ref_value FROM app.account_links WHERE link_id = 'l1'"
    ).fetchone() == (_ONE,)


def test_an_undeclared_column_is_hidden_and_logged(
    links_db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    links_db.execute("ALTER TABLE app.account_links ADD COLUMN surprise VARCHAR")
    links_db.execute("UPDATE app.account_links SET surprise = 'not declared'")
    with caplog.at_level(logging.WARNING, logger="moneybin.privacy.masked_views"):
        result = _run(links_db, "SELECT DISTINCT surprise FROM app.account_links")
    assert result.records[0]["surprise"].startswith("*****~")
    assert "app.account_links.surprise" in caplog.text
    assert "not declared" not in caplog.text


def test_a_whole_masked_column_still_groups_by_value(links_db: Database) -> None:
    for account_id, routing in (("a", "021000021"), ("b", "011000015")):
        links_db.execute(
            "INSERT INTO raw.ofx_accounts "
            "(source_account_key, routing_number, source_file, extracted_at) "
            "VALUES (?, ?, 'a.ofx', now())",
            [account_id, routing],
        )
    result = _run(links_db, "SELECT DISTINCT routing_number AS r FROM raw.ofx_accounts")
    assert len(result.records) == 2
    assert all(re.fullmatch(r"\*{5}~[0-9a-f]{8}", r["r"]) for r in result.records)


def test_prep_account_id_joins_to_core(links_db: Database) -> None:
    """In ``prep`` it is MoneyBin's own id, which ``core`` already shows."""
    links_db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name) "
        "VALUES ('acct_a', 'Everyday')"
    )
    links_db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    links_db.execute(
        "CREATE VIEW prep.int_transactions__matched AS "
        "SELECT 'acct_a' AS account_id, 'key' AS source_account_key"
    )
    result = _run(
        links_db,
        "SELECT d.account_name FROM prep.int_transactions__matched m "
        "JOIN core.dim_accounts d USING (account_id)",
    )
    assert result.records == [{"account_name": "Everyday"}]
