"""``query_read_tier`` sees every column a query reads, and fails closed."""

from __future__ import annotations

from collections.abc import Generator
from pathlib import Path

import pytest

from moneybin.database import Database
from moneybin.privacy.sql_query import query_read_tier
from moneybin.privacy.taxonomy import Tier
from tests.moneybin.test_cli._curation_helpers import make_curation_db


@pytest.fixture(scope="module")
def db(tmp_path_factory: pytest.TempPathFactory) -> Generator[Database, None, None]:
    path: Path = tmp_path_factory.mktemp("input_tier")
    database = make_curation_db(path)
    yield database
    database.close()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "SELECT count(*) FROM core.fct_transactions",
        "SELECT source_type, count(*) AS n FROM core.fct_transactions GROUP BY 1 ORDER BY n",
        "SELECT t.source_type FROM core.fct_transactions AS t",
        "WITH s AS (SELECT source_type AS kind FROM core.fct_transactions) SELECT kind FROM s",
        "SELECT x.kind FROM (SELECT source_type FROM core.fct_transactions) AS x(kind)",
        "WITH s AS (SELECT source_type FROM core.fct_transactions) SELECT * FROM s",
        "DESCRIBE core.fct_transactions",
        "DESCRIBE TABLE core.fct_transactions",
        "SHOW ALL TABLES",
        "SHOW TABLES FROM core",
    ],
)
def test_reading_only_low_columns_is_low(db: Database, sql: str) -> None:
    assert query_read_tier(db, sql) == Tier.LOW


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT amount FROM core.fct_transactions",
        "SELECT AMOUNT FROM core.fct_transactions",
        "SELECT count(*) FROM core.fct_transactions WHERE amount < 0",
        "SELECT count(*) FILTER (WHERE amount < 0) FROM core.fct_transactions",
        "SELECT source_type FROM core.fct_transactions ORDER BY amount",
        "SELECT source_type FROM core.fct_transactions GROUP BY 1 HAVING sum(amount) < 0",
        "SELECT source_type FROM core.fct_transactions QUALIFY row_number() OVER (ORDER BY amount) = 1",
        "SELECT count(*) FROM core.fct_transactions a JOIN core.fct_transactions b ON a.amount = b.amount",
        "SELECT count(*) FROM core.fct_transactions a JOIN core.fct_transactions b USING (amount)",
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM core.fct_transactions WHERE amount < 0)",
        "WITH s AS (SELECT amount AS source_type FROM core.fct_transactions) SELECT source_type FROM s",
        "SELECT * FROM core.fct_transactions",
        "SELECT source_type FROM core.fct_transactions UNION ALL SELECT description FROM core.fct_transactions",
        "SELECT notes[1].text FROM core.fct_transactions",
    ],
)
def test_a_guarded_column_counts_wherever_it_is_read(db: Database, sql: str) -> None:
    assert query_read_tier(db, sql) >= Tier.MEDIUM


@pytest.mark.parametrize(
    "sql",
    [
        # The whole row, named as a value.
        "SELECT fct_transactions FROM core.fct_transactions",
        "SELECT t FROM core.fct_transactions AS t",
        "SELECT to_json(t) FROM core.fct_transactions AS t",
        # Columns joined, picked or renamed without being named.
        "SELECT count(*) FROM core.fct_transactions a NATURAL JOIN core.fct_transactions b",
        "SELECT count(*) FROM core.fct_transactions a POSITIONAL JOIN core.fct_transactions b",
        "SELECT COLUMNS('am.*') FROM core.fct_transactions",
        "SELECT count(COLUMNS(*)) FROM core.fct_transactions",
        "SELECT #5 FROM core.fct_transactions",
        "SELECT a FROM core.fct_transactions AS t(a, b)",
        "SUMMARIZE core.fct_transactions",
        "SELECT * FROM (SUMMARIZE core.fct_transactions)",
        "PIVOT core.fct_transactions ON source_type USING count(*)",
        # DESCRIBE of a query binds it; a pivot's column names are stored values.
        "DESCRIBE SELECT * FROM (PIVOT core.fct_transactions ON description USING count(*))",
        "DESCRIBE (PIVOT core.fct_transactions ON description USING count(*))",
        "DESCRIBE PIVOT core.fct_transactions ON description USING count(*)",
        "DESCRIBE SELECT description FROM core.fct_transactions",
        "DESCRIBE SELECT source_type FROM core.fct_transactions",
        "DESCRIBE SUMMARIZE core.fct_transactions",
        "SELECT * FROM read_csv('/tmp/x.csv')",
        # Names nothing the catalog knows.
        "SELECT nope FROM core.fct_transactions",
        "SELECT nope FROM core.nope",
        "SELECT (",
        "DELETE FROM core.fct_transactions",
    ],
)
def test_what_cannot_be_bounded_is_critical(db: Database, sql: str) -> None:
    assert query_read_tier(db, sql) == Tier.CRITICAL


def test_an_undeclared_raw_column_counts_as_high(db: Database) -> None:
    """Raw holds statement text nobody classified, so it is never presumed Low."""
    db.execute("CREATE TABLE raw.undeclared (whatever VARCHAR)")

    assert query_read_tier(db, "SELECT whatever FROM raw.undeclared") == Tier.HIGH
