"""Tests for Database.transaction()."""

from __future__ import annotations

import duckdb
import pytest

from moneybin.database import Database

pytestmark = pytest.mark.unit


@pytest.fixture
def table(db: Database) -> Database:
    db.execute("CREATE TABLE t (x INTEGER)")
    return db


def _rows(db: Database) -> list[int]:
    return [row[0] for row in db.execute("SELECT x FROM t ORDER BY x").fetchall()]


def _assert_no_open_transaction(db: Database) -> None:
    db.begin()  # DuckDB refuses to nest, so this raises if one was left open.
    db.rollback()


def test_commits_on_success(table: Database) -> None:
    with table.transaction():
        table.execute("INSERT INTO t VALUES (1)")
    _assert_no_open_transaction(table)
    assert _rows(table) == [1]


def test_commits_when_the_block_returns_early(table: Database) -> None:
    def write() -> str:
        with table.transaction():
            table.execute("INSERT INTO t VALUES (1)")
            return "done"

    assert write() == "done"
    _assert_no_open_transaction(table)
    assert _rows(table) == [1]


@pytest.mark.parametrize("error", [ValueError, KeyboardInterrupt, SystemExit])
def test_rolls_back_and_reraises(table: Database, error: type[BaseException]) -> None:
    with pytest.raises(error), table.transaction():
        table.execute("INSERT INTO t VALUES (1)")
        raise error
    _assert_no_open_transaction(table)
    assert _rows(table) == []


def test_join_leaves_commit_and_rollback_to_the_caller(table: Database) -> None:
    with pytest.raises(ValueError), table.transaction():
        with table.transaction(join=True):
            table.execute("INSERT INTO t VALUES (1)")
        assert _rows(table) == [1]
        raise ValueError
    assert _rows(table) == []


def test_nesting_without_join_is_refused(table: Database) -> None:
    with pytest.raises(duckdb.TransactionException, match="within a transaction"):
        with table.transaction(), table.transaction():
            pass
    _assert_no_open_transaction(table)


def test_cancelled_request_cannot_publish_after_transaction_body(
    table: Database,
) -> None:
    from moneybin.services.request_lifetime import (
        PublicationCancelledError,
        RequestLifetime,
        request_lifetime_scope,
    )

    lifetime = RequestLifetime()
    with request_lifetime_scope(lifetime), pytest.raises(PublicationCancelledError):
        with table.transaction():
            table.execute("INSERT INTO t VALUES (1)")
            lifetime.cancel()
    _assert_no_open_transaction(table)
    assert _rows(table) == []
