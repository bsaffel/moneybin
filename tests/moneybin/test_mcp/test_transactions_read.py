"""Tests for the transactions MCP tool."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from fastmcp import FastMCP
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.database import get_database
from moneybin.mcp.tools.transactions import (
    register_transactions_tools,
    transactions,
)
from moneybin.seeds import refresh_views
from moneybin.services.transaction_service import TransactionService
from tests.moneybin.db_helpers import name_account

pytestmark = pytest.mark.usefixtures("mcp_db")


def _scope(**filters: Any) -> dict[str, object]:
    return TransactionService._get_cursor_scope(**filters)  # pyright: ignore[reportPrivateUsage]


def _insert_transactions() -> None:
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                merchant_name, merchant_id, transaction_type, is_pending,
                currency_code, source_type, source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter, category, categorized_by,
                notes, tags, splits
            ) VALUES
                (
                    'txn_1', 'ACC001', '2025-06-01', -25.00,
                    25.00, 'expense', 'Morning coffee', 'Coffee House',
                    'merchant_coffee', 'DEBIT', false, 'USD', 'ofx',
                    '2025-06-01', CURRENT_TIMESTAMP, 2025, 6, 1, 0,
                    '2025-06', '2025-Q2', 'Food & Drink', 'user',
                    NULL, NULL, NULL
                ),
                (
                    'txn_2', 'ACC001', '2025-06-01', -75.00,
                    75.00, 'expense', 'Dinner', 'Restaurant',
                    'merchant_restaurant', 'DEBIT', false, 'USD', 'ofx',
                    '2025-06-01', CURRENT_TIMESTAMP, 2025, 6, 1, 0,
                    '2025-06', '2025-Q2', 'Food & Drink', 'user',
                    NULL, NULL, NULL
                )
            """
        )
        db.execute(
            """
            CREATE OR REPLACE VIEW core.dim_merchants AS
            SELECT
                'merchant_coffee'::VARCHAR AS merchant_id,
                'Coffee House'::VARCHAR AS raw_pattern,
                'contains'::VARCHAR AS match_type,
                'Coffee House'::VARCHAR AS canonical_name,
                NULL::VARCHAR AS category_id,
                'Food & Drink'::VARCHAR AS category,
                NULL::VARCHAR AS subcategory,
                'test'::VARCHAR AS created_by,
                []::VARCHAR[] AS exemplars,
                CURRENT_TIMESTAMP AS created_at,
                CURRENT_TIMESTAMP AS updated_at
            UNION ALL
            SELECT
                'merchant_restaurant', 'Restaurant', 'contains',
                'Restaurant', NULL, 'Food & Drink', NULL, 'test', [],
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            """  # test fixture view, literal test data only
        )


@pytest.mark.unit
async def test_standard_registrar_uses_coarse_transaction_boundaries() -> None:
    srv = FastMCP("test")
    register_transactions_tools(srv)
    names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
    assert names == {"transactions", "transactions_annotate"}


@pytest.mark.unit
async def test_transactions_combines_every_filter(
    mcp_db: object,
) -> None:
    _insert_transactions()

    coarse = await transactions(
        accounts=["ACC001"],
        start=date(2025, 6, 1),
        end=date(2025, 6, 30),
        categories=["Food & Drink"],
        min_amount=Decimal("-50.00"),
        text="coffee",
        limit=100,
    )

    assert [row.transaction_id for row in coarse.data.transactions] == ["txn_1"]
    assert coarse.summary.total_count == 1
    assert coarse.summary.returned_count == 1
    assert coarse.summary.display_currency == "USD"
    assert coarse.summary.period == "2025-06-01 to 2025-06-30"


@pytest.mark.unit
async def test_unknown_category_is_an_error_not_an_empty_page(mcp_db: object) -> None:
    _insert_transactions()

    body = (await transactions(categories=["Food & Drnik"])).to_dict()

    assert body["status"] == "error"
    assert body["error"]["code"] == "taxonomy_category_reference_not_found"
    assert body["error"]["details"]["close_matches"] == [
        {"category": "Food & Drink", "subcategory": None}
    ]


@pytest.mark.unit
async def test_an_archived_account_is_found_by_id_and_by_name(
    mcp_db: object,
) -> None:
    _insert_transactions()
    with get_database(read_only=False) as db:
        db.execute(
            """
            UPDATE core.dim_accounts
            SET archived = TRUE, account_name = 'Archived Checking'
            WHERE account_id = 'ACC001'
            """
        )
        name_account(db, "ACC001", "Archived Checking")

    coarse = await transactions(accounts=["ACC001"], limit=100)

    assert [row.transaction_id for row in coarse.data.transactions] == [
        "txn_1",
        "txn_2",
    ]

    by_name = await transactions(accounts=["Archived Checking"], limit=100)

    assert by_name.data.transactions == coarse.data.transactions


@pytest.mark.unit
async def test_transactions_coarse_resolves_merchant_filter(
    mcp_db: object,
) -> None:
    _insert_transactions()

    result = await transactions(merchant="Coffee House")

    assert result.summary.total_count == 1
    assert [row.transaction_id for row in result.data.transactions] == ["txn_1"]


@pytest.mark.unit
async def test_transactions_coarse_paginates_with_exact_counts(
    mcp_db: object,
) -> None:
    _insert_transactions()

    first = await transactions(
        accounts=["ACC001"],
        start=date(2025, 6, 1),
        end=date(2025, 6, 30),
        categories=["Food & Drink"],
        min_amount=Decimal("-100.00"),
        max_amount=Decimal("0.00"),
        limit=1,
    )
    second = await transactions(
        accounts=["ACC001"],
        start=date(2025, 6, 1),
        end=date(2025, 6, 30),
        categories=["Food & Drink"],
        min_amount=Decimal("-100.00"),
        max_amount=Decimal("0.00"),
        limit=1,
        cursor=first.next_cursor,
    )

    assert first.summary.total_count == 2
    assert first.summary.returned_count == 1
    assert first.summary.has_more is True
    assert first.next_cursor is not None
    assert second.summary.total_count == 2
    assert second.summary.returned_count == 1
    assert second.summary.has_more is False
    assert second.next_cursor is None
    assert [
        first.data.transactions[0].transaction_id,
        second.data.transactions[0].transaction_id,
    ] == ["txn_1", "txn_2"]
    continuation = next(
        action for action in first.actions if action.startswith("Continue with ")
    )
    for argument in (
        "accounts=['ACC001']",
        "start='2025-06-01'",
        "end='2025-06-30'",
        "categories=['Food & Drink']",
        "min_amount=-100.00",
        "max_amount=0.00",
        "limit=1",
        f"cursor={first.next_cursor!r}",
    ):
        assert argument in continuation


@pytest.mark.unit
async def test_transaction_continuation_ignores_newer_matching_insert() -> None:
    _insert_transactions()
    first = await transactions(accounts=["ACC001"], limit=1)

    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                description, source_type, category, categorized_by
            ) VALUES (
                'txn_new_head', 'ACC001', DATE '2025-06-02', -10.00,
                'Newer transaction', 'ofx', 'Food & Drink', 'user'
            )
            """
        )
    second = await transactions(
        accounts=["ACC001"],
        limit=1,
        cursor=first.next_cursor,
    )

    assert [row.transaction_id for row in first.data.transactions] == ["txn_1"]
    assert [row.transaction_id for row in second.data.transactions] == ["txn_2"]
    assert first.summary.total_count == 2
    assert second.summary.total_count == 2


@pytest.mark.unit
async def test_transaction_continuation_keeps_initial_total_after_tail_insert() -> None:
    from moneybin.protocol.pagination import decode_keyset_cursor

    _insert_transactions()
    first = await transactions(accounts=["ACC001"], limit=1)

    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                description, source_type, category, categorized_by
            ) VALUES (
                'txn_new_tail', 'ACC001', DATE '2025-05-31', -10.00,
                'Older transaction', 'ofx', 'Food & Drink', 'user'
            )
            """
        )
    second = await transactions(
        accounts=["ACC001"],
        limit=1,
        cursor=first.next_cursor,
    )

    assert [row.transaction_id for row in second.data.transactions] == ["txn_2"]
    assert second.summary.total_count == 2
    assert second.next_cursor is not None
    continuation = decode_keyset_cursor(
        second.next_cursor,
        namespace="transactions",
        scope=_scope(accounts=["acc001"]),
    )
    assert continuation.total == 2


@pytest.mark.unit
async def test_transactions_coarse_rejects_continuation_before_its_snapshot() -> None:
    """`after` may never sort ahead of the snapshot it continues.

    Both keys are individually well-formed — two strings, ISO dates, non-empty
    ids — so only the ordering guard can reject this. Rows sort
    `transaction_date DESC, transaction_id ASC`, so the far-future `after` sorts
    ahead of the snapshot page one froze. That makes the continuation predicate
    weaker than the snapshot predicate rather than narrower, and the page
    re-serves txn_1, which page one already returned. Cursors are unsigned, so
    this is a reachable forgery; `TransactionService.get` already rejects it.
    """
    from moneybin.protocol.pagination import encode_keyset_cursor

    _insert_transactions()
    first = await transactions(accounts=["ACC001"], limit=1)
    assert [row.transaction_id for row in first.data.transactions] == ["txn_1"]

    response = await transactions(
        accounts=["ACC001"],
        limit=1,
        cursor=encode_keyset_cursor(
            namespace="transactions",
            scope=_scope(accounts=["acc001"]),
            snapshot=("2025-06-01", "txn_1"),
            after=("2025-12-31", "txn_0"),
            total=2,
        ),
    )

    assert response.error is not None
    assert response.error.code == "transaction_cursor_invalid"


@pytest.mark.unit
async def test_transactions_coarse_rejects_an_inversion_spelled_in_two_iso_forms() -> (
    None
):
    """A basic-form snapshot must not let a later extended-form day through.

    As raw strings `2025-06-02` sorts behind `20250601`, so an uncanonicalized
    ordering guard reads this pair as a valid continuation even though the
    continuation day is the later one — re-serving txn_1 and txn_2.
    """
    from moneybin.protocol.pagination import encode_keyset_cursor

    _insert_transactions()

    response = await transactions(
        accounts=["ACC001"],
        limit=1,
        cursor=encode_keyset_cursor(
            namespace="transactions",
            scope=_scope(accounts=["acc001"]),
            snapshot=("20250601", "txn_1"),
            after=("2025-06-02", "txn_0"),
            total=2,
        ),
    )

    assert response.error is not None
    assert response.error.code == "transaction_cursor_invalid"


@pytest.mark.unit
async def test_transactions_coarse_cursor_is_bound_to_filters(
    mcp_db: object,
) -> None:
    _insert_transactions()
    first = await transactions(accounts=["ACC001"], limit=1)

    response = await transactions(
        accounts=["ACC001"],
        categories=["Food & Drink"],
        limit=1,
        cursor=first.next_cursor,
    )

    assert response.error is not None
    assert response.error.code == "transaction_cursor_invalid"


@pytest.mark.unit
async def test_transactions_coarse_rejects_non_date_key_before_query() -> None:
    from moneybin.protocol.pagination import encode_keyset_cursor

    cursor = encode_keyset_cursor(
        namespace="transactions",
        scope=_scope(),
        snapshot=("not-a-date", "txn-a"),
        after=("also-not-a-date", "txn-b"),
        total=2,
    )

    response = await transactions(cursor=cursor)

    assert response.error is not None
    assert response.error.code == "transaction_cursor_invalid"


@pytest.mark.unit
async def test_transaction_cursor_is_validated_before_reference_data_access() -> None:
    from unittest.mock import patch

    from moneybin.protocol.pagination import encode_keyset_cursor

    cursor = encode_keyset_cursor(
        namespace="transactions",
        scope=_scope(accounts=["checking"]),
        snapshot=("not-a-date", "txn-a"),
        after=("also-not-a-date", "txn-b"),
        total=2,
    )

    with patch(
        "moneybin.services.transaction_service.AccountService",
        side_effect=AssertionError("reference data accessed"),
    ):
        response = await transactions(accounts=["CHECKING"], cursor=cursor)

    assert response.error is not None
    assert response.error.code == "transaction_cursor_invalid"


def _insert_mixed_currency_transactions() -> None:
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                transaction_type, is_pending, currency_code, source_type,
                source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter
            ) VALUES
                (
                    'txn_eur', 'ACC001', '2025-06-02', -30.00, 30.00, 'expense',
                    'Cafe Paris', 'DEBIT', false, 'EUR', 'ofx',
                    '2025-06-02', CURRENT_TIMESTAMP, 2025, 6, 2, 1,
                    '2025-06', '2025-Q2'
                ),
                (
                    'txn_usd', 'ACC001', '2025-06-02', -30.00, 30.00, 'expense',
                    'Diner', 'DEBIT', false, 'USD', 'ofx',
                    '2025-06-02', CURRENT_TIMESTAMP, 2025, 6, 2, 1,
                    '2025-06', '2025-Q2'
                )
            """
        )


@pytest.mark.unit
async def test_transactions_rows_name_their_own_currency(mcp_db: object) -> None:
    """Two -30.00 rows in different currencies are not the same charge.

    The envelope's `summary.display_currency` is null for a mixed result by
    design, so the row is the only place that can answer what unit an amount
    is in. Without it an agent reading this tool sees two identical numbers.
    """
    _insert_mixed_currency_transactions()

    response = await transactions(limit=100)
    rows = response.to_dict()["data"]["transactions"]
    by_id = {row["transaction_id"]: row for row in rows}

    assert by_id["txn_eur"]["currency_code"] == "EUR"
    assert by_id["txn_usd"]["currency_code"] == "USD"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("tool_filters", "cli_flags", "expected"),
    [
        ({}, [], ["txn_1", "txn_2", "txn_3"]),
        (
            {"accounts": ["ACC001", "ACC002"]},
            ["--account", "ACC001", "--account", "ACC002"],
            ["txn_1", "txn_2", "txn_3"],
        ),
        ({"accounts": ["ACC002"]}, ["--account", "ACC002"], ["txn_3"]),
        (
            {"categories": ["Food & Drink", "Travel"]},
            ["--category", "Food & Drink", "--category", "Travel"],
            ["txn_1", "txn_2"],
        ),
        ({"merchant": "coffee house"}, ["--merchant", "coffee house"], ["txn_1"]),
        ({"uncategorized": True}, ["--uncategorized"], ["txn_3"]),
    ],
)
async def test_tool_and_command_list_the_same_transactions(
    tool_filters: dict[str, Any], cli_flags: list[str], expected: list[str]
) -> None:
    """Both surfaces give the same rows, order and total for the same filters."""
    _insert_transactions()
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                description, source_type, is_categorizable
            ) VALUES (
                'txn_3', 'ACC002', DATE '2025-05-31', -10.00,
                'No category yet', 'ofx', TRUE
            )
            """
        )
        # The command reopens the database, which rebuilds both views from these.
        db.execute(
            """
            INSERT INTO app.user_merchants (merchant_id, canonical_name, created_by)
            VALUES ('merchant_coffee', 'Coffee House', 'user')
            """
        )
        db.execute(
            """
            INSERT INTO app.user_categories (category_id, category)
            VALUES ('cat_food', 'Food & Drink'), ('cat_travel', 'Travel')
            """
        )
        refresh_views(db)

    tool = (await transactions(**tool_filters)).to_dict()
    command = CliRunner().invoke(
        app, ["transactions", "list", *cli_flags, "--output", "json"]
    )

    assert command.exit_code == 0, command.output
    listed = json.loads(command.stdout)
    for body in (tool, listed):
        rows = body["data"]["transactions"]
        assert [row["transaction_id"] for row in rows] == expected
        assert body["summary"]["total_count"] == len(expected)
