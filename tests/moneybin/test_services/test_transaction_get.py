"""Tests for TransactionService.get()."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.payloads.transactions import TransactionRow
from moneybin.services.transaction_service import (
    TransactionGetResult,
    TransactionService,
)
from tests.moneybin.db_helpers import (
    create_core_tables_raw,
    install_categories,
    link_dim_accounts,
    name_account,
)


@pytest.fixture()
def txn_db(db: Database) -> Database:
    """Database with core+app tables and 4 test transactions."""
    conn = db.conn
    create_core_tables_raw(conn)

    conn.execute("""
        INSERT INTO core.dim_accounts
            (account_id, routing_number, account_type, institution_name, institution_fid,
             source_type, source_file, extracted_at, loaded_at, updated_at)
        VALUES
        ('A1', '111000025', 'CHECKING', 'Test Bank', '1234', 'ofx',
         'test.qfx', '2026-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
        ('A2', '222000050', 'SAVINGS', 'Other Bank', '5678', 'ofx',
         'other.qfx', '2026-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    """)  # test input, not executing SQL
    link_dim_accounts(conn)
    name_account(db, "A1", "Everyday Checking")

    conn.execute("""
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, transaction_date, amount,
            amount_absolute, transaction_direction, description,
            transaction_type, is_pending, currency_code, source_type,
            source_extracted_at, loaded_at,
            transaction_year, transaction_month, transaction_day,
            transaction_day_of_week, transaction_year_month,
            transaction_year_quarter,
            category, categorized_by, notes, tags, splits
        ) VALUES
        ('T1', 'A1', '2026-04-10', -50.00, 50.00, 'expense',
         'Coffee Shop', 'DEBIT', false, 'USD', 'ofx',
         '2026-04-10', CURRENT_TIMESTAMP,
         2026, 4, 10, 3, '2026-04', '2026-Q2',
         'Food & Drink', 'user', NULL, ['work', 'lunch'], NULL),
        ('T2', 'A1', '2026-04-15', 5000.00, 5000.00, 'income',
         'Employer Inc', 'CREDIT', false, 'USD', 'ofx',
         '2026-04-15', CURRENT_TIMESTAMP,
         2026, 4, 15, 1, '2026-04', '2026-Q2',
         NULL, NULL, NULL, NULL, NULL),
        ('T3', 'A2', '2026-03-10', -50.00, 50.00, 'expense',
         'Coffee Shop', 'DEBIT', false, 'USD', 'ofx',
         '2026-03-10', CURRENT_TIMESTAMP,
         2026, 3, 10, 1, '2026-03', '2026-Q1',
         'Food & Drink', 'user', NULL, NULL, NULL),
        ('T4', 'A1', '2026-02-10', -200.00, 200.00, 'expense',
         'Rent Payment', 'DEBIT', false, 'USD', 'ofx',
         '2026-02-10', CURRENT_TIMESTAMP,
         2026, 2, 10, 1, '2026-02', '2026-Q1',
         NULL, NULL, NULL, NULL, NULL)
    """)  # test input, not executing SQL

    return db


def _add_merchants(db: Database) -> None:
    """Give both coffee rows one merchant and the rent row another."""
    db.execute(
        "UPDATE core.fct_transactions SET merchant_id = "
        "CASE description WHEN 'Coffee Shop' THEN 'M1' WHEN 'Rent Payment' THEN 'M2' END"
    )
    db.execute(
        """
        CREATE OR REPLACE VIEW core.dim_merchants AS
        SELECT
            m.merchant_id, m.name AS raw_pattern, 'contains' AS match_type,
            m.name AS canonical_name, NULL::VARCHAR AS category_id,
            NULL::VARCHAR AS category, NULL::VARCHAR AS subcategory,
            'test' AS created_by, []::VARCHAR[] AS exemplars,
            CURRENT_TIMESTAMP AS created_at, CURRENT_TIMESTAMP AS updated_at
        FROM (VALUES ('M1', 'Coffee Shop'), ('M2', 'Landlord')) AS m(merchant_id, name)
        """
    )


class TestTransactionGet:
    """Tests for TransactionService.get()."""

    @pytest.mark.unit
    def test_returns_get_result(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get()
        assert isinstance(result, TransactionGetResult)
        assert len(result.transactions) == 4

    @pytest.mark.unit
    def test_transaction_fields(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get()
        t = next(x for x in result.transactions if x.transaction_id == "T1")
        assert isinstance(t, TransactionRow)
        assert t.account_id == "A1"
        assert t.amount == Decimal("-50.00")
        assert t.description == "Coffee Shop"
        assert t.category == "Food & Drink"

    @pytest.mark.unit
    def test_curation_fields_populated(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get()
        t = next(x for x in result.transactions if x.transaction_id == "T1")
        assert t.tags == ["work", "lunch"]
        assert t.notes is None
        assert t.splits is None

    @pytest.mark.unit
    def test_curation_fields_null_when_absent(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get()
        t = next(x for x in result.transactions if x.transaction_id == "T2")
        assert t.tags is None
        assert t.notes is None
        assert t.splits is None

    @pytest.mark.unit
    def test_filter_by_date_from(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(date_from="2026-04-01")
        assert len(result.transactions) == 2
        for t in result.transactions:
            assert t.transaction_date >= "2026-04-01"

    @pytest.mark.unit
    def test_filter_by_date_to(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(date_to="2026-03-31")
        assert len(result.transactions) == 2
        for t in result.transactions:
            assert t.transaction_date <= "2026-03-31"

    @pytest.mark.unit
    def test_filter_by_amount_min(self, txn_db: Database) -> None:
        # income only (positive)
        result = TransactionService(txn_db).get(amount_min=Decimal("0"))
        assert len(result.transactions) == 1
        assert result.transactions[0].transaction_id == "T2"

    @pytest.mark.unit
    def test_filter_by_amount_max(self, txn_db: Database) -> None:
        # expenses only (negative) — excludes T2 (income, 5000.00)
        result = TransactionService(txn_db).get(amount_max=Decimal("0"))
        assert len(result.transactions) == 3
        assert all(t.transaction_id != "T2" for t in result.transactions)

    @pytest.mark.unit
    def test_filter_by_categories(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(categories=["Food & Drink"])
        assert len(result.transactions) == 2
        for t in result.transactions:
            assert t.category == "Food & Drink"

    @pytest.mark.unit
    def test_valid_category_with_no_rows_in_the_period_is_an_empty_answer(
        self, txn_db: Database
    ) -> None:
        result = TransactionService(txn_db).get(
            categories=["Food & Drink"], date_from="2026-05-01"
        )
        assert result.transactions == []
        assert result.total_count == 0

    @pytest.mark.unit
    def test_unknown_category_is_refused_with_a_suggestion(
        self, txn_db: Database
    ) -> None:
        """One bad name rejects the whole repeated filter, and only it is named."""
        with pytest.raises(UserError) as exc:
            TransactionService(txn_db).get(categories=["Food & Drink", "Food & Drnik"])

        error = exc.value
        assert error.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
        assert error.details == {
            "close_matches": [{"category": "Food & Drink", "subcategory": None}]
        }
        # Typed text is unvetted, so it stays out of the logged message.
        assert "Drnik" not in error.message
        assert "'Food & Drnik'" in (error.hint or "")
        assert "'Food & Drink'" not in (error.hint or "")

    @pytest.mark.unit
    def test_inactive_category_is_still_a_valid_filter(self, txn_db: Database) -> None:
        install_categories(txn_db, ("Hobbies", None, False))
        result = TransactionService(txn_db).get(categories=["Hobbies"])
        assert result.transactions == []

    @pytest.mark.unit
    def test_subcategory_given_as_category_names_its_parent(
        self, txn_db: Database
    ) -> None:
        install_categories(
            txn_db, ("Food & Drink", None, True), ("Food & Drink", "Groceries", True)
        )
        with pytest.raises(UserError) as exc:
            TransactionService(txn_db).get(categories=["Groceries"])
        assert "Food & Drink / Groceries" in exc.value.message

    @pytest.mark.unit
    def test_filter_uncategorized_only(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(uncategorized_only=True)
        assert len(result.transactions) == 2
        for t in result.transactions:
            assert t.category is None

    @pytest.mark.unit
    def test_filter_by_description(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(description="coffee")
        assert len(result.transactions) == 2
        for t in result.transactions:
            assert "Coffee" in t.description

    @pytest.mark.unit
    def test_filter_by_exact_account_id(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(accounts=["A2"])
        assert len(result.transactions) == 1
        assert result.transactions[0].transaction_id == "T3"

    @pytest.mark.unit
    def test_filter_by_account_name(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(accounts=["Everyday Checking"])
        assert len(result.transactions) == 3
        for t in result.transactions:
            assert t.account_id == "A1"

    @pytest.mark.unit
    def test_multi_account_filter(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(accounts=["A1", "A2"])
        assert len(result.transactions) == 4

    @pytest.mark.unit
    @pytest.mark.parametrize("reference", ["coffee shop", "M1"])
    def test_filter_by_merchant_name_or_id(
        self, txn_db: Database, reference: str
    ) -> None:
        _add_merchants(txn_db)
        result = TransactionService(txn_db).get(merchant=reference)
        assert [t.transaction_id for t in result.transactions] == ["T1", "T3"]
        assert result.merchant_id == "M1"

    @pytest.mark.unit
    def test_unknown_merchant_is_rejected(self, txn_db: Database) -> None:
        _add_merchants(txn_db)
        with pytest.raises(UserError) as exc:
            TransactionService(txn_db).get(merchant="Nowhere")
        assert exc.value.code == error_codes.ENTITY_REFERENCE_NOT_FOUND

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("filters", "code"),
        [
            (
                {"date_from": "2026-04-02", "date_to": "2026-04-01"},
                error_codes.TRANSACTION_DATE_RANGE_INVALID,
            ),
            (
                {"amount_min": Decimal("1"), "amount_max": Decimal("0")},
                error_codes.TRANSACTION_AMOUNT_RANGE_INVALID,
            ),
        ],
    )
    def test_a_range_nothing_can_match_is_refused(
        self, txn_db: Database, filters: dict[str, Any], code: str
    ) -> None:
        with pytest.raises(UserError) as exc:
            TransactionService(txn_db).get(**filters)
        assert exc.value.code == code

    @pytest.mark.unit
    def test_unresolvable_account_is_rejected(self, txn_db: Database) -> None:
        with pytest.raises(UserError, match="No account matches"):
            TransactionService(txn_db).get(accounts=["DOES_NOT_EXIST_XYZ"])

    @pytest.mark.unit
    def test_partial_account_resolution_is_rejected(self, txn_db: Database) -> None:
        with pytest.raises(UserError, match="No account matches"):
            TransactionService(txn_db).get(
                accounts=["A1", "DOES_NOT_EXIST_XYZ"],
            )

    @pytest.mark.unit
    def test_cursor_pagination(self, txn_db: Database) -> None:
        first = TransactionService(txn_db).get(limit=2)
        assert len(first.transactions) == 2
        assert first.next_cursor is not None

        second = TransactionService(txn_db).get(limit=2, cursor=first.next_cursor)
        assert len(second.transactions) == 2
        assert second.next_cursor is None

        all_ids = {t.transaction_id for t in first.transactions} | {
            t.transaction_id for t in second.transactions
        }
        assert all_ids == {"T1", "T2", "T3", "T4"}

    @pytest.mark.unit
    def test_continuation_does_not_skip_after_a_row_ahead_of_it_is_deleted(
        self, txn_db: Database
    ) -> None:
        """Deleting a served row must not pull an unserved one past the boundary.

        Breaks under an offset cursor: page two resumes at OFFSET 2, and the
        delete shifts every later row up one, so T4 is never returned.
        """
        service = TransactionService(txn_db)
        first = service.get(limit=2)
        assert [t.transaction_id for t in first.transactions] == ["T2", "T1"]

        txn_db.execute("DELETE FROM core.fct_transactions WHERE transaction_id = 'T2'")
        second = service.get(limit=2, cursor=first.next_cursor)

        assert [t.transaction_id for t in second.transactions] == ["T3", "T4"]

    @pytest.mark.unit
    def test_continuation_does_not_repeat_after_a_row_prepends_ahead_of_it(
        self, txn_db: Database
    ) -> None:
        """A newer row arriving above the boundary must not re-serve page one.

        Breaks under an offset cursor: the insert shifts every later row down
        one, so OFFSET 2 hands back T1 — already returned on page one.
        """
        service = TransactionService(txn_db)
        first = service.get(limit=2)
        served = [t.transaction_id for t in first.transactions]

        txn_db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                description, source_type
            ) VALUES ('T0', 'A1', '2026-05-01', -1.00, 'Newer', 'ofx')
            """
        )
        second = service.get(limit=2, cursor=first.next_cursor)

        assert not set(served) & {t.transaction_id for t in second.transactions}
        assert [t.transaction_id for t in second.transactions] == ["T3", "T4"]

    @pytest.mark.unit
    def test_continuation_keeps_the_total_the_first_page_reported(
        self, txn_db: Database
    ) -> None:
        """One coherent total across a paged walk, per the keyset contract."""
        service = TransactionService(txn_db)
        first = service.get(limit=2)

        txn_db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                description, source_type
            ) VALUES ('T0', 'A1', '2026-05-01', -1.00, 'Newer', 'ofx')
            """
        )
        second = service.get(limit=2, cursor=first.next_cursor)

        assert first.total_count == 4
        assert second.total_count == 4

    @pytest.mark.unit
    def test_cursor_is_rejected_when_the_filters_change(self, txn_db: Database) -> None:
        """A cursor is bound to the filters that produced it."""
        service = TransactionService(txn_db)
        first = service.get(limit=2)

        with pytest.raises(UserError, match="Invalid pagination cursor"):
            service.get(limit=2, cursor=first.next_cursor, accounts=["A1"])

    @pytest.mark.unit
    def test_no_next_cursor_when_fits_in_one_page(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(limit=10)
        assert result.next_cursor is None

    @pytest.mark.unit
    def test_empty_result(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(date_from="2030-01-01")
        assert result.transactions == []
        assert result.next_cursor is None

    @pytest.mark.unit
    def test_result_has_transactions_and_cursor(self, txn_db: Database) -> None:
        """TransactionGetResult carries typed transactions and cursor."""
        result = TransactionService(txn_db).get()
        assert len(result.transactions) == 4
        assert result.next_cursor is None

    @pytest.mark.unit
    def test_next_cursor_propagated_on_paginated_result(self, txn_db: Database) -> None:
        result = TransactionService(txn_db).get(limit=2)
        assert result.next_cursor is not None

    @pytest.mark.unit
    def test_limit_zero_raises(self, txn_db: Database) -> None:
        with pytest.raises(ValueError, match="limit"):
            TransactionService(txn_db).get(limit=0)

    @pytest.mark.unit
    def test_malformed_cursor_raises(self, txn_db: Database) -> None:
        with pytest.raises(UserError, match="Invalid pagination cursor"):
            TransactionService(txn_db).get(cursor="not-valid-base64!!!")

    @pytest.mark.unit
    def test_offset_shaped_cursor_from_the_retired_scheme_is_rejected(
        self, txn_db: Database
    ) -> None:
        """A token the old base64(offset) scheme minted is no longer a cursor."""
        import base64

        stale = base64.b64encode(b"2").decode()
        with pytest.raises(UserError, match="Invalid pagination cursor"):
            TransactionService(txn_db).get(limit=2, cursor=stale)

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("snapshot", "after", "why"),
        [
            (("not-a-date", "T1"), ("not-a-date", "T1"), "non-ISO date"),
            (("2026-04-15", ""), ("2026-04-15", ""), "empty transaction_id"),
            ((1, 2), (1, 2), "non-string keys"),
        ],
    )
    def test_forged_cursor_keys_are_rejected_before_reaching_sql(
        self,
        txn_db: Database,
        snapshot: tuple[object, object],
        after: tuple[object, object],
        why: str,
    ) -> None:
        """Cursors are unsigned, so a forged key must not reach the predicate.

        Breaks per case: a non-ISO date raises DuckDB's ConversionException,
        which classify_user_error does not recognize, so the caller gets a
        traceback rather than an envelope; an empty transaction_id makes
        ``transaction_id > ''`` true for every row and re-serves a served page.
        """
        from moneybin.protocol.pagination import encode_keyset_cursor
        from moneybin.services.transaction_service import (
            TRANSACTION_CURSOR,
        )

        service = TransactionService(txn_db)
        scope = service._get_cursor_scope()  # pyright: ignore[reportPrivateUsage]
        forged = encode_keyset_cursor(
            namespace=TRANSACTION_CURSOR,
            scope=scope,
            snapshot=snapshot,  # type: ignore[arg-type]
            after=after,  # type: ignore[arg-type]
            total=4,
        )

        with pytest.raises(UserError, match="Invalid pagination cursor"):
            service.get(limit=2, cursor=forged)

    @pytest.mark.unit
    def test_continuation_cursor_converges_on_the_canonical_day_spelling(
        self, txn_db: Database
    ) -> None:
        """A minted cursor carries the canonical day, not the caller's spelling.

        `date.fromisoformat` accepts basic `20260415` as readily as extended
        `2026-04-15`. Both name the same day, so this cursor is valid and pages
        normally — but if the continuation it mints echoed the caller's
        spelling back, that spelling would ride along through every later page
        instead of the walk settling on one form.
        """
        from moneybin.protocol.pagination import (
            decode_keyset_cursor,
            encode_keyset_cursor,
        )
        from moneybin.services.transaction_service import (
            TRANSACTION_CURSOR,
        )

        service = TransactionService(txn_db)
        scope = service._get_cursor_scope()  # pyright: ignore[reportPrivateUsage]
        basic_form = encode_keyset_cursor(
            namespace=TRANSACTION_CURSOR,
            scope=scope,
            snapshot=("20260415", "T2"),
            after=("20260415", "T2"),
            total=4,
        )

        result = service.get(limit=1, cursor=basic_form)

        assert result.next_cursor is not None
        continuation = decode_keyset_cursor(
            result.next_cursor,
            namespace=TRANSACTION_CURSOR,
            scope=scope,
        )
        assert continuation.snapshot == ("2026-04-15", "T2")

    @pytest.mark.unit
    def test_continuation_that_precedes_its_snapshot_is_rejected(
        self, txn_db: Database
    ) -> None:
        """`after` may never sort ahead of the snapshot it continues.

        Both keys are individually well-formed, so the shape checks pass. But
        an `after` that precedes its snapshot in display order makes the
        continuation predicate *weaker* than the snapshot predicate rather than
        narrower, and the page re-serves rows the first page already returned —
        here T1, served on page one, comes back. Cursors are unsigned, so this
        is a reachable forgery, and the accounts keyset path already rejects it
        ("continuation precedes snapshot").
        """
        from moneybin.protocol.pagination import encode_keyset_cursor
        from moneybin.services.transaction_service import (
            TRANSACTION_CURSOR,
        )

        service = TransactionService(txn_db)
        scope = service._get_cursor_scope()  # pyright: ignore[reportPrivateUsage]
        # Rows sort transaction_date DESC, transaction_id ASC: T2, T1, T3, T4.
        # Swapping a real page-two cursor's two keys puts `after` (T2, newer)
        # ahead of `snapshot` (T1) instead of behind it.
        forged = encode_keyset_cursor(
            namespace=TRANSACTION_CURSOR,
            scope=scope,
            snapshot=("2026-04-10", "T1"),
            after=("2026-04-15", "T2"),
            total=4,
        )

        with pytest.raises(UserError, match="Invalid pagination cursor"):
            service.get(limit=2, cursor=forged)

    @pytest.mark.unit
    def test_uncategorized_only_is_the_queue_population(self, db: Database) -> None:
        """A row nobody is asked to categorize is not listed as uncategorized.

        The flag takes the queue's predicate, ``is_categorizable AND category
        IS NULL``, so a transfer leg with no category stays out of it.
        """
        create_core_tables_raw(db.conn)
        db.conn.execute("""
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                transaction_type, is_pending, currency_code, source_type,
                source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter,
                category, categorized_by, is_categorizable
            ) VALUES
            ('T_open', 'A1', '2026-04-01', -25.00, 25.00, 'expense',
             'Grocery Run', 'DEBIT', false, 'USD', 'csv',
             '2026-04-01', CURRENT_TIMESTAMP,
             2026, 4, 1, 2, '2026-04', '2026-Q2',
             NULL, NULL, true),
            ('T_leg', 'A1', '2026-04-02', -100.00, 100.00, 'expense',
             'Transfer Out', 'DEBIT', false, 'USD', 'csv',
             '2026-04-02', CURRENT_TIMESTAMP,
             2026, 4, 2, 3, '2026-04', '2026-Q2',
             NULL, NULL, false)
        """)  # test input, not executing SQL
        result = TransactionService(db).get(uncategorized_only=True)
        assert [t.transaction_id for t in result.transactions] == ["T_open"]
        assert result.total_count == 1

    @pytest.mark.unit
    def test_filter_by_memo(self, db: Database) -> None:
        """Description filter matches via the memo OR branch."""
        create_core_tables_raw(db.conn)
        db.conn.execute("""
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                transaction_type, is_pending, currency_code, source_type,
                source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter,
                memo, notes, tags, splits
            ) VALUES
            ('M1', 'A1', '2026-04-10', -10.00, 10.00, 'expense',
             'Acme Corp', 'DEBIT', false, 'USD', 'ofx',
             '2026-04-10', CURRENT_TIMESTAMP,
             2026, 4, 10, 3, '2026-04', '2026-Q2',
             'coffee shop', NULL, NULL, NULL)
        """)  # test input, not executing SQL
        result = TransactionService(db).get(description="coffee")
        assert len(result.transactions) == 1
        assert result.transactions[0].transaction_id == "M1"
        assert result.transactions[0].memo == "coffee shop"
