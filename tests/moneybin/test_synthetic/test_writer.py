"""Tests for the synthetic data writer."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.synthetic.models import (
    GeneratedAccount,
    GeneratedTransaction,
    GenerationResult,
)


def _txn_for(
    account_name: str, transaction_id: str = "SYN0000000001"
) -> GeneratedTransaction:
    """One transaction on a named account.

    The writer ingests one DataFrame per raw table and DuckDB rejects a
    column-less frame, so an account under test needs at least one transaction.
    """
    return GeneratedTransaction(
        date=date(2024, 1, 15),
        amount=Decimal("-42.50"),
        description="TEST STORE",
        account_name=account_name,
        category="grocery",
        transaction_type="DEBIT",
        transaction_id=transaction_id,
    )


def _make_result(
    accounts: list[GeneratedAccount] | None = None,
    transactions: list[GeneratedTransaction] | None = None,
) -> GenerationResult:
    """Factory for a minimal GenerationResult."""
    if accounts is None:
        accounts = [
            GeneratedAccount(
                name="Test Checking",
                account_id="SYN00420001",
                account_type="checking",
                source_type="ofx",
                institution="Test Bank",
                opening_balance=Decimal("1000.00"),
            ),
        ]
    if transactions is None:
        transactions = [
            GeneratedTransaction(
                date=date(2024, 1, 15),
                amount=Decimal("-42.50"),
                description="TEST STORE",
                account_name="Test Checking",
                category="grocery",
                transaction_type="DEBIT",
                transaction_id="SYN0000000001",
            ),
        ]
    return GenerationResult(
        persona="test",
        seed=42,
        accounts=accounts,
        transactions=transactions,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
    )


class TestSyntheticWriter:
    """Test writing generated data to raw tables."""

    def test_ofx_source_dates_preserve_generated_calendar(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        SyntheticWriter(db).write(_make_result())
        db.execute("SET TimeZone = 'America/Los_Angeles'")
        assert db.execute(
            "SELECT date_posted_source_date FROM raw.ofx_transactions"
        ).fetchone() == (date(2024, 1, 15),)
        assert (
            db.execute(
                "SELECT statement_start_source_date, statement_end_source_date, "
                "ledger_balance_source_date FROM raw.ofx_balances"
            ).fetchone()
            == (date(2023, 12, 31),) * 3
        )

    def test_write_ofx_account(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        result = _make_result()
        writer = SyntheticWriter(db)
        counts = writer.write(result)
        assert counts["ofx_accounts"] == 1
        row = db.execute(
            "SELECT source_account_key, institution_org FROM raw.ofx_accounts"
        ).fetchone()
        assert row is not None
        assert row[0] == "SYN00420001"
        assert row[1] == "Test Bank"

    def test_write_ofx_transactions(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        result = _make_result()
        writer = SyntheticWriter(db)
        counts = writer.write(result)
        assert counts["ofx_transactions"] == 1
        row = db.execute("SELECT amount, payee FROM raw.ofx_transactions").fetchone()
        assert row is not None
        assert float(row[0]) == pytest.approx(-42.50)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
        assert row[1] == "TEST STORE"

    def test_write_ofx_balances(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        result = _make_result()
        writer = SyntheticWriter(db)
        counts = writer.write(result)
        assert counts["ofx_balances"] == 1
        row = db.execute("SELECT ledger_balance FROM raw.ofx_balances").fetchone()
        assert row is not None
        assert float(row[0]) == pytest.approx(1000.00)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete

    def test_ofx_opening_balance_is_dated_before_the_first_transaction(
        self, db: Database
    ) -> None:
        """`opening_balance` must mean the same thing in both writers.

        `core.fct_balances_daily` treats an observed balance as final for its
        day, so an anchor stamped on the first transaction date swallows that
        day's activity — the account's closing balance comes out short by the
        day-one net. The tabular writer starts its running balance at
        `opening_balance + first transaction`, i.e. before any activity, so
        stamping the anchor a day earlier is what makes one persona field mean
        one thing on both paths.
        """
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="Test Checking",
            account_id="SYN00420007",
            account_type="checking",
            source_type="ofx",
            institution="Test Bank",
            opening_balance=Decimal("1000.00"),
        )
        # Dated on the run's first day: the case an anchor stamped at
        # start_date cannot distinguish from "already included".
        first_day = GeneratedTransaction(
            date=date(2024, 1, 1),
            amount=Decimal("-42.50"),
            description="TEST STORE",
            account_name="Test Checking",
            category="grocery",
            transaction_type="DEBIT",
            transaction_id="SYN0000000001",
        )
        result = _make_result(accounts=[acct], transactions=[first_day])
        SyntheticWriter(db).write(result)

        row = db.execute(
            "SELECT ledger_balance, ledger_balance_date, statement_end_date "
            "FROM raw.ofx_balances"
        ).fetchone()
        assert row is not None
        assert Decimal(str(row[0])) == Decimal("1000.00")
        assert row[1].date() < first_day.date
        assert row[2].date() < first_day.date

    def test_write_csv_account(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="Test Card",
            account_id="SYN00420002",
            account_type="credit_card",
            source_type="csv",
            institution="Test CC",
            opening_balance=Decimal("0"),
        )
        txn = GeneratedTransaction(
            date=date(2024, 1, 10),
            amount=Decimal("-25.00"),
            description="STORE",
            account_name="Test Card",
            category="shopping",
            transaction_type="DEBIT",
            transaction_id="SYN0000000001",
        )
        result = _make_result(accounts=[acct], transactions=[txn])
        writer = SyntheticWriter(db)
        counts = writer.write(result)
        assert counts["tabular_accounts"] == 1
        row = db.execute(
            "SELECT source_account_key, institution_name FROM raw.tabular_accounts"
        ).fetchone()
        assert row is not None
        assert row[0] == "SYN00420002"
        assert row[1] == "Test CC"

    def test_ofx_balance_carries_the_account_currency(self, db: Database) -> None:
        """OFX accounts write their own currency, not a hard-coded USD."""
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="Eurozone Checking",
            account_id="SYN00420003",
            account_type="checking",
            source_type="ofx",
            institution="Banco Iberia",
            opening_balance=Decimal("2500.00"),
            currency_code="EUR",
        )
        result = _make_result(
            accounts=[acct], transactions=[_txn_for("Eurozone Checking")]
        )
        SyntheticWriter(db).write(result)

        row = db.execute("SELECT currency_code FROM raw.ofx_balances").fetchone()
        assert row is not None
        assert row[0] == "EUR"

    def test_tabular_account_carries_the_account_currency(self, db: Database) -> None:
        """The tabular path writes a different column than OFX — cover it too."""
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="UAE Checking",
            account_id="SYN00420004",
            account_type="checking",
            source_type="csv",
            institution="Emirates Bank",
            opening_balance=Decimal("9000.00"),
            currency_code="AED",
        )
        result = _make_result(accounts=[acct], transactions=[_txn_for("UAE Checking")])
        SyntheticWriter(db).write(result)

        row = db.execute("SELECT currency FROM raw.tabular_accounts").fetchone()
        assert row is not None
        assert row[0] == "AED"

    def test_accounts_in_one_run_keep_distinct_currencies(self, db: Database) -> None:
        """A mixed-currency persona must not collapse to one currency."""
        from moneybin.synthetic.writer import SyntheticWriter

        accounts = [
            GeneratedAccount(
                name="US Checking",
                account_id="SYN00420005",
                account_type="checking",
                source_type="ofx",
                institution="US Bank",
                opening_balance=Decimal("1000.00"),
            ),
            GeneratedAccount(
                name="UK Current Account",
                account_id="SYN00420006",
                account_type="checking",
                source_type="csv",
                institution="Thames Bank",
                opening_balance=Decimal("800.00"),
                currency_code="GBP",
            ),
        ]
        result = _make_result(
            accounts=accounts,
            transactions=[
                _txn_for("US Checking", "SYN0000000001"),
                _txn_for("UK Current Account", "SYN0000000002"),
            ],
        )
        SyntheticWriter(db).write(result)

        ofx = db.execute(
            "SELECT currency_code FROM raw.ofx_balances WHERE source_account_key = ?",
            ["SYN00420005"],
        ).fetchone()
        tabular = db.execute(
            "SELECT currency FROM raw.tabular_accounts WHERE source_account_key = ?",
            ["SYN00420006"],
        ).fetchone()
        assert ofx is not None
        assert tabular is not None
        assert ofx[0] == "USD"
        assert tabular[0] == "GBP"

    def test_write_csv_running_balance(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="Card",
            account_id="SYN00420002",
            account_type="credit_card",
            source_type="csv",
            institution="Test",
            opening_balance=Decimal("0"),
        )
        txns = [
            GeneratedTransaction(
                date=date(2024, 1, 5),
                amount=Decimal("-50.00"),
                description="A",
                account_name="Card",
                category="food",
                transaction_id="SYN0000000001",
            ),
            GeneratedTransaction(
                date=date(2024, 1, 10),
                amount=Decimal("-30.00"),
                description="B",
                account_name="Card",
                category="food",
                transaction_id="SYN0000000002",
            ),
        ]
        result = _make_result(accounts=[acct], transactions=txns)
        writer = SyntheticWriter(db)
        writer.write(result)
        rows = db.execute(
            "SELECT balance FROM raw.tabular_transactions ORDER BY transaction_date"
        ).fetchall()
        assert float(rows[0][0]) == pytest.approx(-50.00)  # type: ignore[reportUnknownArgumentType]  # 0 + (-50)
        assert float(rows[1][0]) == pytest.approx(-80.00)  # type: ignore[reportUnknownArgumentType]  # -50 + (-30)

    def test_csv_rows_are_numbered_newest_first(self, db: Database) -> None:
        """`core.fct_balances_daily` finds a day's close from file order."""
        from moneybin.synthetic.writer import SyntheticWriter

        acct = GeneratedAccount(
            name="Card",
            account_id="SYN00420002",
            account_type="credit_card",
            source_type="csv",
            institution="Test",
            opening_balance=Decimal("0"),
        )
        # The refund makes the closing balance the day's highest, so picking the
        # lowest balance (the fallback without row numbers) is visibly wrong.
        days_and_amounts = [
            (date(2023, 12, 31), "-10.00"),
            (date(2024, 1, 5), "-50.00"),
            (date(2024, 1, 5), "20.00"),
        ]
        txns = [
            GeneratedTransaction(
                date=day,
                amount=Decimal(amount),
                description="A",
                account_name="Card",
                category="food",
                transaction_id=f"SYN{i:010d}",
            )
            for i, (day, amount) in enumerate(days_and_amounts, start=1)
        ]
        SyntheticWriter(db).write(_make_result(accounts=[acct], transactions=txns))

        rows = db.execute(
            "SELECT transaction_date, row_number, balance "
            "FROM raw.tabular_transactions ORDER BY transaction_date, row_number"
        ).fetchall()
        assert rows == [
            (date(2023, 12, 31), 1, Decimal("-10.00")),
            (date(2024, 1, 5), 1, Decimal("-40.00")),
            (date(2024, 1, 5), 2, Decimal("-60.00")),
        ]

    def test_write_ground_truth(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        result = _make_result()
        writer = SyntheticWriter(db)
        counts = writer.write(result)
        assert counts["ground_truth"] == 1
        row = db.execute("SELECT persona, seed FROM synthetic.ground_truth").fetchone()
        assert row is not None
        assert row[0] == "test"
        assert row[1] == 42

    def test_source_file_uses_synthetic_uri(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        result = _make_result()
        writer = SyntheticWriter(db)
        writer.write(result)
        row = db.execute("SELECT source_file FROM raw.ofx_transactions").fetchone()
        assert row is not None
        assert row[0].startswith("synthetic://")

    def test_writer_emits_decimal_amounts(self, db: Database) -> None:
        """Writer must build DataFrames with Decimal values, not float, for monetary fields.

        The schema has DECIMAL(18,2) columns so DuckDB will coerce float→decimal on
        insert, but float in the row dict can silently corrupt values with more than
        2 significant decimal digits (e.g. 1.005 → 1.00 or 1.01). This test
        intercepts the DataFrames passed to ingest_dataframe to verify dtypes.
        """
        from decimal import Decimal
        from unittest.mock import patch

        import polars as pl

        from moneybin.synthetic.writer import SyntheticWriter

        ofx_acct = GeneratedAccount(
            name="OFX Checking",
            account_id="SYN00420001",
            account_type="checking",
            source_type="ofx",
            institution="Test Bank",
            opening_balance=Decimal("1234.56"),
        )
        csv_acct = GeneratedAccount(
            name="CSV Card",
            account_id="SYN00420002",
            account_type="credit_card",
            source_type="csv",
            institution="Test CC",
            opening_balance=Decimal("0.00"),
        )
        txns = [
            GeneratedTransaction(
                date=date(2024, 1, 15),
                amount=Decimal("-42.50"),
                description="STORE A",
                account_name="OFX Checking",
                category="grocery",
                transaction_type="DEBIT",
                transaction_id="SYN0000000001",
            ),
            GeneratedTransaction(
                date=date(2024, 1, 16),
                amount=Decimal("-25.99"),
                description="STORE B",
                account_name="CSV Card",
                category="shopping",
                transaction_type="DEBIT",
                transaction_id="SYN0000000002",
            ),
        ]
        result = _make_result(accounts=[ofx_acct, csv_acct], transactions=txns)
        writer = SyntheticWriter(db)

        # Intercept ingest_dataframe to capture the DataFrames before they hit DuckDB
        captured: list[tuple[str, pl.DataFrame]] = []
        original_ingest = db.ingest_dataframe

        def capturing_ingest(table: str, df: pl.DataFrame, **kwargs: Any) -> int:
            captured.append((table, df))
            return original_ingest(table, df, **kwargs)

        with patch.object(db, "ingest_dataframe", side_effect=capturing_ingest):
            writer.write(result)

        # For each monetary column, assert dtype is Decimal (not Float64)
        monetary_columns = {"amount", "ledger_balance", "balance"}
        float_violations: list[str] = []
        for table, df in captured:
            for col in df.columns:
                if col in monetary_columns:
                    dtype = df[col].dtype
                    if dtype == pl.Float64 or dtype == pl.Float32:
                        float_violations.append(
                            f"{table}.{col}: dtype is {dtype} (should be Decimal)"
                        )

        assert not float_violations, (
            "Writer produced Float columns for monetary fields; "
            f"expected pl.Decimal: {float_violations}"
        )


@pytest.mark.parametrize("host_zone", ["UTC", "America/New_York", "Asia/Tokyo"])
def test_synthetic_writer_preserves_utc_instants(
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
    host_zone: str,
) -> None:
    import time
    from datetime import UTC, datetime

    from moneybin.synthetic.writer import SyntheticWriter

    monkeypatch.setenv("TZ", host_zone)
    time.tzset()
    try:
        before = datetime.now(UTC)
        SyntheticWriter(db).write(_make_result())
        row = db.execute(
            "SELECT extracted_at, loaded_at, date_posted, amount "
            "FROM raw.ofx_transactions"
        ).fetchone()
        assert row is not None
        assert before <= row[0] <= datetime.now(UTC)
        assert before <= row[1] <= datetime.now(UTC)
        assert row[2] == datetime(2024, 1, 15, tzinfo=UTC)
        assert row[3] == Decimal("-42.50")
    finally:
        monkeypatch.undo()
        time.tzset()


class TestSeededImportHistory:
    """`import history` accounts for every row the generator wrote."""

    def _result(self) -> GenerationResult:
        accounts = [
            GeneratedAccount(
                name=name,
                account_id=account_id,
                account_type="checking",
                source_type=source_type,
                institution=institution,
                opening_balance=Decimal("1000.00"),
            )
            for name, account_id, source_type, institution in (
                # One feed's name starts with the other's, the longer one first.
                ("Bank A Card", "SYN00420001", "ofx", "Bank A Credit"),
                ("Bank A Checking", "SYN00420002", "ofx", "Bank A"),
                ("CSV Card", "SYN00420003", "csv", "Bank C"),
                ("CSV Savings", "SYN00420004", "csv", "Bank D"),
            )
        ]
        return _make_result(
            accounts=accounts,
            transactions=[
                _txn_for(a.name, f"SYN000000000{i}") for i, a in enumerate(accounts)
            ],
        )

    def test_one_complete_batch_per_source(self, db: Database) -> None:
        from moneybin.repositories.import_log_repo import ImportLogRepo
        from moneybin.synthetic.writer import SyntheticWriter

        SyntheticWriter(db).write(self._result())

        history = {
            row["source_origin"]: row
            for row in ImportLogRepo(db).get_import_history_page(limit=20).records
        }
        assert {
            origin: (row["source_type"], row["status"], row["rows_imported"])
            for origin, row in history.items()
        } == {
            "Bank A": ("ofx", "complete", 1),
            "Bank A Credit": ("ofx", "complete", 1),
            "synthetic_test": ("csv", "complete", 2),
        }
        assert db.execute(
            "SELECT COUNT(*) FROM app.import_log WHERE reverted_at IS NOT NULL"
        ).fetchone() == (0,)
        for table in (
            "ofx_accounts",
            "ofx_balances",
            "ofx_transactions",
            "tabular_accounts",
            "tabular_transactions",
        ):
            assert db.execute(
                f"""
                    SELECT COUNT(*) FROM raw.{table} AS r
                    LEFT JOIN app.import_log AS l
                      ON l.import_id = r.import_id
                     AND l.source_origin = r.source_origin
                    WHERE l.import_id IS NULL
                    """  # noqa: S608  # test input, not executing SQL
            ).fetchone() == (0,)

    def test_regenerating_supersedes_the_earlier_batches(self, db: Database) -> None:
        from moneybin.synthetic.writer import SyntheticWriter

        SyntheticWriter(db).write(self._result())
        SyntheticWriter(db).write(self._result())

        assert db.execute(
            "SELECT status, COUNT(*) FROM app.import_log GROUP BY 1 ORDER BY 1"
        ).fetchall() == [("complete", 3), ("reverted", 3)]

    def test_reset_closes_the_batches_it_empties(self, db: Database) -> None:
        from moneybin.repositories.import_log_repo import ImportLogRepo
        from moneybin.synthetic.reset import reset_synthetic_rows
        from moneybin.synthetic.writer import SyntheticWriter

        real = ImportLogRepo(db).begin_import(
            source_file="/statements/march.csv",
            source_type="csv",
            source_origin="example",
            account_names=[],
        )
        SyntheticWriter(db).write(self._result())

        reset_synthetic_rows(db)

        assert db.execute(
            "SELECT import_id FROM app.import_log WHERE status <> 'reverted'"
        ).fetchall() == [(real,)]
