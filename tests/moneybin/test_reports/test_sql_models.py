"""Live execution tests for SQL-backed report models."""

from __future__ import annotations

import math
from collections.abc import Generator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import SQLMESH_ROOT, Database
from tests.moneybin.sqlmesh_model_helpers import load_model, rendered_model_sql

_REPORT_MODELS = SQLMESH_ROOT / "models" / "reports"


def _install_report(db: Database, name: str) -> None:
    """Install a report model as SQLMesh renders it, macros expanded."""
    body = rendered_model_sql(_REPORT_MODELS / f"{name}.sql")
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute(  # test-selected shipped model name
        f"CREATE OR REPLACE VIEW reports.{name} AS {body}"
    )


def _install_realized_fx_sources(model_db: Database) -> None:
    model_db.execute("""
        CREATE OR REPLACE TABLE core.fct_realized_fx_gains (
            realized_fx_gain_id VARCHAR,
            account_id VARCHAR,
            conversion_id VARCHAR,
            currency_lot_id VARCHAR,
            currency_code VARCHAR,
            home_currency VARCHAR,
            cost_basis_method VARCHAR,
            valuation_source_type VARCHAR,
            coverage_status VARCHAR,
            coverage_reason VARCHAR,
            disposed_amount DECIMAL(18, 2),
            proceeds DECIMAL(18, 2),
            cost_basis DECIMAL(18, 2),
            gain_loss DECIMAL(18, 2),
            fee_amount DECIMAL(18, 2),
            valuation_rate DECIMAL(18, 8),
            acquisition_date DATE,
            disposal_date DATE,
            valuation_rate_date DATE,
            updated_at TIMESTAMP,
            reconciliation_status VARCHAR
        )
    """)
    model_db.execute("""
        INSERT INTO core.fct_realized_fx_gains VALUES
            ('gain-a', 'acct', 'dispose', 'lot-a', 'EUR', 'USD', 'fifo',
             'actual', 'complete', NULL, 30.00, 36.00, 30.00, 6.00, 0.00,
             1.20000000, '2026-01-02', '2026-03-04', '2026-03-04',
             '2026-03-04 12:00:00', 'reconciled'),
            ('gain-b', 'acct', 'dispose', 'lot-b', 'EUR', 'USD', 'fifo',
             'actual', 'complete', NULL, 15.00, 18.00, 16.50, 1.50, 0.00,
             1.20000000, '2026-02-03', '2026-03-04', '2026-03-04',
             '2026-03-04 12:00:00', 'reconciled')
    """)
    model_db.execute("""
        CREATE OR REPLACE TABLE core.fct_currency_lots (
            currency_lot_id VARCHAR,
            account_id VARCHAR,
            source_conversion_id VARCHAR,
            source_investment_transaction_id VARCHAR,
            source_transfer_id VARCHAR,
            currency_code VARCHAR,
            acquisition_type VARCHAR,
            cost_basis_method VARCHAR,
            home_currency VARCHAR,
            coverage_status VARCHAR,
            coverage_reason VARCHAR,
            original_quantity DECIMAL(18, 2),
            remaining_quantity DECIMAL(18, 2),
            cost_basis_total DECIMAL(18, 2),
            cost_basis_remaining DECIMAL(18, 2),
            basis_incomplete BOOLEAN,
            acquisition_date DATE,
            updated_at TIMESTAMP
        )
    """)
    model_db.execute("""
        INSERT INTO core.fct_currency_lots VALUES
            ('lot-a', 'acct', 'acquire-a', NULL, NULL, 'EUR', 'conversion',
             'fifo', 'USD', 'complete', NULL, 30.00, 0.00, 30.00, 0.00,
             FALSE, '2026-01-02', '2026-03-04 12:00:00'),
            ('lot-b', 'acct', 'acquire-b', NULL, 'transfer-b', 'EUR', 'transfer',
             'fifo', 'USD', 'complete', NULL, 15.00, 0.00, 16.50, 0.00,
             FALSE, '2026-02-03', '2026-03-04 12:00:00')
    """)
    model_db.execute("""
        CREATE OR REPLACE TABLE core.bridge_currency_conversions (
            conversion_id VARCHAR,
            transfer_pair_id VARCHAR,
            from_transaction_id VARCHAR,
            to_transaction_id VARCHAR,
            from_account_id VARCHAR,
            to_account_id VARCHAR,
            from_source_transaction_id VARCHAR,
            to_source_transaction_id VARCHAR,
            source_shape VARCHAR,
            from_currency VARCHAR,
            to_currency VARCHAR,
            home_currency VARCHAR,
            valuation_source_type VARCHAR,
            from_source_type VARCHAR,
            from_source_origin VARCHAR,
            to_source_type VARCHAR,
            to_source_origin VARCHAR,
            coverage_status VARCHAR,
            coverage_reason VARCHAR,
            from_amount DECIMAL(18, 2),
            to_amount DECIMAL(18, 2),
            executed_rate DECIMAL(18, 8),
            home_value DECIMAL(18, 2),
            valuation_rate DECIMAL(18, 8),
            from_date DATE,
            to_date DATE,
            valuation_rate_date DATE,
            updated_at TIMESTAMP
        )
    """)
    model_db.execute("""
        INSERT INTO core.bridge_currency_conversions VALUES
            ('dispose', 'transfer-dispose', 'txn-from', 'txn-to', 'acct',
             'acct-home', 'source-from', 'source-to', 'linked_two_row', 'EUR',
             'USD', 'USD', 'actual', 'manual', 'statement-a', 'manual',
             'statement-a', 'complete', NULL, 45.00, 54.00, 1.20000000,
             54.00, 1.20000000, '2026-03-04', '2026-03-04', '2026-03-04',
             '2026-03-04 12:00:00')
    """)
    model_db.execute("""
        CREATE OR REPLACE TABLE core.dim_accounts (
            account_id VARCHAR,
            account_name VARCHAR,
            updated_at TIMESTAMP
        )
    """)
    model_db.execute("""
        INSERT INTO core.dim_accounts VALUES
            ('acct', 'Travel Wallet', '2026-03-06 12:00:00')
    """)


def test_realized_fx_preserves_one_row_per_consumed_lot(
    model_db: Database,
) -> None:
    """A multi-lot disposal retains each lot's basis and acquisition lineage."""
    _install_realized_fx_sources(model_db)
    model_path = _REPORT_MODELS / "realized_fx.sql"
    assert model_path.is_file(), "realized FX report model is missing"
    _install_report(model_db, "realized_fx")

    rows = model_db.execute("""
        SELECT conversion_id, currency_lot_id, source_conversion_id,
               source_transfer_id, account_name, currency_code, home_currency,
               disposed_amount, proceeds, cost_basis, gain_loss
        FROM reports.realized_fx
        ORDER BY currency_lot_id
    """).fetchall()

    assert rows == [
        (
            "dispose",
            "lot-a",
            "acquire-a",
            None,
            "Travel Wallet",
            "EUR",
            "USD",
            Decimal("30.00"),
            Decimal("36.00"),
            Decimal("30.00"),
            Decimal("6.00"),
        ),
        (
            "dispose",
            "lot-b",
            "acquire-b",
            "transfer-b",
            "Travel Wallet",
            "EUR",
            "USD",
            Decimal("15.00"),
            Decimal("18.00"),
            Decimal("16.50"),
            Decimal("1.50"),
        ),
    ]


def test_realized_fx_exposes_only_lot_grain_amounts(model_db: Database) -> None:
    """The lot-grain report omits conversion totals that repeat across rows."""
    _install_realized_fx_sources(model_db)
    _install_report(model_db, "realized_fx")

    cursor = model_db.execute("SELECT * FROM reports.realized_fx LIMIT 0")
    columns = {description[0] for description in cursor.description or ()}

    assert {"from_amount", "to_amount"}.isdisjoint(columns)
    assert {
        "disposed_amount",
        "proceeds",
        "cost_basis",
        "fee_amount",
        "gain_loss",
    } <= columns


def test_realized_fx_updated_at_includes_account_name_source(
    model_db: Database,
) -> None:
    """Freshness advances when the joined account display name advances."""
    _install_realized_fx_sources(model_db)
    _install_report(model_db, "realized_fx")

    updated_at = model_db.execute("""
        SELECT updated_at
        FROM reports.realized_fx
        WHERE currency_lot_id = 'lot-a'
    """).fetchone()

    assert updated_at == (datetime(2026, 3, 6, 12),)


def test_realized_fx_keeps_incomplete_rows_without_joined_lineage(
    model_db: Database,
) -> None:
    """An incomplete gain remains visible when its lot lineage is unavailable."""
    _install_realized_fx_sources(model_db)
    model_db.execute("""
        INSERT INTO core.fct_realized_fx_gains VALUES
            ('gain-incomplete', 'acct', 'missing-conversion', NULL, 'EUR', 'USD',
             'fifo', 'actual', 'incomplete', 'missing_acquisition_basis', 5.00,
             6.00, NULL, NULL, 0.00, 1.20000000, NULL, '2026-03-05',
             '2026-03-05', '2026-03-05 12:00:00', 'reconciled')
    """)
    _install_report(model_db, "realized_fx")

    row = model_db.execute("""
        SELECT realized_fx_gain_id, conversion_id, currency_lot_id,
               coverage_status, coverage_reason, acquisition_date, cost_basis,
               gain_loss, updated_at
        FROM reports.realized_fx
        WHERE realized_fx_gain_id = 'gain-incomplete'
    """).fetchone()

    assert row == (
        "gain-incomplete",
        "missing-conversion",
        None,
        "incomplete",
        "missing_acquisition_basis",
        None,
        None,
        None,
        datetime(2026, 3, 6, 12),
    )


def test_realized_fx_nulls_fabricated_acquisition_date_for_unmatched_inventory(
    model_db: Database,
) -> None:
    """A negative-inventory disposal's placeholder acquisition_date is hidden.

    The accounting loader sets ``acquisition_date = disposal_date`` on an
    unmatched-remainder slice as a zero-basis placeholder, not an observed
    date (``cost_basis.py``'s ``_UNMATCHED_LOT_ID`` slice). The report must
    not publish that placeholder as a real acquisition date.
    """
    _install_realized_fx_sources(model_db)
    model_db.execute("""
        INSERT INTO core.fct_realized_fx_gains VALUES
            ('gain-unmatched', 'acct', 'dispose', NULL, 'EUR', 'USD', 'fifo',
             'actual', 'incomplete', 'negative_inventory', 5.00, 6.00, NULL,
             NULL, 0.00, 1.20000000, '2026-03-04', '2026-03-04', '2026-03-04',
             '2026-03-04 12:00:00', 'reconciled')
    """)
    _install_report(model_db, "realized_fx")

    row = model_db.execute("""
        SELECT currency_lot_id, coverage_reason, acquisition_date, disposal_date
        FROM reports.realized_fx
        WHERE realized_fx_gain_id = 'gain-unmatched'
    """).fetchone()

    assert row == (None, "negative_inventory", None, date(2026, 3, 4))


@pytest.fixture()
def model_db(
    tmp_path: Path, mock_secret_store: MagicMock
) -> Generator[Database, None, None]:
    database = Database(
        tmp_path / "report-model.duckdb",
        secret_store=mock_secret_store,
        no_auto_upgrade=True,
        read_only=False,
    )
    yield database
    database.close()


def _install_balance_drift_sources(
    model_db: Database, *, currency: str | None = "USD"
) -> None:
    model_db.execute("""
        CREATE TABLE core.dim_accounts (
            account_id VARCHAR,
            account_name VARCHAR,
            archived BOOLEAN,
            currency_code VARCHAR
        )
    """)
    model_db.execute("""
        CREATE TABLE core.fct_balances_daily (
            account_id VARCHAR,
            balance_date DATE,
            balance DECIMAL(18, 2),
            is_observed BOOLEAN,
            reconciliation_delta DECIMAL(18, 2),
            currency_code VARCHAR
        )
    """)
    model_db.execute("""
        CREATE TABLE core.fct_investment_transactions (account_id VARCHAR)
    """)
    model_db.execute("""
        CREATE VIEW core.fct_balances AS
        SELECT account_id, assertion_date AS balance_date, balance,
               'assertion' AS source_type
        FROM app.balance_assertions
    """)
    model_db.execute(
        """
        INSERT INTO core.dim_accounts VALUES (?, ?, ?, ?)
        """,
        ["checking", "Checking", False, currency],
    )


def test_balance_drift_uses_independent_transaction_derived_position(
    model_db: Database,
) -> None:
    """Assertion drift compares against the pre-assertion computed position."""
    _install_balance_drift_sources(model_db)
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES (?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00")],
    )
    # Independently derived: the transaction-based position is $1,000 and the
    # user assertion is $1,200, so fct_balances_daily resets to $1,200 and
    # records reconciliation_delta = $1,200 - $1,000 = $200.
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES (?, ?, ?, ?, ?, ?)
        """,
        [
            "checking",
            "2026-04-01",
            Decimal("1200.00"),
            True,
            Decimal("200.00"),
            "USD",
        ],
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        """
        SELECT asserted_balance, computed_balance, drift, drift_abs, status
        FROM reports.balance_drift
        """
    ).fetchone()
    assert row == (
        Decimal("1200.00"),
        Decimal("1000.00"),
        Decimal("200.00"),
        Decimal("200.00"),
        "drift",
    )


def test_balance_drift_without_reconciliation_adjustment_uses_daily_balance(
    model_db: Database,
) -> None:
    """An interpolated daily balance has no reconciliation adjustment."""
    _install_balance_drift_sources(model_db)
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES (?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00")],
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES (?, ?, ?, ?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00"), False, None, "USD"],
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        """
        SELECT computed_balance, drift, status
        FROM reports.balance_drift
        """
    ).fetchone()
    assert row == (Decimal("1200.00"), Decimal("0.00"), "clean")


def test_balance_drift_ignores_an_unanchored_account(model_db: Database) -> None:
    """A NULL spine row has no assertion date to join, so drift never sees it."""
    _install_balance_drift_sources(model_db)
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES (?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00")],
    )
    for row in (
        ["checking", "2026-04-01", Decimal("1200.00"), False, None, "USD"],
        ["brokerage", "2026-04-01", None, False, None, "USD"],
    ):
        model_db.execute(
            "INSERT INTO core.fct_balances_daily VALUES (?, ?, ?, ?, ?, ?)", row
        )
    _install_report(model_db, "balance_drift")

    rows = model_db.execute(
        "SELECT computed_balance, drift, status FROM reports.balance_drift"
    ).fetchall()
    assert rows == [(Decimal("1200.00"), Decimal("0.00"), "clean")]


def test_balance_drift_first_observation_has_no_independent_position(
    model_db: Database,
) -> None:
    """The first observed balance has no prior transaction-derived anchor."""
    _install_balance_drift_sources(model_db)
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES (?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00")],
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES (?, ?, ?, ?, ?, ?)
        """,
        ["checking", "2026-04-01", Decimal("1200.00"), True, None, "USD"],
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        """
        SELECT computed_balance, drift, status
        FROM reports.balance_drift
        """
    ).fetchone()
    assert row == (None, None, "no-data")


def test_spending_trend_uses_zero_filled_calendar_months(
    model_db: Database,
) -> None:
    """Calendar comparisons include missing category-months as zero spend."""
    model_db.execute("""
        CREATE TABLE core.dim_accounts (
            account_id VARCHAR,
            archived BOOLEAN
        )
    """)
    model_db.execute("""
        CREATE TABLE core.fct_transactions (
            account_id VARCHAR,
            transaction_date DATE,
            amount DECIMAL(18, 2),
            category VARCHAR,
            is_transfer BOOLEAN,
            currency_code VARCHAR
        )
    """)
    model_db.execute(
        """
        INSERT INTO core.dim_accounts VALUES (?, ?)
        """,
        ["checking", False],
    )
    # Independently derived calendar series for Food:
    #   2024-01 = 100, 2024-02 = 0, 2024-03 = 300
    #   2025-03 = 500
    # Therefore Mar-2024 trailing average = (100 + 0 + 300) / 3,
    # and Mar-2025 YoY delta = 500 - 300. Every row is USD, so per-currency
    # segmentation leaves these figures untouched (Requirement 7).
    model_db.execute(
        """
        INSERT INTO core.fct_transactions VALUES
            (?, ?, ?, ?, ?, ?),
            (?, ?, ?, ?, ?, ?),
            (?, ?, ?, ?, ?, ?)
        """,
        [
            "checking",
            "2024-01-15",
            Decimal("-100.00"),
            "Food",
            False,
            "USD",
            "checking",
            "2024-03-15",
            Decimal("-300.00"),
            "Food",
            False,
            "USD",
            "checking",
            "2025-03-15",
            Decimal("-500.00"),
            "Food",
            False,
            "USD",
        ],
    )

    _install_report(model_db, "spending_trend")

    february = model_db.execute(
        """
        SELECT total_spend, txn_count, prev_month_spend, mom_delta, mom_pct
        FROM reports.spending_trend
        WHERE category = 'Food' AND year_month = '2024-02'
        """
    ).fetchone()
    assert february == (
        Decimal("0.00"),
        0,
        Decimal("100.00"),
        Decimal("-100.00"),
        -1.0,
    )

    march_2024 = model_db.execute(
        """
        SELECT prev_month_spend, mom_delta, mom_pct, trailing_3mo_avg
        FROM reports.spending_trend
        WHERE category = 'Food' AND year_month = '2024-03'
        """
    ).fetchone()
    assert march_2024 is not None
    assert march_2024[:3] == (Decimal("0.00"), Decimal("300.00"), None)
    assert math.isclose(float(march_2024[3]), (100 + 0 + 300) / 3)

    march_2025 = model_db.execute(
        """
        SELECT prev_year_spend, yoy_delta, yoy_pct, trailing_3mo_avg
        FROM reports.spending_trend
        WHERE category = 'Food' AND year_month = '2025-03'
        """
    ).fetchone()
    assert march_2025 is not None
    assert march_2025[:2] == (Decimal("300.00"), Decimal("200.00"))
    assert math.isclose(float(march_2025[2]), 2 / 3)
    assert math.isclose(float(march_2025[3]), (0 + 0 + 500) / 3)


# --------------------------------------------------------------------------
# No-silent-blend invariant (multi-currency.md Requirements 5 and 7).
#
# Every report that sums money segments per currency_code. Each fixture below
# holds equal amounts in two currencies, so a blended figure is exactly double
# a segmented one — the two answers can never be confused.
# --------------------------------------------------------------------------


def _install_transaction_sources(model_db: Database) -> None:
    """Create the core tables the transaction-grain report models read."""
    model_db.execute("""
        CREATE TABLE core.dim_accounts (
            account_id VARCHAR,
            account_name VARCHAR,
            archived BOOLEAN,
            include_in_net_worth BOOLEAN,
            currency_code VARCHAR
        )
    """)
    model_db.execute("""
        CREATE TABLE core.fct_transactions (
            transaction_id VARCHAR,
            account_id VARCHAR,
            transaction_date DATE,
            amount DECIMAL(18, 2),
            description VARCHAR,
            merchant_id VARCHAR,
            merchant_name VARCHAR,
            category VARCHAR,
            is_transfer BOOLEAN,
            currency_code VARCHAR
        )
    """)
    model_db.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, account_name, archived, include_in_net_worth, currency_code)
        VALUES ('checking', 'Checking', FALSE, TRUE, 'USD')
        """
    )


def _months_ago(count: int) -> date:
    """First day of the month ``count`` months before the current one."""
    today = date.today()
    index = today.year * 12 + today.month - 1 - count
    return date(index // 12, index % 12 + 1, 1)


def _add_transaction(
    model_db: Database,
    *,
    transaction_id: str,
    date: str,
    amount: str,
    currency: str | None,
    category: str | None = "Food",
    merchant_id: str | None = "m1",
    merchant_name: str | None = "Cafe",
) -> None:
    model_db.execute(
        """
        INSERT INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, amount, description,
             merchant_id, merchant_name, category, is_transfer, currency_code)
        VALUES (?, 'checking', ?, ?, 'txn', ?, ?, ?, FALSE, ?)
        """,
        [
            transaction_id,
            date,
            Decimal(amount),
            merchant_id,
            merchant_name,
            category,
            currency,
        ],
    )


def test_cash_flow_segments_one_account_holding_two_currencies(
    model_db: Database,
) -> None:
    """A USD card carrying a EUR purchase reports each currency separately."""
    _install_transaction_sources(model_db)
    _add_transaction(
        model_db, transaction_id="t1", date="2024-01-05", amount="-100", currency="USD"
    )
    _add_transaction(
        model_db, transaction_id="t2", date="2024-01-06", amount="-100", currency="EUR"
    )

    _install_report(model_db, "cash_flow")

    rows = model_db.execute(
        """
        SELECT currency_code, outflow, net, txn_count
        FROM reports.cash_flow
        WHERE year_month = '2024-01'
        ORDER BY currency_code
        """
    ).fetchall()
    assert rows == [
        ("EUR", Decimal("-100.00"), Decimal("-100.00"), 1),
        ("USD", Decimal("-100.00"), Decimal("-100.00"), 1),
    ]


def test_spending_trend_segments_one_category_across_currencies(
    model_db: Database,
) -> None:
    """Equal USD and EUR spend in one category never becomes a doubled total."""
    _install_transaction_sources(model_db)
    _add_transaction(
        model_db, transaction_id="t1", date="2024-01-05", amount="-100", currency="USD"
    )
    _add_transaction(
        model_db, transaction_id="t2", date="2024-01-06", amount="-100", currency="EUR"
    )

    _install_report(model_db, "spending_trend")

    rows = model_db.execute(
        """
        SELECT currency_code, total_spend, txn_count
        FROM reports.spending_trend
        WHERE year_month = '2024-01' AND category = 'Food'
        ORDER BY currency_code
        """
    ).fetchall()
    assert rows == [
        ("EUR", Decimal("100.00"), 1),
        ("USD", Decimal("100.00"), 1),
    ]


def test_spending_trend_densifies_only_observed_currency_pairs(
    model_db: Database,
) -> None:
    """The calendar grid fills months per observed (category, currency) pair.

    Densifying every category against every currency would invent
    (Rent, EUR) rows for a user who only ever paid rent in USD.
    """
    _install_transaction_sources(model_db)
    _add_transaction(
        model_db,
        transaction_id="t1",
        date="2024-01-05",
        amount="-100",
        currency="USD",
        category="Rent",
    )
    _add_transaction(
        model_db,
        transaction_id="t2",
        date="2024-02-06",
        amount="-100",
        currency="EUR",
        category="Food",
    )

    _install_report(model_db, "spending_trend")

    pairs = model_db.execute(
        """
        SELECT DISTINCT category, currency_code
        FROM reports.spending_trend
        ORDER BY category
        """
    ).fetchall()
    assert pairs == [("Food", "EUR"), ("Rent", "USD")]


def test_merchant_activity_segments_one_merchant_across_currencies(
    model_db: Database,
) -> None:
    """One merchant billed in two currencies yields one row per currency."""
    _install_transaction_sources(model_db)
    _add_transaction(
        model_db, transaction_id="t1", date="2024-01-05", amount="-100", currency="USD"
    )
    _add_transaction(
        model_db, transaction_id="t2", date="2024-01-06", amount="-100", currency="EUR"
    )

    _install_report(model_db, "merchant_activity")

    rows = model_db.execute(
        """
        SELECT currency_code, total_spend, txn_count
        FROM reports.merchant_activity
        WHERE merchant_id = 'm1'
        ORDER BY currency_code
        """
    ).fetchall()
    assert rows == [
        ("EUR", Decimal("100.00"), 1),
        ("USD", Decimal("100.00"), 1),
    ]


def test_large_transactions_scores_against_a_same_currency_baseline(
    model_db: Database,
) -> None:
    """Category z-scores use a per-currency median and MAD, not a blended one.

    USD spend in Food is 10/20/30/40/50 (median 30, MAD 10) and EUR spend is
    1000/2000/3000/4000/5000 (median 3000, MAD 1000). Both scales put their
    largest charge at (max - median) / (1.4826 * MAD) = 20 / 14.826 = 1.349.
    Blending the ten rows moves the median to (50 + 1000) / 2 = 525, which
    scores the largest USD charge far below zero instead.
    """
    _install_transaction_sources(model_db)
    for index, amount in enumerate((10, 20, 30, 40, 50), start=1):
        _add_transaction(
            model_db,
            transaction_id=f"usd{index}",
            date="2024-01-05",
            amount=f"-{amount}",
            currency="USD",
        )
    for index, amount in enumerate((1000, 2000, 3000, 4000, 5000), start=1):
        _add_transaction(
            model_db,
            transaction_id=f"eur{index}",
            date="2024-01-05",
            amount=f"-{amount}",
            currency="EUR",
        )

    _install_report(model_db, "large_transactions")

    rows = model_db.execute(
        """
        SELECT currency_code, amount_zscore_category
        FROM reports.large_transactions
        WHERE transaction_id IN ('usd5', 'eur5')
        ORDER BY currency_code
        """
    ).fetchall()
    assert [row[0] for row in rows] == ["EUR", "USD"]
    expected = 20 / (1.4826 * 10)
    for _, zscore in rows:
        assert zscore is not None
        assert math.isclose(float(zscore), expected, rel_tol=1e-9)


def test_large_transactions_ranks_top_100_within_each_currency(
    model_db: Database,
) -> None:
    """is_top_100 compares like units — a small USD charge is not outranked."""
    _install_transaction_sources(model_db)
    _add_transaction(
        model_db, transaction_id="usd1", date="2024-01-05", amount="-5", currency="USD"
    )
    for index in range(1, 102):
        _add_transaction(
            model_db,
            transaction_id=f"eur{index}",
            date="2024-01-05",
            amount=f"-{1000 + index}",
            currency="EUR",
        )

    _install_report(model_db, "large_transactions")

    usd_flag = model_db.execute(
        "SELECT is_top_100 FROM reports.large_transactions WHERE transaction_id = 'usd1'"
    ).fetchone()
    assert usd_flag == (True,)
    smallest_eur = model_db.execute(
        "SELECT is_top_100 FROM reports.large_transactions WHERE transaction_id = 'eur1'"
    ).fetchone()
    assert smallest_eur == (False,)


def test_recurring_subscriptions_does_not_interleave_two_currency_streams(
    model_db: Database,
) -> None:
    """Two same-priced monthly streams stay two monthly candidates.

    Merging them interleaves the dates, halving the inferred cadence and
    misreporting two monthly subscriptions as one biweekly charge.
    """
    _install_transaction_sources(model_db)
    for index in range(1, 5):
        month_start = _months_ago(index)
        _add_transaction(
            model_db,
            transaction_id=f"usd{index}",
            date=month_start.isoformat(),
            amount="-20",
            currency="USD",
        )
        _add_transaction(
            model_db,
            transaction_id=f"eur{index}",
            date=month_start.replace(day=15).isoformat(),
            amount="-20",
            currency="EUR",
        )

    _install_report(model_db, "recurring_subscriptions")

    rows = model_db.execute(
        """
        SELECT currency_code, cadence, occurrence_count
        FROM reports.recurring_subscriptions
        WHERE merchant_id = 'm1'
        ORDER BY currency_code
        """
    ).fetchall()
    assert rows == [("EUR", "monthly", 4), ("USD", "monthly", 4)]


_ELIGIBILITY_MACRO_CALLERS = (
    "cash_flow",
    "large_transactions",
    "merchant_activity",
    "recurring_subscriptions",
    "spending_trend",
)
# These read balances, not transactions, so they write their own archive rule.
_BALANCE_REPORT_MODELS = frozenset({
    "balance_drift",
    "net_worth",
    "net_worth_accounts",
    "net_worth_currencies",
})


def test_report_models_take_eligibility_from_the_shared_macro() -> None:
    """No report model hand-writes the transfer/archive filter the macro owns."""
    from sqlglot import exp
    from sqlmesh.core.model import SqlModel

    for path in sorted(_REPORT_MODELS.glob("*.sql")):
        owned = {"is_transfer", "archived"}
        if path.stem in _BALANCE_REPORT_MODELS:
            owned = {"is_transfer"}
        model = load_model(path)
        assert isinstance(model, SqlModel)
        assert isinstance(model.query, exp.Query)
        calls_macro = "report_eligible_transaction" in model.python_env
        assert calls_macro == (path.stem in _ELIGIBILITY_MACRO_CALLERS), (
            f"{path.name}: calls @report_eligible_transaction = {calls_macro}; "
            "update _ELIGIBILITY_MACRO_CALLERS if that is intended"
        )
        handwritten = {c.name for c in model.query.find_all(exp.Column)} & owned
        assert not handwritten, (
            f"{path.name} reads {sorted(handwritten)} directly; call "
            "@report_eligible_transaction instead"
        )


@pytest.mark.parametrize("report", _ELIGIBILITY_MACRO_CALLERS)
def test_transaction_reports_drop_transfers_and_archived_accounts(
    model_db: Database, report: str
) -> None:
    """The shared eligibility predicate excludes both, in every model calling it."""
    _install_transaction_sources(model_db)
    for index in range(1, 5):
        _add_transaction(
            model_db,
            transaction_id=f"t{index}",
            date=_months_ago(index).isoformat(),
            amount="-20",
            currency="USD",
        )
    _install_report(model_db, report)

    def row_count() -> int:
        row = model_db.execute(
            f"SELECT COUNT(*) FROM reports.{report}"  # noqa: S608  # parametrized shipped model name
        ).fetchone()
        assert row is not None
        return int(row[0])

    assert row_count() > 0

    model_db.execute("UPDATE core.fct_transactions SET is_transfer = TRUE")
    assert row_count() == 0

    model_db.execute("UPDATE core.fct_transactions SET is_transfer = FALSE")
    model_db.execute("UPDATE core.dim_accounts SET archived = TRUE")
    assert row_count() == 0


def test_balance_drift_withholds_a_drift_across_two_currencies(
    model_db: Database,
) -> None:
    """A balance stating its own currency is never subtracted from another one.

    Reachable through an ordinary sequence this milestone itself creates: an
    OFX or Plaid observation states its currency (fct_balances prefers the
    observation's own over the account's), `system doctor` flags the account as
    unknown-currency, and the user runs the fix it recommends —
    `accounts set --currency` — choosing a different code. The account override
    and the historical observation then disagree, and subtracting them produces
    a number in no unit at all, labelled with the newer one.
    """
    _install_balance_drift_sources(model_db, currency="USD")
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES ('checking', '2024-01-02', 105.00)
        """
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES
            ('checking', '2024-01-02', 100.00, FALSE, NULL, 'EUR')
        """
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        "SELECT computed_balance, drift, status FROM reports.balance_drift"
    ).fetchone()
    # 5.00 here would be 105 USD minus 100 EUR reported as USD.
    assert row == (None, None, "currency-mismatch")


@pytest.mark.parametrize(
    ("account_currency", "observation_currency"),
    [("USD", None), (None, "USD"), (None, None)],
    ids=["observation-unknown", "account-unknown", "both-unknown"],
)
def test_balance_drift_still_reports_when_one_side_has_no_currency(
    model_db: Database,
    account_currency: str | None,
    observation_currency: str | None,
) -> None:
    """An unknown currency is not a contradiction, so the drift still reports.

    The guard withholds only when two *known* currencies disagree. Withholding
    on an unknown side instead would blank this report for every account nobody
    has assigned a currency to yet — which is the state a fresh import leaves
    behind, and precisely the population `system doctor`'s currency_integrity
    check exists to walk the user out of.

    The both-known cases are covered above; only these three branches of the
    `NOT ... IS NULL AND NOT ... IS NULL` guard were unexercised, so a change
    that started (or stopped) withholding here would not have been caught.
    """
    _install_balance_drift_sources(model_db, currency=account_currency)
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES ('checking', '2024-01-02', 105.00)
        """
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES
            ('checking', '2024-01-02', 100.00, FALSE, NULL, ?)
        """,
        [observation_currency],
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        "SELECT computed_balance, drift, status FROM reports.balance_drift"
    ).fetchone()
    # 105.00 asserted - 100.00 computed = 5.00 drift; the model's own bands are
    # clean (<1) / warning (<10) / drift (>=10), so 5.00 is 'warning'. The point
    # is that a position is computed at all — the withheld case reports
    # (None, None, 'currency-mismatch').
    assert row == (Decimal("100.00"), Decimal("5.00"), "warning")


def test_balance_drift_reports_the_currency_the_position_is_denominated_in(
    model_db: Database,
) -> None:
    """Drift is a same-account comparison, so it names one currency per row."""
    _install_balance_drift_sources(model_db, currency="EUR")
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES ('checking', '2024-01-02', 105.00)
        """
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES
            ('checking', '2024-01-02', 100.00, FALSE, NULL, 'EUR')
        """
    )

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        "SELECT currency_code, drift FROM reports.balance_drift"
    ).fetchone()
    assert row == ("EUR", Decimal("5.00"))


def test_balance_drift_says_it_cannot_reconcile_an_investment_ledger(
    model_db: Database,
) -> None:
    """A hand-kept brokerage's assertion is cash plus positions; no drift exists.

    The ledger's buys, sells and dividends never reach `core.fct_transactions`,
    so the transaction-derived balance is the deposits alone, and the assertion
    also counts positions at market value. Subtracting the two would publish
    every share held as drift; the row names why it has no figure instead.
    """
    _install_balance_drift_sources(model_db, currency="USD")
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES ('checking', '2025-12-31', 17125.00)
        """
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES
            ('checking', '2025-12-31', 17125.00, TRUE, 2125.00, 'USD')
        """
    )
    model_db.execute("INSERT INTO core.fct_investment_transactions VALUES ('checking')")

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        """
        SELECT asserted_balance, computed_balance, drift, drift_pct, status
        FROM reports.balance_drift
        """
    ).fetchone()
    # 15,000.00 computed and 2,125.00 drift would be the deposits-only answer.
    assert row == (Decimal("17125.00"), None, None, None, "investment-ledger")


def test_balance_drift_names_the_ledger_before_a_currency_mismatch(
    model_db: Database,
) -> None:
    """A ledger account with a currency mismatch still reports investment-ledger.

    The spec promises `--status investment-ledger` lists every account with a
    ledger row. A mismatch is repairable (`accounts set --currency`), and after
    the repair the ledger still leaves nothing to compare, so the row names the
    condition that outlasts the fix.
    """
    _install_balance_drift_sources(model_db, currency="USD")
    model_db.execute(
        """
        INSERT INTO app.balance_assertions (account_id, assertion_date, balance)
        VALUES ('checking', '2025-12-31', 17125.00)
        """
    )
    model_db.execute(
        """
        INSERT INTO core.fct_balances_daily VALUES
            ('checking', '2025-12-31', 17125.00, TRUE, 2125.00, 'EUR')
        """
    )
    model_db.execute("INSERT INTO core.fct_investment_transactions VALUES ('checking')")

    _install_report(model_db, "balance_drift")

    row = model_db.execute(
        "SELECT computed_balance, drift, status FROM reports.balance_drift"
    ).fetchone()
    assert row == (None, None, "investment-ledger")


def test_balance_drift_uses_profile_calendar_at_utc_month_boundary(
    model_db: Database,
) -> None:
    from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

    ProfileSettingsRepo(model_db).set_reporting_timezone(
        "America/New_York", actor="test"
    )
    _install_balance_drift_sources(model_db)
    model_db.execute(
        "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) VALUES ('checking', '2026-02-28', 100)"
    )
    model_db.execute(
        "INSERT INTO core.fct_balances_daily VALUES ('checking', '2026-02-28', 100, TRUE, 0, 'USD')"
    )
    body = rendered_model_sql(_REPORT_MODELS / "balance_drift.sql")
    body = body.replace("CURRENT_TIMESTAMP", "TIMESTAMPTZ '2026-03-01 00:30:00+00'")
    row = model_db.execute(
        f"SELECT assertion_date, days_since_assertion FROM ({body})"  # noqa: S608  # rendered shipped model SQL, no user input
    ).fetchone()
    assert row == (date(2026, 2, 28), 0)
    assert model_db.execute("SELECT current_setting('TimeZone')").fetchone() == ("UTC",)
