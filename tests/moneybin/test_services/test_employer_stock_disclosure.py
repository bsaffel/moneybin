"""``holdings()`` names securities the broker's snapshot suggests are misstated."""

from __future__ import annotations

import re

import pytest

from moneybin.database import SQLMESH_ROOT, Database
from moneybin.services.investment_service import InvestmentService
from tests.moneybin.db_helpers import create_core_dim_stub_views

BROKER = "acct_broker"
MANUAL = "acct_manual"
SEC = "sec_acme"


@pytest.fixture
def seeded(db: Database) -> Database:
    create_core_dim_stub_views(db)
    db.execute(
        """
        CREATE OR REPLACE VIEW core.dim_securities AS
        SELECT * FROM (VALUES
            ('sec_acme', 'Acme Corp', 'equity', 'ACME', NULL, FALSE),
            ('sec_sweep', 'Sweep Fund', 'cash', 'SWP', NULL, TRUE),
            ('sec_mmf', 'Money Market', 'mutual_fund', 'MMF', NULL, TRUE)
        ) AS t(security_id, name, security_type, ticker, exchange,
               is_cash_equivalent)
        """
    )
    return db


def _broker(db: Database, *rows: tuple[str, str, str, str]) -> None:
    """Rows of (account_id, security_id, quantity, vested quantity or NULL)."""
    values = ", ".join(
        f"('{a}', '{s}', {q}::DECIMAL(28,10), {v}::DECIMAL(28,10))"
        for a, s, q, v in rows
    )
    db.execute(
        f"""
        CREATE OR REPLACE VIEW core.dim_holdings_broker_positions AS
        SELECT * FROM (VALUES {values}) AS t(account_id, security_id,
            provider_reported_quantity, vested_quantity)
        """  # noqa: S608  # literal test rows
    )


def _held(db: Database, *rows: tuple[str, str]) -> None:
    values = " UNION ALL ".join(
        f"SELECT '{a}' AS account_id, '{s}' AS security_id" for a, s in rows
    )
    db.execute(
        f"""
        CREATE OR REPLACE VIEW core.dim_holdings AS
        SELECT account_id, security_id, 10::DECIMAL(28,10) AS quantity,
               100::DECIMAL(18,2) AS cost_basis, 10::DECIMAL(28,10) AS average_cost,
               'USD' AS currency_code, 200::DECIMAL(18,2) AS market_value,
               100::DECIMAL(18,2) AS unrealized_gain, DATE '2026-07-15' AS price_date,
               'plaid' AS price_source, 0 AS days_since_observed,
               'valued' AS valuation_status, 'reconciled' AS reconciliation_status
        FROM ({values})
        """  # noqa: S608  # literal test rows
    )


def _lot(db: Database, *, is_open: bool) -> None:
    db.execute(
        """
        INSERT INTO core.fct_investment_lots
            (lot_id, account_id, security_id, acquisition_date, acquisition_type,
             original_quantity, remaining_quantity, cost_basis_total,
             cost_basis_remaining, cost_basis_method, reconciliation_status,
             currency_code, is_open, basis_incomplete)
        VALUES ('lot_1', ?, ?, DATE '2025-01-01', 'buy', 10, 0, 100, 0, 'fifo',
                'reconciled', 'USD', ?, FALSE)
        """,
        [BROKER, SEC, is_open],
    )


def _warnings(db: Database) -> list[str]:
    return InvestmentService(db).holdings().warnings


@pytest.mark.unit
def test_zero_shares_names_the_security_cause_and_manual_path(
    seeded: Database,
) -> None:
    _broker(seeded, (BROKER, SEC, "0", "NULL"))
    (warning,) = _warnings(seeded)
    assert "ACME with 0 shares" in warning
    assert "RSUs, ESPP, options" in warning
    assert "separate manual account" in warning
    assert "docs/guides/investments.md#employer-stock" in warning


@pytest.mark.unit
def test_unvested_shares_name_the_security_cause_and_manual_path(
    seeded: Database,
) -> None:
    _broker(seeded, (BROKER, SEC, "10", "4"))
    _held(seeded, (BROKER, SEC))
    (warning,) = _warnings(seeded)
    assert "ACME" in warning
    assert "not vested" in warning
    assert "separate manual account" in warning


@pytest.mark.unit
@pytest.mark.parametrize("vested", ["NULL", "10"])
def test_ordinary_and_fully_vested_positions_are_silent(
    seeded: Database, vested: str
) -> None:
    _broker(seeded, (BROKER, SEC, "10", vested))
    _held(seeded, (BROKER, SEC))
    assert _warnings(seeded) == []


@pytest.mark.unit
def test_idle_cash_sweeps_are_silent(seeded: Database) -> None:
    _broker(seeded, (BROKER, "sec_sweep", "0", "NULL"), (BROKER, "sec_mmf", "0", "0"))
    assert _warnings(seeded) == []


@pytest.mark.unit
def test_a_zero_the_ledger_already_explains_is_silent(seeded: Database) -> None:
    """MoneyBin saw these shares bought and sold, so the zero hides nothing."""
    _broker(seeded, (BROKER, SEC, "0", "NULL"))
    _lot(seeded, is_open=False)
    assert _warnings(seeded) == []


@pytest.mark.unit
@pytest.mark.parametrize(("quantity", "vested"), [("0", "NULL"), ("10", "4")])
def test_recording_the_shares_by_hand_settles_the_warning(
    seeded: Database, quantity: str, vested: str
) -> None:
    _broker(seeded, (BROKER, SEC, quantity, vested))
    _held(seeded, (MANUAL, SEC))
    assert _warnings(seeded) == []


@pytest.mark.unit
def test_unvested_warning_stays_while_the_synced_row_is_still_counted(
    seeded: Database,
) -> None:
    """Both rows on the list double-count, so recording by hand is not enough."""
    _broker(seeded, (BROKER, SEC, "10", "4"))
    _held(seeded, (BROKER, SEC), (MANUAL, SEC))
    assert len(_warnings(seeded)) == 1


@pytest.mark.unit
def test_a_holding_at_another_synced_broker_does_not_settle_the_warning(
    seeded: Database,
) -> None:
    _broker(seeded, (BROKER, SEC, "0", "NULL"), ("acct_other", SEC, "10", "NULL"))
    _held(seeded, ("acct_other", SEC))
    assert len(_warnings(seeded)) == 1


# ---------------------------------------------------------------------------
# core.dim_holdings_broker_positions
# ---------------------------------------------------------------------------


def _install_model(db: Database, rows: str) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(
        """
        CREATE TABLE prep.stg_plaid__investment_holdings_snapshots AS
        SELECT * FROM (VALUES
            ('item', 'old', FALSE), ('item', 'new', TRUE), ('item_2', 'two', TRUE)
        ) AS t(source_origin, source_file, is_newest)
        """
    )
    db.execute(
        f"""
        CREATE TABLE prep.stg_plaid__investment_holdings AS
        SELECT 'acct' AS account_id, security_id, currency_code,
               quantity::DECIMAL(28,10) AS quantity,
               value::DECIMAL(18,2) AS institution_value,
               vested_quantity::DECIMAL(28,10) AS vested_quantity,
               vested_value::DECIMAL(18,2) AS vested_value,
               source_origin, source_file, TIMESTAMPTZ '2026-01-01 00:00:00+00' AS extracted_at
        FROM (VALUES {rows}) AS t(security_id, currency_code, quantity, value,
            vested_quantity, vested_value, source_origin, source_file)
        """  # noqa: S608  # literal test rows
    )
    raw = (
        SQLMESH_ROOT / "models" / "core" / "dim_holdings_broker_positions.sql"
    ).read_text()
    body = re.sub(r"^.*?MODEL\s*\(.*?\);\s*", "", raw, count=1, flags=re.DOTALL)
    db.execute(f"CREATE OR REPLACE VIEW core.dim_holdings_broker_positions AS {body}")


def _positions(db: Database) -> list[tuple[object, ...]]:
    return [
        tuple(None if v is None else str(v) for v in row)
        for row in db.execute(
            """
            SELECT security_id, currency_code,
                   provider_reported_quantity::INT, provider_reported_value::INT,
                   vested_quantity::INT, vested_value::INT
            FROM core.dim_holdings_broker_positions ORDER BY security_id
            """
        ).fetchall()
    ]


@pytest.mark.unit
def test_model_reads_only_the_newest_snapshot_and_keeps_zero_rows(
    db: Database,
) -> None:
    _install_model(
        db,
        "('a', 'USD', 9, 90, NULL, NULL, 'item', 'old'), "
        "('a', 'USD', 0, 0, NULL, NULL, 'item', 'new'), "
        "(NULL, 'USD', 5, 50, NULL, NULL, 'item', 'new')",
    )
    assert _positions(db) == [("a", "USD", "0", "0", None, None)]


@pytest.mark.unit
def test_model_counts_a_row_silent_on_vesting_as_vested(db: Database) -> None:
    _install_model(
        db,
        "('a', 'USD', 10, 100, 4, 40, 'item', 'new'), "
        "('a', 'USD', 5, 50, NULL, NULL, 'item_2', 'two')",
    )
    assert _positions(db) == [("a", "USD", "15", "150", "9", "90")]


@pytest.mark.unit
def test_model_publishes_no_total_a_missing_figure_or_unit_would_falsify(
    db: Database,
) -> None:
    _install_model(
        db,
        "('a', 'USD', 0, 0, NULL, NULL, 'item', 'new'), "
        "('a', 'USD', NULL, 50, NULL, NULL, 'item_2', 'two'), "
        "('b', 'USD', 1, 10, NULL, NULL, 'item', 'new'), "
        "('b', 'EUR', 1, 10, NULL, NULL, 'item_2', 'two')",
    )
    assert _positions(db) == [
        ("a", "USD", None, "50", None, None),
        ("b", None, "2", None, None, None),
    ]
