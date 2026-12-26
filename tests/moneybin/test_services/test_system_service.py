"""Tests for SystemService — data inventory and review queue counts."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime

import pytest

from moneybin.database import Database
from moneybin.services.system_service import SystemService, SystemStatus
from tests.moneybin.db_helpers import (
    create_core_tables_raw,
    derive_is_categorizable,
    record_sqlmesh_apply,
)

_INSERT_TRANSACTIONS = """
    INSERT INTO core.fct_transactions (
        transaction_id, account_id, transaction_date, amount,
        amount_absolute, transaction_direction, description,
        transaction_type, is_pending, is_transfer, currency_code, source_type,
        source_extracted_at, loaded_at,
        transaction_year, transaction_month, transaction_day,
        transaction_day_of_week, transaction_year_month, transaction_year_quarter
    ) VALUES
    ('T1', 'ACC001', '2026-03-01', -50.00, 50.00, 'expense', 'Coffee Shop',
     'DEBIT', false, false, 'USD', 'ofx', '2026-03-01', CURRENT_TIMESTAMP,
     2026, 3, 1, 0, '2026-03', '2026-Q1'),
    ('T2', 'ACC001', '2026-04-15', 5000.00, 5000.00, 'income', 'Employer',
     'CREDIT', false, false, 'USD', 'ofx', '2026-04-15', CURRENT_TIMESTAMP,
     2026, 4, 15, 1, '2026-04', '2026-Q2')
"""  # test input, not executing SQL


@pytest.fixture()
def system_db(db: Database) -> Database:
    """Database with core + raw tables for SystemService tests."""
    conn = db.conn
    create_core_tables_raw(conn)

    conn.execute("""
        INSERT INTO core.dim_accounts (
            account_id, routing_number, account_type, institution_name,
            institution_slug, institution_fid, source_type, source_file,
            extracted_at, loaded_at, updated_at, account_name,
            currency_code, archived, include_in_net_worth
        ) VALUES
        ('ACC001', '111000025', 'CHECKING', 'Test Bank', 'test_bank', '1234', 'ofx',
         'test.qfx', '2025-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
         'Test Bank CHECKING ...0001', 'USD', FALSE, TRUE),
        ('ACC002', '222000050', 'SAVINGS', 'Other Bank', 'other_bank', '5678', 'ofx',
         'other.qfx', '2025-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
         'Other Bank SAVINGS ...0002', 'USD', FALSE, TRUE)
    """)  # test input, not executing SQL

    conn.execute(_INSERT_TRANSACTIONS)
    # categorize_pending counts is_categorizable rows with no category.
    derive_is_categorizable(db)

    return db


@pytest.mark.unit
def test_status_returns_system_status_type(system_db: Database) -> None:
    """status() returns a SystemStatus dataclass."""
    svc = SystemService(db=system_db)
    result = svc.status()
    assert isinstance(result, SystemStatus)


@pytest.mark.unit
def test_status_has_required_fields(system_db: Database) -> None:
    """SystemStatus has all required fields."""
    svc = SystemService(db=system_db)
    result = svc.status()
    assert hasattr(result, "accounts_count")
    assert hasattr(result, "transactions_count")
    assert hasattr(result, "transactions_date_range")
    assert hasattr(result, "last_import_at")
    assert hasattr(result, "review")
    assert hasattr(result, "categorize_pending")
    assert hasattr(result, "transforms_pending")
    assert hasattr(result, "transforms_last_apply_at")


@pytest.mark.unit
def test_status_counts_accounts(system_db: Database) -> None:
    """accounts_count reflects the number of rows in dim_accounts."""
    svc = SystemService(db=system_db)
    result = svc.status()
    assert result.accounts_count == 2


@pytest.mark.unit
def test_status_counts_transactions(system_db: Database) -> None:
    """transactions_count reflects the number of rows in fct_transactions."""
    svc = SystemService(db=system_db)
    result = svc.status()
    assert result.transactions_count == 2


@pytest.mark.unit
def test_status_date_range(system_db: Database) -> None:
    """transactions_date_range reflects the actual min/max transaction dates."""
    svc = SystemService(db=system_db)
    result = svc.status()
    min_date, max_date = result.transactions_date_range
    assert min_date == date(2026, 3, 1)
    assert max_date == date(2026, 4, 15)


@pytest.mark.unit
def test_status_date_range_empty_db(db: Database) -> None:
    """transactions_date_range is (None, None) when no transactions exist."""
    create_core_tables_raw(db.conn)
    svc = SystemService(db=db)
    result = svc.status()
    assert result.accounts_count == 0
    assert result.transactions_count == 0
    assert result.transactions_date_range == (None, None)
    assert result.last_import_at is None


@pytest.mark.unit
def test_status_last_import_at_none_when_table_missing(system_db: Database) -> None:
    """last_import_at is None when import_log table doesn't exist or is empty."""
    svc = SystemService(db=system_db)
    result = svc.status()
    # import_log table exists (created by create_core_tables_raw) but is empty
    assert result.last_import_at is None


@pytest.mark.unit
def test_status_last_import_at_populated(system_db: Database) -> None:
    """last_import_at returns the most recent completed_at from import_log."""
    system_db.conn.execute("""
        INSERT INTO app.import_log (
            import_id, source_file, source_type, source_origin, account_names,
            status, started_at, completed_at
        ) VALUES
        ('id1', 'a.csv', 'csv', 'test', '[]', 'complete',
         '2026-04-01', '2026-04-01 12:00:00'),
        ('id2', 'b.csv', 'csv', 'test', '[]', 'complete',
         '2026-04-10', '2026-04-10 09:00:00')
    """)  # test input, not executing SQL
    svc = SystemService(db=system_db)
    result = svc.status()
    assert result.last_import_at == date(2026, 4, 10)


@pytest.mark.unit
def test_status_queue_counts_integer_types(system_db: Database) -> None:
    """matches, account_links, merchant_links, security_links, and categorize pending counts are integers."""
    svc = SystemService(db=system_db)
    result = svc.status()
    assert isinstance(result.review.counts["matches"], int)
    assert isinstance(result.review.counts["account_links"], int)
    assert isinstance(result.review.counts["merchant_links"], int)
    assert isinstance(result.review.counts["security_links"], int)
    assert isinstance(result.categorize_pending, int)
    # matches_pending is 0 because match_decisions table is empty
    assert result.review.counts["matches"] == 0
    # account_links_pending is 0 because account_link_decisions is empty —
    # the count is surfaced (no longer computed-then-dropped), not stuck at 0.
    assert result.review.counts["account_links"] == 0
    # merchant_links_pending is 0 because merchant_link_decisions is empty —
    # surfaced end-to-end (dataclass + MCP payload), not computed-then-dropped.
    assert result.review.counts["merchant_links"] == 0
    # security_links_pending is 0 because security_link_decisions is empty —
    # surfaced end-to-end (dataclass + MCP payload), Task 12.
    assert result.review.counts["security_links"] == 0
    # categorize_pending reflects the 2 uncategorized transactions in the fixture
    assert result.categorize_pending == 2


def _seed_import_log(db: Database, completed_at: datetime) -> None:
    """Insert one complete import row at the given timestamp."""
    db.conn.execute(
        """
        INSERT INTO app.import_log (
            import_id, source_file, source_type, source_origin, account_names,
            status, started_at, completed_at
        ) VALUES (?, 'test.qfx', 'ofx', 'test', '[]', 'complete', ?, ?)
        """,
        ["import-1", completed_at, completed_at],
    )


def _seed_raw_ofx_account(db: Database, extracted_at: datetime, import_id: str) -> None:
    """Insert one raw.ofx_accounts row landing at the given time.

    ``extracted_at`` is supplied only because it is part of the primary key;
    ``loaded_at`` is the column freshness reads.
    """
    db.conn.execute(
        """
        INSERT INTO raw.ofx_accounts
        (source_account_key, source_file, extracted_at, loaded_at, import_id)
        VALUES ('ACC001', 'test.qfx', ?, ?, ?)
        """,
        [extracted_at, extracted_at, import_id],
    )


def _insert_dim_account(
    db: Database, dim_extracted_at: datetime, dim_updated_at: datetime
) -> None:
    """Insert one dim_accounts row with the given extracted_at and updated_at."""
    db.conn.execute(
        """
        INSERT INTO core.dim_accounts (
            account_id, routing_number, account_type, institution_name,
            institution_slug, institution_fid, source_type, source_file,
            extracted_at, loaded_at, updated_at, account_name,
            currency_code, archived, include_in_net_worth
        ) VALUES
        ('ACC001', '111000025', 'CHECKING', 'Test Bank', 'test_bank', '1234', 'ofx',
         'test.qfx', ?, CURRENT_TIMESTAMP, ?,
         'Test Bank CHECKING ...0001', 'USD', FALSE, TRUE)
        """,
        [dim_extracted_at, dim_updated_at],
    )


@pytest.mark.unit
def test_status_transforms_pending_when_raw_landed_after_the_apply(
    db: Database, declare_only_models: Callable[..., None]
) -> None:
    """transforms_pending is True when a raw account row postdates the apply."""
    declare_only_models("core.dim_accounts")
    db.execute("SET TimeZone = 'UTC'")
    create_core_tables_raw(db.conn)
    dim_updated = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    _insert_dim_account(db, datetime(2025, 1, 1), dim_updated)
    record_sqlmesh_apply(db, dim_updated)
    _seed_raw_ofx_account(db, datetime(2026, 5, 13, 18, 24, tzinfo=UTC), "import-1")
    _seed_import_log(db, datetime(2026, 5, 13, 18, 24, tzinfo=UTC))

    status = SystemService(db=db).status()
    assert status.transforms_pending is True
    assert status.transforms_last_apply_at == dim_updated


@pytest.mark.unit
def test_status_transforms_not_pending_after_apply(
    db: Database, declare_only_models: Callable[..., None]
) -> None:
    """transforms_pending is False when the apply followed every raw row."""
    declare_only_models("core.dim_accounts")
    db.execute("SET TimeZone = 'UTC'")
    create_core_tables_raw(db.conn)
    dim_updated = datetime(2026, 5, 13, 19, 0, tzinfo=UTC)
    landed = datetime(2026, 5, 13, 18, 24, tzinfo=UTC)
    _insert_dim_account(db, landed, dim_updated)
    record_sqlmesh_apply(db, dim_updated)
    _seed_raw_ofx_account(db, landed, "import-1")
    _seed_import_log(db, datetime(2026, 5, 13, 18, 30, tzinfo=UTC))

    status = SystemService(db=db).status()
    assert status.transforms_pending is False
    assert status.transforms_last_apply_at == dim_updated


@pytest.mark.unit
def test_status_transforms_pending_false_with_no_imports(
    db: Database, declare_only_models: Callable[..., None]
) -> None:
    """transforms_pending is False on a fresh DB with no imports."""
    declare_only_models()
    # No core.dim_accounts and no imports → freshness returns pending=False.
    status = SystemService(db=db).status()
    assert status.transforms_pending is False
    assert status.transforms_last_apply_at is None


@pytest.mark.unit
def test_system_inventory_includes_rejected_categorization_attempts(
    system_db: Database,
) -> None:
    from moneybin.repositories.categorization_decisions_repo import (
        CategorizationDecisionsRepo,
    )
    from moneybin.services.categorization import CategorizationService

    repo = CategorizationDecisionsRepo(system_db)
    for transaction_id in ("T1", "T2"):
        attempt = repo.ensure_pending(transaction_id, actor="test")
        repo.update_status(
            attempt["decision_id"],
            status="rejected",
            category_id=None,
            merchant_id=None,
            decided_by="user",
            actor="test",
        )
    categorization = CategorizationService(system_db)
    assert categorization.queries.count_pending_review() == 0
    assert categorization.queries.count_uncategorized() == 2
    assert SystemService(system_db).status().categorize_pending == 2
