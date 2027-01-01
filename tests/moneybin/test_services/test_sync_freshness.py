"""Source receipts participate in refresh freshness even without batch rows."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from moneybin.database import Database
from moneybin.services.transform_service import TransformService
from tests.moneybin.db_helpers import (
    create_core_tables,
    record_model_execution,
    record_sqlmesh_apply,
)
from tests.moneybin.test_extractors.test_simplefin_extractor import load, source


def test_zero_batch_receipt_makes_existing_transform_pending(
    db: Database, declare_only_models: Callable[..., None]
) -> None:
    db.execute("SET TimeZone = 'UTC'")
    create_core_tables(db)
    declare_only_models("core.dim_accounts")
    record_sqlmesh_apply(db, datetime(2020, 1, 1))
    assert TransformService(db).freshness().pending is False
    data = source()
    data.batches = []
    load(db, data, status="failed")
    assert db.execute("SELECT count(*) FROM raw.simplefin_accounts").fetchone() == (0,)
    assert TransformService(db).freshness().pending is True
    record_sqlmesh_apply(
        db, datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=1)
    )
    assert TransformService(db).freshness().pending is False
    load(db, data, status="failed")
    assert TransformService(db).freshness().pending is False


def test_new_rates_wait_only_for_the_models_that_read_them(
    db: Database, declare_only_models: Callable[..., None]
) -> None:
    rate_reader = "core.fct_exchange_rates_daily"
    db.execute("SET TimeZone = 'UTC'")
    create_core_tables(db)
    db.execute("CREATE TABLE core.fct_exchange_rates_daily (rate DECIMAL(18, 8))")
    declare_only_models("core.dim_accounts", rate_reader)
    applied = datetime(2026, 1, 9, 12, tzinfo=UTC)
    record_sqlmesh_apply(db, applied)
    record_model_execution(db, rate_reader, applied)
    db.execute(
        """
        INSERT INTO raw.exchange_rates
            (from_currency, to_currency, rate_date, rate, source_type, loaded_at)
        VALUES ('EUR', 'USD', '2026-01-09', 1.25, 'frankfurter', ?)
        """,
        [applied + timedelta(minutes=1)],
    )
    assert TransformService(db).freshness().pending is True
    record_model_execution(db, rate_reader, applied + timedelta(minutes=2))
    assert TransformService(db).freshness().pending is False

    db.execute(
        """
        INSERT INTO raw.ofx_accounts
            (source_account_key, account_type, source_file, extracted_at, loaded_at,
             source_type, source_origin)
        VALUES ('a', 'CHECKING', 'a.ofx', ?, ?, 'ofx', 'bank_a')
        """,
        [applied, applied + timedelta(minutes=1)],
    )
    assert TransformService(db).freshness().pending is True
