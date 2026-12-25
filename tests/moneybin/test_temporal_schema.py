"""UTC contracts at ingestion, provider and transformed-model boundaries."""

import time
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

from moneybin.connectors.sync_models import SyncMetadata
from moneybin.database import Database
from moneybin.services.transform_service import TransformService
from tests.moneybin.db_helpers import link_raw_accounts


@pytest.fixture(params=["UTC", "America/New_York", "Asia/Tokyo"])
def host_zone(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TZ", request.param)
    time.tzset()
    yield request.param
    monkeypatch.undo()
    time.tzset()


def test_all_owned_instant_columns_are_aware(db: Database) -> None:
    result = TransformService(db).apply()
    assert result.applied, result.error
    naive = db.execute(
        "SELECT schema_name, table_name, column_name, data_type "
        "FROM duckdb_columns() WHERE database_name = current_database() "
        "AND schema_name IN ('raw', 'app', 'prep', 'core', 'reports', 'meta') "
        "AND (data_type = 'TIMESTAMP' OR data_type LIKE '%TIMESTAMP)%' "
        "OR data_type LIKE '%TIMESTAMP,%')"
    ).fetchall()
    assert naive == []
    assert db.execute(
        "SELECT data_type FROM duckdb_columns() WHERE schema_name = 'raw' "
        "AND table_name = 'manual_transactions' AND column_name = 'transaction_date'"
    ).fetchone() == ("DATE",)


@pytest.mark.parametrize("mode", ["insert", "replace", "upsert", "ignore"])
@pytest.mark.parametrize("value", [datetime(2025, 11, 2, 1, 30), "2025-11-02T01:30:00"])
def test_bulk_ingestion_rejects_unknown_naive_instants(
    db: Database, mode: Any, value: Any
) -> None:
    db.execute(
        "CREATE TABLE raw.utc_probe (id INTEGER PRIMARY KEY, event_at TIMESTAMPTZ)"
    )
    with pytest.raises(ValueError, match="offset|aware|timezone"):
        db.ingest_dataframe(
            "raw.utc_probe",
            pl.DataFrame({"id": [1], "event_at": [value]}),
            on_conflict=mode,
        )
    assert db.execute("SELECT count(*) FROM raw.utc_probe").fetchone() == (0,)


def test_bulk_ingestion_preserves_epoch_defaults_and_dates(
    db: Database, host_zone: str
) -> None:
    db.execute(
        "CREATE TABLE raw.utc_probe (id INTEGER, event_at TIMESTAMPTZ, "
        "business_date DATE, loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP)"
    )
    instant = datetime(
        2025, 11, 2, 1, 30, 0, 123456, tzinfo=timezone(timedelta(hours=-4))
    )
    before = datetime.now(UTC)
    db.ingest_dataframe(
        "raw.utc_probe",
        pl.DataFrame({
            "id": [1],
            "event_at": [instant],
            "business_date": [date(2025, 11, 2)],
        }),
    )
    row = db.execute(
        "SELECT event_at, epoch_us(event_at), business_date, loaded_at FROM raw.utc_probe"
    ).fetchone()
    assert row is not None
    assert row[0] == datetime(2025, 11, 2, 5, 30, 0, 123456, tzinfo=UTC)
    assert row[1] == 1762061400123456
    assert row[2] == date(2025, 11, 2)
    assert before <= row[3] <= datetime.now(UTC)


def test_sync_metadata_rejects_naive_instant() -> None:
    with pytest.raises(ValidationError):
        SyncMetadata(
            job_id="synthetic-job", synced_at=datetime(2025, 1, 1), institutions=[]
        )


def test_sync_metadata_normalizes_typed_offset() -> None:
    metadata = SyncMetadata.model_validate({
        "job_id": "synthetic-job",
        "institutions": [],
        "synced_at": "2025-11-02T01:30:00.123456-04:00",
    })
    assert metadata.synced_at == datetime(2025, 11, 2, 5, 30, 0, 123456, tzinfo=UTC)
    assert metadata.synced_at.tzinfo is UTC


def test_freshness_epoch_milliseconds_remain_absolute(
    db: Database, host_zone: str
) -> None:
    from sqlmesh.core.dialect import parse

    source = Path("src/moneybin/sqlmesh/models/meta/model_freshness.sql").read_text()
    query = parse(source, default_dialect="duckdb")[-1]
    assert query is not None
    db.execute("CREATE SCHEMA IF NOT EXISTS sqlmesh")
    db.execute(
        "CREATE TABLE sqlmesh._snapshots "
        "(name VARCHAR, version VARCHAR, updated_ts BIGINT, kind_name VARCHAR)"
    )
    db.execute(
        "CREATE TABLE sqlmesh._intervals "
        "(name VARCHAR, version VARCHAR, created_ts BIGINT, last_altered_ts BIGINT, "
        "is_dev BOOLEAN, "
        "is_removed BOOLEAN, is_pending_restatement BOOLEAN)"
    )
    db.execute(
        "INSERT INTO sqlmesh._snapshots VALUES ('core.example', 'v1', 1762061400123, 'FULL')"
    )
    db.execute(
        "INSERT INTO sqlmesh._intervals VALUES ('core.example', 'v1', 1762147800456, 1762061400456, false, false, false)"
    )
    row = db.execute(query.sql(dialect="duckdb")).fetchone()
    assert row is not None
    assert row[1] == datetime(2025, 11, 2, 5, 30, 0, 123000, tzinfo=UTC)
    assert row[2] == row[1]
    assert row[3] == datetime(2025, 11, 2, 5, 30, 0, 456000, tzinfo=UTC)


def test_bulk_ingestion_cannot_bypass_instant_contract_with_identifier_case(
    db: Database,
) -> None:
    db.execute("CREATE TABLE raw.utc_probe (id INTEGER, event_at TIMESTAMPTZ)")
    with pytest.raises(ValueError, match="offset"):
        db.ingest_dataframe(
            "RAW.UTC_PROBE",
            pl.DataFrame({"id": [1], "EVENT_AT": ["2025-11-02T01:30:00"]}),
        )
    assert db.execute("SELECT count(*) FROM raw.utc_probe").fetchone() == (0,)


@pytest.mark.parametrize("mode", ["insert", "replace", "upsert", "ignore"])
def test_bulk_ingestion_normalizes_offset_strings_and_preserves_nulls(
    db: Database,
    mode: Any,
) -> None:
    db.execute(
        "CREATE TABLE raw.utc_probe (id INTEGER PRIMARY KEY, event_at TIMESTAMPTZ)"
    )
    db.ingest_dataframe(
        "raw.utc_probe",
        pl.DataFrame({
            "id": [1, 2],
            "event_at": ["2025-11-02T01:30:00.123456-04:00", None],
        }),
        on_conflict=mode,
    )
    assert db.execute("SELECT event_at FROM raw.utc_probe ORDER BY id").fetchall() == [
        (datetime(2025, 11, 2, 5, 30, 0, 123456, tzinfo=UTC),),
        (None,),
    ]
    assert db.execute(
        "SELECT typeof(event_at) FROM raw.utc_probe LIMIT 1"
    ).fetchone() == ("TIMESTAMP WITH TIME ZONE",)


@pytest.mark.parametrize(
    ("model", "date_columns"),
    [
        ("stg_ofx__transactions", ["posted_date"]),
        (
            "stg_ofx__balances",
            ["statement_start_date", "statement_end_date", "ledger_balance_date"],
        ),
    ],
)
def test_ofx_business_dates_preserve_source_date_in_non_utc_session(
    db: Database, host_zone: str, model: str, date_columns: list[str]
) -> None:
    from sqlmesh.core.dialect import parse

    instant = datetime(2025, 1, 2, tzinfo=UTC)
    db.execute(
        "INSERT INTO raw.ofx_transactions "
        "(source_transaction_id, source_account_key, source_origin, source_file, date_posted, date_posted_source_date, amount) "
        "VALUES ('synthetic-date', 'synthetic-account', 'synthetic-bank', 'synthetic.ofx', ?, ?, -12.34)",
        [instant, date(2025, 1, 2)],
    )
    db.execute(
        "INSERT INTO raw.ofx_balances "
        "(source_account_key, source_origin, source_file, statement_start_date, statement_end_date, ledger_balance_date, "
        "statement_start_source_date, statement_end_source_date, ledger_balance_source_date) "
        "VALUES ('synthetic-account', 'synthetic-bank', 'synthetic.ofx', ?, ?, ?, ?, ?, ?)",
        [
            instant,
            instant,
            instant,
            date(2025, 1, 2),
            date(2025, 1, 2),
            date(2025, 1, 2),
        ],
    )
    link_raw_accounts(db)
    db.execute("SET TimeZone = 'America/Los_Angeles'")
    source = Path(f"src/moneybin/sqlmesh/models/prep/{model}.sql").read_text()
    query = parse(source, default_dialect="duckdb")[-1]
    assert query is not None
    result = db.execute(query.sql(dialect="duckdb"))
    values = result.fetchone()
    assert values is not None
    row = dict(zip([column[0] for column in result.description], values, strict=True))
    assert {name: row[name] for name in date_columns} == {
        name: date(2025, 1, 2) for name in date_columns
    }


@pytest.mark.parametrize(
    ("source_time", "instant"),
    [
        ("20250102003000[+5.5]", datetime(2025, 1, 1, 19, tzinfo=UTC)),
        ("20250102233000[-5:EST]", datetime(2025, 1, 3, 4, 30, tzinfo=UTC)),
    ],
)
def test_ofx_source_dates_reach_raw_prep_and_import_summary(
    db: Database, tmp_path: Path, host_zone: str, source_time: str, instant: datetime
) -> None:
    from sqlmesh.core.dialect import parse

    from moneybin.services.import_service import ImportService
    from tests.import_helpers import import_answering_gate

    source = Path("tests/fixtures/sample_statement.qfx").read_bytes()
    for original in (
        b"20250101120000",
        b"20250131120000",
        b"20250102120000",
        b"20250115120000",
        b"20250120120000",
    ):
        source = source.replace(original, source_time.encode())
    path = tmp_path / "source-calendar.ofx"
    path.write_bytes(source)
    db.execute("SET TimeZone = 'America/Los_Angeles'")
    imported = import_answering_gate(ImportService(db), path, refresh=False)
    assert imported.date_range == "2025-01-02 to 2025-01-02"
    # Instant assertions are independent of the business-date companion contract.
    assert db.execute(
        "SELECT date_posted FROM raw.ofx_transactions LIMIT 1"
    ).fetchone() == (instant,)
    assert db.execute(
        "SELECT statement_start_date, statement_end_date, ledger_balance_date FROM raw.ofx_balances"
    ).fetchone() == (instant, instant, instant)
    for model, columns in (
        ("stg_ofx__transactions", ["posted_date"]),
        (
            "stg_ofx__balances",
            ["statement_start_date", "statement_end_date", "ledger_balance_date"],
        ),
    ):
        query = parse(
            Path(f"src/moneybin/sqlmesh/models/prep/{model}.sql").read_text(),
            default_dialect="duckdb",
        )[-1]
        assert query is not None
        result = db.execute(query.sql(dialect="duckdb"))
        names = [column[0] for column in result.description]
        for values in result.fetchall():
            row = dict(zip(names, values, strict=True))
            assert [row[column] for column in columns] == [date(2025, 1, 2)] * len(
                columns
            )
    stat = next(
        s for s in ImportService(db).raw_data_summary() if s.table == "ofx_transactions"
    )
    assert (stat.date_min, stat.date_max) == (date(2025, 1, 2), date(2025, 1, 2))
