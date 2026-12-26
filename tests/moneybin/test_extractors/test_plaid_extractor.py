"""Unit tests for PlaidExtractor."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from moneybin.connectors.sync_models import PlaidSyncDataResponse
from moneybin.database import Database, sqlmesh_context
from moneybin.extractors.plaid import PlaidExtractor
from tests.moneybin.db_helpers import link_raw_accounts

FIXTURE = Path(__file__).parent / "fixtures" / "plaid_sync_response.yaml"


@pytest.fixture(params=["UTC", "America/New_York", "Asia/Tokyo"])
def host_zone(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TZ", request.param)
    time.tzset()
    yield request.param
    monkeypatch.undo()
    time.tzset()


@pytest.fixture
def sync_data() -> PlaidSyncDataResponse:
    with FIXTURE.open() as f:
        payload = yaml.safe_load(f)
    return PlaidSyncDataResponse.model_validate(payload)


def test_loader_writes_accounts(db: Database, sync_data: PlaidSyncDataResponse) -> None:
    loader = PlaidExtractor(db)
    result = loader.load(sync_data, job_id=sync_data.metadata.job_id)
    assert result.accounts_loaded == 2

    rows = db.execute(
        """
        SELECT source_account_key, institution_name, mask, source_file, source_type, source_origin
        FROM raw.plaid_accounts ORDER BY source_account_key
        """
    ).fetchall()
    assert len(rows) == 2
    assert rows[0] == (
        "acc_chase_check",
        "Chase",
        "1234",
        "sync_550e8400-e29b-41d4-a716-446655440000",
        "plaid",
        "item_chase_abc",
    )


def test_reloading_unchanged_accounts_and_balances_counts_no_changes(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A later job re-sending the same accounts and balances changes nothing."""
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id="job-1")
    payload = sync_data.model_copy(deep=True)
    payload.accounts[0].name = "Everyday Checking"

    result = loader.load(payload, job_id="job-2")

    assert result.accounts_loaded == 1  # only the renamed account
    assert result.balances_loaded == 0


def test_loader_writes_persistent_account_id_and_name(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Both columns must reach raw, or the wire model's copy dies at the loader.

    ``_ACCOUNTS_SCHEMA`` selects which keys of ``PlaidSyncAccount.model_dump()``
    become columns, so declaring the fields on the model is only half the path
    — an unlisted key is dropped again here, just as silently. ``raw`` is where
    a later backfill would have to read them from, and nothing upstream retains
    a copy once the pull is acked.
    """
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)

    rows = db.execute(
        """
        SELECT source_account_key, persistent_account_id, name, official_name
        FROM raw.plaid_accounts ORDER BY source_account_key
        """
    ).fetchall()
    assert rows == [
        ("acc_chase_check", "ppa_chase_check_0001", "Chase Checking", "Total Checking"),
        ("acc_chase_save", "ppa_chase_save_0002", "Chase Savings", "Total Savings"),
    ]


def test_loader_writes_transactions_preserving_plaid_sign(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    loader = PlaidExtractor(db)
    result = loader.load(sync_data, job_id=sync_data.metadata.job_id)
    assert result.transactions_loaded == 3

    # Fixture has txn_001 with amount 42.50 (expense in Plaid convention).
    # Raw MUST preserve positive sign — the flip happens in staging.
    amount = db.execute(
        "SELECT amount FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'"
    ).fetchone()
    assert amount is not None
    assert amount[0] == Decimal("42.50")

    # txn_002 is payroll: -1500.00 in Plaid (income).
    income = db.execute(
        "SELECT amount FROM raw.plaid_transactions WHERE transaction_id = 'txn_002'"
    ).fetchone()
    assert income is not None
    assert income[0] == Decimal("-1500.00")


def test_loader_writes_extended_plaid_fields(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)

    row = db.execute(
        """
        SELECT original_description, iso_currency_code, authorized_date,
               payment_channel, location_city, location_latitude,
               merchant_entity_id, category_detailed, category_confidence
        FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'
        """
    ).fetchone()
    assert row is not None
    assert row[0] == "SQ *STARBUCKS 1234 SEATTLE WA"
    assert row[1] == "USD"
    assert str(row[2]) == "2026-04-06"
    assert row[3] == "in store"
    assert row[4] == "Seattle"
    assert row[5] == 47.6062
    assert row[6] == "entity_starbucks_001"
    assert row[7] == "FOOD_AND_DRINK_COFFEE"
    assert row[8] == "VERY_HIGH"

    # txn_002 omits the extended fields -> they load as NULL.
    sparse = db.execute(
        "SELECT original_description, location_city FROM raw.plaid_transactions "
        "WHERE transaction_id = 'txn_002'"
    ).fetchone()
    assert sparse == (None, None)


def test_loader_upserts_on_same_transaction_id_and_source_origin(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)

    # Re-run the same load with a different job_id (different source_file)
    # but the same source_origin (same provider_item_id) — should UPSERT,
    # not duplicate.
    loader.load(sync_data, job_id="different-job-456")

    count = db.execute(
        "SELECT COUNT(*) FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'"
    ).fetchone()
    assert count is not None
    assert count[0] == 1

    # source_file should reflect the latest sync
    sf = db.execute(
        "SELECT source_file FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'"
    ).fetchone()
    assert sf is not None
    assert sf[0] == "sync_different-job-456"


def test_loader_pending_to_posted_transition(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A pending transaction in sync 1, posted (pending=false) in sync 2 → single row, pending=false."""
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)

    # Sync 2: same transaction_id, pending now false
    payload2 = sync_data.model_copy(deep=True)
    payload2.transactions = [
        t.model_copy(update={"pending": False}) if t.transaction_id == "txn_003" else t
        for t in payload2.transactions
    ]
    payload2.metadata = sync_data.metadata.model_copy(update={"job_id": "job-2"})
    loader.load(payload2, job_id="job-2")

    rows = db.execute(
        "SELECT pending FROM raw.plaid_transactions WHERE transaction_id = 'txn_003'"
    ).fetchall()
    assert len(rows) == 1
    assert rows[0][0] is False


def test_loader_writes_balances(db: Database, sync_data: PlaidSyncDataResponse) -> None:
    loader = PlaidExtractor(db)
    result = loader.load(sync_data, job_id=sync_data.metadata.job_id)
    assert result.balances_loaded == 2

    rows = db.execute(
        """
        SELECT source_account_key, current_balance, available_balance
        FROM raw.plaid_balances ORDER BY source_account_key
        """
    ).fetchall()
    assert len(rows) == 2
    assert rows[0] == ("acc_chase_check", Decimal("1234.56"), Decimal("1200.00"))


def test_loader_writes_the_balance_fields_the_client_used_to_drop(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """All three must reach raw, or the wire model's copy dies one layer later.

    ``_BALANCES_SCHEMA`` selects which keys of ``PlaidSyncBalance.model_dump()``
    become columns, and Polars silently ignores a dict key the schema omits — so
    declaring the fields on the model is only half the path, exactly as it was
    for ``persistent_account_id`` above. ``raw`` is where a backfill would read
    them from, and nothing upstream keeps a copy once the pull is acked.

    The values are set here rather than in the shared YAML. That fixture feeds
    ``core.fct_balances`` in five other files, and Plaid sends
    ``margin_loan_amount`` only for investment accounts — putting one on the
    fixture's checking account silently changed that account's net-worth
    contribution and failed ``test_stg_plaid``. What the value *means* for net
    worth is covered by ``test_fct_balances_plaid.py``; this test covers only
    whether the column survives the loader.

    Provider timestamps retain their absolute instants.
    """
    payload = sync_data.model_copy(deep=True)
    payload.balances = [
        balance.model_copy(
            update={
                "balance_limit": Decimal("5000.00"),
                "margin_loan_amount": Decimal("250.00"),
                "last_updated_datetime": datetime(2026, 4, 8, 12, 0, tzinfo=UTC),
            }
        )
        if balance.account_id == "acc_chase_check"
        else balance
        for balance in payload.balances
    ]

    loader = PlaidExtractor(db)
    loader.load(payload, job_id=payload.metadata.job_id)

    row = db.execute(
        """
        SELECT balance_limit, margin_loan_amount, last_updated_datetime
        FROM raw.plaid_balances WHERE source_account_key = 'acc_chase_check'
        """
    ).fetchone()
    assert row == (
        Decimal("5000.00"),
        Decimal("250.00"),
        datetime(2026, 4, 8, 12, 0, tzinfo=UTC),
    )


def test_balance_as_of_time_preserves_instant_in_a_non_utc_session(
    db: Database, sync_data: PlaidSyncDataResponse, host_zone: str
) -> None:
    """The offset changes display, never the stored provider instant."""
    db.execute("SET TimeZone = 'America/Los_Angeles'")
    instant = datetime(2026, 3, 10, 1, 30, tzinfo=UTC)  # 2026-03-09 18:30 in LA
    payload = sync_data.model_copy(deep=True)
    payload.balances = [
        balance.model_copy(update={"last_updated_datetime": instant})
        if balance.account_id == "acc_chase_check"
        else balance
        for balance in payload.balances
    ]

    loader = PlaidExtractor(db)
    loader.load(payload, job_id=payload.metadata.job_id)

    row = db.execute(
        """
        SELECT last_updated_datetime
        FROM raw.plaid_balances WHERE source_account_key = 'acc_chase_check'
        """
    ).fetchone()
    assert row == (instant,)


def test_handle_removed_transactions(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)

    before = db.execute(
        "SELECT COUNT(*) FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'"
    ).fetchone()
    assert before is not None
    assert before[0] == 1

    deleted = loader.handle_removed_transactions(
        ["txn_001", "nonexistent_id"], provider_item_ids={"item_chase_abc"}
    )
    # Method reports the actual rowcount deleted: txn_001 was present, the
    # nonexistent ID was a no-op, so deleted == 1, not len(removed_ids) == 2.
    assert deleted == 1

    after = db.execute(
        "SELECT COUNT(*) FROM raw.plaid_transactions WHERE transaction_id = 'txn_001'"
    ).fetchone()
    assert after is not None
    assert after[0] == 0


def test_handle_removed_transactions_empty_list_is_noop(db: Database) -> None:
    loader = PlaidExtractor(db)
    assert loader.handle_removed_transactions([], provider_item_ids=set()) == 0


def test_removed_transactions_are_scoped_to_reported_items(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)
    db.execute(
        """
        INSERT INTO raw.plaid_transactions
            (transaction_id, source_account_key, amount, transaction_date,
             source_file, source_origin)
        VALUES ('txn_001', 'other-account', 1, DATE '2026-09-01',
                'prior', 'other-item')
        """
    )

    deleted = loader.handle_removed_transactions(
        ["txn_001", "nonexistent_id"], provider_item_ids={"item_chase_abc"}
    )

    assert deleted == 1
    assert db.execute(
        """
        SELECT source_origin FROM raw.plaid_transactions
        WHERE transaction_id = 'txn_001'
        """
    ).fetchall() == [("other-item",)]


def test_removed_transactions_require_item_scope(db: Database) -> None:
    with pytest.raises(ValueError, match="scope"):
        PlaidExtractor(db).handle_removed_transactions(
            ["transaction"], provider_item_ids=set()
        )


@pytest.mark.parametrize("account_id", ["acc_chase_check", "unknown-account"])
def test_removed_transactions_match_account_within_item(
    db: Database, sync_data: PlaidSyncDataResponse, account_id: str
) -> None:
    loader = PlaidExtractor(db)
    loader.load(sync_data, job_id=sync_data.metadata.job_id)
    db.execute(
        """
        INSERT INTO raw.plaid_transactions
            (transaction_id, source_account_key, amount, transaction_date,
             source_file, source_origin)
        VALUES ('unrelated-transaction', 'other-account', 1, DATE '2026-09-01',
                'prior', 'item_chase_abc'),
               ('txn_001', 'acc_chase_check', 1, DATE '2026-09-01',
                'prior', 'other-item')
        """
    )
    payload = sync_data.model_dump()
    removal = {"transaction_id": "txn_001", "account_id": account_id}
    payload["removed_transactions"] = [removal, removal]
    removals = PlaidSyncDataResponse.model_validate(payload).removed_transactions

    deleted = loader.handle_removed_transactions(
        removals, provider_item_ids={"item_chase_abc"}
    )

    assert deleted == (1 if account_id == "acc_chase_check" else 0)
    expected = [
        ("txn_001", "acc_chase_check", "other-item"),
        ("unrelated-transaction", "other-account", "item_chase_abc"),
    ]
    if account_id == "unknown-account":
        expected.insert(0, ("txn_001", "acc_chase_check", "item_chase_abc"))
    assert (
        db.execute(
            """
        SELECT transaction_id, source_account_key, source_origin FROM raw.plaid_transactions
        WHERE transaction_id IN ('txn_001', 'unrelated-transaction')
        ORDER BY transaction_id, source_origin
        """
        ).fetchall()
        == expected
    )
    assert (
        loader.handle_removed_transactions(
            removals, provider_item_ids={"item_chase_abc"}
        )
        == 0
    )


def test_loader_writes_balance_currency(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    payload = sync_data.model_copy(deep=True)
    payload.balances = [
        b.model_copy(update={"iso_currency_code": "EUR"})
        if b.account_id == "acc_chase_check"
        else b
        for b in payload.balances
    ]

    loader = PlaidExtractor(db)
    loader.load(payload, job_id=payload.metadata.job_id)

    row = db.execute(
        "SELECT iso_currency_code FROM raw.plaid_balances WHERE source_account_key = 'acc_chase_check'"
    ).fetchone()
    assert row is not None
    assert row[0] == "EUR"

    # The untouched fixture row has no currency captured -> NULL, not a guess.
    other = db.execute(
        "SELECT iso_currency_code FROM raw.plaid_balances WHERE source_account_key = 'acc_chase_save'"
    ).fetchone()
    assert other is not None
    assert other[0] is None


@pytest.mark.integration
@pytest.mark.slow
def test_loader_writes_balance_unofficial_currency(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A balance with only unofficial_currency_code must still land non-NULL.

    Plaid reports iso_currency_code and unofficial_currency_code as mutually
    exclusive: an account whose currency Plaid can't map to ISO 4217
    (crypto-adjacent or specialty accounts) reports it only via
    unofficial_currency_code. That must still reach
    core.fct_balances.currency_code via the COALESCE in fct_balances.sql --
    not silently fall back to dim_accounts' USD default (multi-currency.md
    M1K.1 Requirement 1).
    """
    payload = sync_data.model_copy(deep=True)
    payload.balances = [
        b.model_copy(update={"unofficial_currency_code": "USDC"})
        if b.account_id == "acc_chase_check"
        else b
        for b in payload.balances
    ]

    loader = PlaidExtractor(db)
    loader.load(payload, job_id=payload.metadata.job_id)

    raw_row = db.execute(
        "SELECT iso_currency_code, unofficial_currency_code FROM raw.plaid_balances "
        "WHERE source_account_key = 'acc_chase_check'"
    ).fetchone()
    assert raw_row is not None
    assert raw_row == (None, "USDC")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    core_row = db.execute(
        "SELECT currency_code FROM core.fct_balances WHERE account_id = 'acc_chase_check'"
    ).fetchone()
    assert core_row is not None
    assert core_row[0] == "USDC"
