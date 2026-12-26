"""PlaidExtractor investment loading: counts, scoping, snapshots, drift."""

import time
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
import yaml
from prometheus_client import REGISTRY

from moneybin.connectors.sync_models import PlaidSyncDataResponse
from moneybin.database import Database
from moneybin.extractors.plaid.extractor import PlaidExtractor

FIXTURE = Path(__file__).parent / "fixtures" / "plaid_investments_sync_response.yaml"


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
        return PlaidSyncDataResponse.model_validate(yaml.safe_load(f))


def _load(db: Database, sync_data: PlaidSyncDataResponse, job_id: str = "job-inv-1"):
    return PlaidExtractor(db).load(sync_data, job_id=job_id)


def test_loads_all_three_arrays(db: Database, sync_data: PlaidSyncDataResponse) -> None:
    result = _load(db, sync_data)
    assert result.securities_loaded == 3
    assert result.investment_transactions_loaded == 4
    assert result.holdings_loaded == 3
    assert result.holding_lots_loaded == 2


def test_investment_transaction_payload_values_preserved_verbatim(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """amount/quantity/price land unaltered — no sign flip, no all-NULL column.

    A `-1 *` on amount, or a typo'd schema key silently producing an
    all-NULL column, would still pass a counts-only assertion. These are
    exact fixture values, not derived from the code under test.
    """
    _load(db, sync_data)
    buy = db.execute(
        """
        SELECT amount, quantity, price
        FROM raw.plaid_investment_transactions
        WHERE investment_transaction_id = 'itx_buy_1'
        """
    ).fetchone()
    # Plaid-positive amount (cash out) stored positive — verbatim, not negated.
    assert buy == (Decimal("2145.50"), Decimal("10.0"), Decimal("214.55"))

    cash = db.execute(
        """
        SELECT amount, quantity, price
        FROM raw.plaid_investment_transactions
        WHERE investment_transaction_id = 'itx_cash_1'
        """
    ).fetchone()
    # Plaid-negative amount (cash in) stored negative — verbatim, not negated.
    assert cash == (Decimal("-500.00"), None, None)


def test_holdings_and_lots_payload_values_preserved(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """cost_basis and lot fields land unaltered — an all-NULL column fails this."""
    _load(db, sync_data)
    holding = db.execute(
        """
        SELECT cost_basis, quantity
        FROM raw.plaid_investment_holdings
        WHERE source_account_key = 'acc_1' AND security_id = 'sec_aapl'
        """
    ).fetchone()
    assert holding == (Decimal("1980.00"), Decimal("10.0"))

    lot_with_institution_id = db.execute(
        """
        SELECT institution_lot_id, quantity, purchase_price, cost_basis
        FROM raw.plaid_investment_holding_lots
        WHERE source_account_key = 'acc_1' AND security_id = 'sec_aapl' AND lot_index = 0
        """
    ).fetchone()
    assert lot_with_institution_id == (
        "lot_7f",
        Decimal("6.0"),
        Decimal("121.00"),
        Decimal("726.00"),
    )

    lot_without_institution_id = db.execute(
        """
        SELECT institution_lot_id, quantity, cost_basis, position_type
        FROM raw.plaid_investment_holding_lots
        WHERE source_account_key = 'acc_1' AND security_id = 'sec_aapl' AND lot_index = 1
        """
    ).fetchone()
    assert lot_without_institution_id == (
        None,
        Decimal("4.0"),
        Decimal("1254.00"),
        "long",
    )


def test_same_payload_reload_is_idempotent(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data)
    _load(db, sync_data)
    for table, expected in [
        ("raw.plaid_securities", 3),
        ("raw.plaid_investment_transactions", 4),
        ("raw.plaid_investment_holdings", 3),
        ("raw.plaid_investment_holding_lots", 2),
    ]:
        row = db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()  # noqa: S608  # fixed table list
        assert row is not None and row[0] == expected, table


def test_observation_versions_match_those_already_stored(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A changed digest would store every past transaction again as a revision.

    The digest covers field names too, so these literals, taken before the raw
    column was renamed, also pin the name it hashes the account key under.
    """
    _load(db, sync_data)
    assert dict(
        db.execute(
            "SELECT investment_transaction_id, observation_version "
            "FROM raw.plaid_investment_transactions"
        ).fetchall()
    ) == {
        "itx_buy_1": "plaid_a5b8732f1ab1c442",
        "itx_cash_1": "plaid_ea5861042db3af2a",
        "itx_drift_1": "plaid_63c7cdda8604af74",
        "itx_large_qty_1": "plaid_58008bf5ad9b3d16",
    }


def test_new_job_reuses_transaction_versions_and_retains_receipts_and_snapshots(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data, job_id="job-inv-1")
    _load(db, sync_data, job_id="job-inv-2")
    txn = db.execute(
        "SELECT COUNT(*) FROM raw.plaid_investment_transactions"
    ).fetchone()
    assert txn == (4,)
    receipts = db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT source_file) "
        "FROM raw.plaid_investment_transaction_receipts"
    ).fetchone()
    assert receipts == (8, 2)
    snap = db.execute(
        "SELECT COUNT(DISTINCT source_file), COUNT(*) FROM raw.plaid_investment_holdings"
    ).fetchone()
    assert snap == (2, 6)  # both snapshots retained
    lots_snap = db.execute(
        "SELECT COUNT(DISTINCT source_file), COUNT(*) "
        "FROM raw.plaid_investment_holding_lots"
    ).fetchone()
    assert lots_snap == (2, 4)  # both snapshots retained (2 lots/snapshot)


def test_window_start_stamped_per_item(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data)
    rows = db.execute(
        """
        SELECT DISTINCT source_origin, transactions_window_start
        FROM raw.plaid_investment_holdings ORDER BY source_origin
        """
    ).fetchall()
    assert [(r[0], str(r[1])) for r in rows] == [
        ("item_1", "2024-07-08"),
        ("item_2", "2025-01-15"),
    ]


def test_snapshot_receipt_written_per_item(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """One receipt per (item, pull), carrying what that item reported.

    ``holdings_count`` is the fixture's own distribution: item_1 holds
    acc_1/sec_aapl and acc_dup/sec_dup (2), item_2 holds acc_dup/sec_dup (1).
    """
    _load(db, sync_data)
    rows = db.execute(
        """
        SELECT source_origin, source_file, holdings_date, holdings_count, source_type
        FROM raw.plaid_investment_holdings_snapshots ORDER BY source_origin
        """
    ).fetchall()
    assert rows == [
        ("item_1", "sync_job-inv-1", date(2026, 7, 8), 2, "plaid"),
        ("item_2", "sync_job-inv-1", date(2026, 7, 8), 1, "plaid"),
    ]


def test_snapshot_receipt_written_when_item_reports_zero_holdings(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The whole point of the receipt: an EMPTY holdings array still records the pull.

    Every account at the broker is liquidated, so Plaid returns no holding
    entries and the loader writes no holdings ROWS. Without a receipt, "the
    newest snapshot for this item" silently stays the last NON-EMPTY pull, and
    the doctor's phantom-holdings check compares MoneyBin's still-open lots
    against stale data and reports `pass` on a 100%-overstated broker. The
    receipt is written outside any `if holdings:` guard precisely so this pull
    leaves evidence.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings = []

    result = _load(db, payload, job_id="job-liquidated")

    assert result.holdings_loaded == 0
    rows = db.execute(
        """
        SELECT source_origin, source_file, holdings_count
        FROM raw.plaid_investment_holdings_snapshots ORDER BY source_origin
        """
    ).fetchall()
    assert rows == [
        ("item_1", "sync_job-liquidated", 0),
        ("item_2", "sync_job-liquidated", 0),
    ]


def test_snapshot_receipt_carries_the_items_investments_window(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The receipt records the window, so an empty snapshot still has one.

    ``transactions_window_start`` is item-level metadata, but raw.plaid_
    investment_holdings is the only table that stores it — and that table is
    empty for exactly the item that reported nothing. Any consumer needing
    "when did this item's window open" for a liquidated broker has nowhere to
    read it. The receipt is written iff the server declared a window, so it is
    the one row that always exists when the item reported.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings = []

    _load(db, payload, job_id="job-liquidated")

    rows = db.execute(
        """
        SELECT source_origin, transactions_window_start
        FROM raw.plaid_investment_holdings_snapshots ORDER BY source_origin
        """
    ).fetchall()
    assert rows == [
        ("item_1", date(2024, 7, 8)),
        ("item_2", date(2025, 1, 15)),  # per-item, not one constant
    ]


def test_snapshot_receipt_not_written_for_a_failed_item(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A failed item did NOT report — a receipt would claim it holds nothing.

    The false-positive twin of the zero-holdings case: writing a receipt for an
    item whose pull errored would read as "the broker reports no positions" and
    flag every lot at that institution as a phantom.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings = []
    payload.metadata.institutions[0].status = "failed"
    payload.metadata.institutions[0].error_code = "ITEM_LOGIN_REQUIRED"

    _load(db, payload, job_id="job-failed-item")

    rows = db.execute(
        "SELECT source_origin FROM raw.plaid_investment_holdings_snapshots"
    ).fetchall()
    assert rows == [("item_2",)]


def test_snapshot_receipt_skips_an_item_with_no_investments_window(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """No ``transactions_window_start`` = the server ran no investments flow for the item.

    A cash-only item is not an investments item that reported nothing; it never
    reported at all. Its accounts hold no securities, so a receipt would be
    harmless today — but it would encode the wrong claim in the raw layer, and
    `holdings_count = 0` would say the broker was asked and answered.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings = []
    payload.metadata.institutions[1].transactions_window_start = None

    _load(db, payload, job_id="job-cash-only-item")

    rows = db.execute(
        "SELECT source_origin FROM raw.plaid_investment_holdings_snapshots"
    ).fetchall()
    assert rows == [("item_1",)]


def test_snapshot_receipt_replay_replaces_and_new_job_retains(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """PK (source_origin, source_file): a replay upserts; a new pull is a new snapshot."""
    _load(db, sync_data, job_id="job-inv-1")
    _load(db, sync_data, job_id="job-inv-1")  # replay of the same job
    _load(db, sync_data, job_id="job-inv-2")  # a genuinely new pull
    row = db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT source_file) "
        "FROM raw.plaid_investment_holdings_snapshots"
    ).fetchone()
    assert row == (4, 2)  # 2 items x 2 snapshots; the replay replaced in place


def test_colliding_provider_ids_stay_distinct(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """One provider security token, reported by two items, stays two rows.

    Plaid re-uses a security_id across the items that hold it (sec_dup arrives
    from item_1 as ALPHA-VTI and from item_2 as BETA-VTI), so a key that ignores
    source_origin would collapse the two brokerages' positions into one and
    silently drop a holding. The collision axis is the security token, not the
    account: an account_id is scoped to its item, so the same account cannot
    appear under two — the loader rejects that payload outright.
    """
    _load(db, sync_data)
    rows = db.execute(
        """
        SELECT source_origin, source_account_key FROM raw.plaid_investment_holdings
        WHERE security_id = 'sec_dup' ORDER BY source_origin
        """
    ).fetchall()
    assert rows == [("item_1", "acc_1"), ("item_2", "acc_dup")]


def test_missing_window_start_raises(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    broken = sync_data.model_copy(deep=True)
    broken.metadata.institutions[0].transactions_window_start = None
    with pytest.raises(ValueError, match="transactions_window_start"):
        _load(db, broken)


def test_drift_guard_counts_unreconcilable_rows(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    name = "moneybin_investment_amount_drift_rows_total"
    before = REGISTRY.get_sample_value(name) or 0.0
    _load(db, sync_data)
    # itx_drift_1 only; itx_large_qty_1 reconciles within the scaled tolerance
    # (see test_large_quantity_price_rounding_does_not_count_as_drift below).
    assert (REGISTRY.get_sample_value(name) or 0.0) - before == 1.0


def test_large_quantity_price_rounding_does_not_count_as_drift(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Coarse-precision price rounding at scale must not false-positive as drift.

    itx_large_qty_1: quantity=10000, price=214.55 (2dp) -> gross =
    |10000 * 214.55| = 2,145,500.00. A price rounded to 2dp can hide up to
    $0.005/share of true price, i.e. up to $50.00 of true gross at this
    quantity. amount=2,145,530.00 sits $30.00 off gross -- outside the old
    flat $0.01 tolerance, inside the scaled tolerance
    (0.01 + 10000 * 0.01 / 2 = $50.01). A flat-cent tolerance would
    false-positive this row; the scaled tolerance must not.
    """
    only_large_qty = sync_data.model_copy(deep=True)
    only_large_qty.investment_transactions = [
        txn
        for txn in only_large_qty.investment_transactions
        if txn.investment_transaction_id == "itx_large_qty_1"
    ]
    name = "moneybin_investment_amount_drift_rows_total"
    before = REGISTRY.get_sample_value(name) or 0.0
    _load(db, only_large_qty, job_id="job-large-qty")
    assert (REGISTRY.get_sample_value(name) or 0.0) - before == 0.0


def test_zero_quantity_buy_reaches_reconciliation_and_counts_drift(
    db: Database,
) -> None:
    """quantity=Decimal('0') is falsy but not None -- the guard must not skip it.

    The pre-fix guard (`if not txn.quantity`) silently exempted zero-quantity
    buy/sell rows from reconciliation, since `Decimal("0")` is falsy. The
    fixed guard checks `is None` explicitly, so a zero-quantity buy now
    reaches reconciliation -- and a nonzero amount against zero quantity
    reconciles against nothing, so it must count as drift.
    """
    payload = {
        "accounts": [{"account_id": "acc_1", "institution_name": "Alpha Brokerage"}],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "investment_transactions": [
            {
                "investment_transaction_id": "itx_zero_qty_1",
                "account_id": "acc_1",
                "provider_item_id": "item_1",
                "security_id": "sec_aapl",
                "date": "2026-07-03",
                "quantity": "0",
                "amount": "50.00",
                "price": "10.00",
                "fees": "0",
                "type": "buy",
                "subtype": "buy",
            }
        ],
        "metadata": {
            "job_id": "j-zero-qty",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [
                {
                    "provider_item_id": "item_1",
                    "institution_name": "Alpha Brokerage",
                    "status": "completed",
                }
            ],
        },
    }
    name = "moneybin_investment_amount_drift_rows_total"
    before = REGISTRY.get_sample_value(name) or 0.0
    _load(db, PlaidSyncDataResponse.model_validate(payload), job_id="j-zero-qty")
    assert (REGISTRY.get_sample_value(name) or 0.0) - before == 1.0


def test_event_timestamps_preserve_instants_in_a_non_utc_session(
    db: Database, sync_data: PlaidSyncDataResponse, host_zone: str
) -> None:
    """Aware provider values preserve epochs and explicit UTC business dates."""
    db.execute("SET TimeZone = 'America/Los_Angeles'")
    payload = sync_data.model_copy(deep=True)
    instant = datetime(2026, 3, 10, 1, 30, tzinfo=UTC)  # 2026-03-09 18:30 in LA
    payload.investment_transactions[0].transaction_datetime = instant
    payload.investment_holdings[0].tax_lots[0].original_purchase_datetime = instant

    _load(db, payload, job_id="job-tz")

    txn = db.execute(
        """
        SELECT transaction_datetime, (transaction_datetime AT TIME ZONE 'UTC')::DATE
        FROM raw.plaid_investment_transactions
        WHERE investment_transaction_id = 'itx_buy_1'
        """
    ).fetchone()
    assert txn == (instant, date(2026, 3, 10))

    lot = db.execute(
        """
        SELECT original_purchase_datetime, (original_purchase_datetime AT TIME ZONE 'UTC')::DATE
        FROM raw.plaid_investment_holding_lots
        WHERE source_account_key = 'acc_1' AND security_id = 'sec_aapl' AND lot_index = 0
        """
    ).fetchone()
    assert lot == (instant, date(2026, 3, 10))


def test_holdings_date_is_the_utc_date_of_the_sync_instant(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """holdings_date is the snapshot's UTC calendar date, not an offset-local one.

    `int_plaid__opening_positions` compares trade_date (derived in SQL from
    the UTC-wall-clock columns above) against holdings_date. A synced_at
    carrying a non-UTC offset would put the two on different calendars, and
    the bootstrap would synthesize a phantom opening lot for shares an
    in-window buy already accounts for.
    """
    payload = sync_data.model_copy(deep=True)
    # 2026-07-09T01:00+09:00 is 2026-07-08T16:00Z — the UTC date is the 8th.
    payload.metadata.synced_at = datetime(
        2026, 7, 9, 1, 0, tzinfo=timezone(timedelta(hours=9))
    )

    _load(db, payload, job_id="job-tz-holdings")

    rows = db.execute(
        "SELECT DISTINCT holdings_date FROM raw.plaid_investment_holdings"
    ).fetchall()
    assert rows == [(date(2026, 7, 8),)]


def test_investment_transaction_for_an_unknown_account_raises(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Plaid eventual-consistency drift must fail loudly, as it does for banking.

    An investment transaction whose account_id never arrived in
    sync_data.accounts gets no app.account_links row, so staging's
    COALESCE(al.account_id, r.account_id) falls back to the raw Plaid id and
    core.fct_investment_transactions carries an account_id with no
    core.dim_accounts row.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_transactions[0].account_id = "acc_ghost"

    with pytest.raises(ValueError, match="acc_ghost"):
        _load(db, payload, job_id="job-orphan-txn")

    # The guard runs before the first ingest — nothing partial lands.
    row = db.execute(
        "SELECT COUNT(*) FROM raw.plaid_investment_transactions"
    ).fetchone()
    assert row == (0,)


def test_investment_holding_for_an_unknown_account_raises(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Same orphan drift on the holdings array — orphan core.dim_holdings rows."""
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].account_id = "acc_ghost"

    with pytest.raises(ValueError, match="acc_ghost"):
        _load(db, payload, job_id="job-orphan-holding")


def test_investment_row_whose_item_disagrees_with_its_account_raises(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Cross-item drift is orphaning by another route, and it is SILENT in core.

    The account exists, so the orphan guard is satisfied — but the row stamps
    source_origin from its OWN provider_item_id while app.account_links is
    stamped from the account's item. Staging joins on (source_origin,
    account_id), so the two never meet: COALESCE falls back to the raw Plaid
    account_id, and a cross-source-merged account has no core.dim_accounts row
    under that id. Nothing raises, nothing logs — the holding just lands
    attributed to an account that doesn't exist.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].provider_item_id = "item_other"

    with pytest.raises(ValueError, match="item_other"):
        _load(db, payload, job_id="job-item-drift")

    row = db.execute("SELECT COUNT(*) FROM raw.plaid_investment_holdings").fetchone()
    assert row == (0,), "guard must run before the first ingest"


def test_holding_for_an_item_absent_from_metadata_names_the_accounts_real_item(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """An item that never reported is caught as drift, before the window check.

    The window check can only see "this item reported, but without a window" —
    an item absent from the metadata entirely never reaches it, because a
    holding can only carry an item its own account belongs to. The error names
    both sides, which is what an operator needs to tell a payload bug from a
    server that answered without a window.
    """
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].provider_item_id = "item_never_reported"

    with pytest.raises(ValueError, match="item_never_reported"):
        _load(db, payload, job_id="job-missing-item")


def test_close_price_lands_in_the_price_history(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The security-level close becomes a durable observation, keyed by Plaid's own id."""
    _load(db, sync_data)
    row = db.execute(
        """
        SELECT provider_security_key, price_date, quote_currency, source_type,
               source_origin, close, price_basis
        FROM raw.security_prices
        WHERE provider_security_key = 'sec_aapl'
        """
    ).fetchone()
    assert row == (
        "sec_aapl",
        date(2026, 7, 8),
        "USD",
        "plaid",
        "item_1",
        Decimal("214.5500000000"),
        "raw",
    )


def test_security_without_a_price_yields_no_row(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A NULL close must not become a NULL-keyed or zero-valued observation.

    sec_dup arrives from both item_1 (priced, see the fixture) and item_2
    (unpriced) -- scope by source_origin so this only proves the item_2 leg.
    """
    _load(db, sync_data)
    row = db.execute(
        "SELECT COUNT(*) FROM raw.security_prices "
        "WHERE provider_security_key = ? AND source_origin = ?",
        ["sec_dup", "item_2"],
    ).fetchone()
    assert row is not None and row[0] == 0


def test_unofficial_currency_code_is_used_when_iso_is_absent(db: Database) -> None:
    """The two currency fields are mutually exclusive; the row needs whichever arrived.

    Inline payload (the shared fixture's securities are pinned by
    test_sync_service.py's resolver-candidate counts) so a crypto-shaped
    security can carry unofficial_currency_code with no iso_currency_code.
    """
    payload = {
        "accounts": [],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "securities": [
            {
                "security_id": "sec_btc",
                "provider_item_id": "item_1",
                "ticker_symbol": "BTC",
                "name": "Bitcoin",
                "type": "cryptocurrency",
                "close_price": "61000.1234567890",
                "close_price_as_of": "2026-07-15",
                "unofficial_currency_code": "USD",
            }
        ],
        "metadata": {
            "job_id": "j-btc",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [],
        },
    }
    _load(db, PlaidSyncDataResponse.model_validate(payload), job_id="j-btc")
    row = db.execute(
        "SELECT quote_currency FROM raw.security_prices WHERE provider_security_key = ?",
        ["sec_btc"],
    ).fetchone()
    assert row is not None and row[0] == "USD"


def test_price_history_is_append_only_across_reloads(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A re-sync must neither duplicate an observation nor overwrite the stored one.

    raw.plaid_securities is upsert-keyed, so its close_price is replaced in place on
    every pull. The price history has the opposite retention contract: first write wins.
    """
    _load(db, sync_data, job_id="job-1")
    db.execute(
        "UPDATE raw.security_prices SET close = 999.0 WHERE provider_security_key = ?",
        ["sec_aapl"],
    )
    _load(db, sync_data, job_id="job-2")

    rows = db.execute(
        "SELECT close FROM raw.security_prices WHERE provider_security_key = ?",
        ["sec_aapl"],
    ).fetchall()
    assert len(rows) == 1, "a re-reported observation must not append a second row"
    assert rows[0][0] == Decimal("999.0000000000"), (
        "the stored row must survive; on_conflict='ignore' means first write wins"
    )


def test_load_result_counts_price_rows(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    result = _load(db, sync_data)
    assert result.security_prices_loaded == 2


def test_reload_counts_no_price_rows_and_does_not_advance_the_metric(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The stalled-feed detector must be able to read zero.

    Plaid re-reports the same (security_id, close_price_as_of) on every pull
    until the close date advances, and the append-only insert drops every one
    of them. If the metric, the log line, or the returned count reported rows
    OFFERED, moneybin_price_rows_written_total would climb steadily through a
    completely stalled upstream feed — the one condition it exists to expose.
    """
    name = "moneybin_price_rows_written_total"
    labels = {"source_type": "plaid"}

    first = _load(db, sync_data, job_id="job-price-1")
    assert first.security_prices_loaded == 2, "first pull writes both observations"

    before = REGISTRY.get_sample_value(name, labels) or 0.0
    second = _load(db, sync_data, job_id="job-price-2")

    assert second.security_prices_loaded == 0, (
        "a re-reported observation is dropped by on_conflict='ignore'; "
        "the returned count must report rows written, not rows offered"
    )
    assert (REGISTRY.get_sample_value(name, labels) or 0.0) - before == 0.0, (
        "the counter must stay flat when nothing was written"
    )
    stored = db.execute("SELECT COUNT(*) FROM raw.security_prices").fetchone()
    assert stored == (2,), "no second copy landed — the count matches the table"


def test_a_partially_new_batch_counts_only_the_new_observation(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The count is per-row, not all-or-nothing across the batch.

    A pull where one security's close date advanced and the other's did not is
    the ordinary case the moment two feeds tick at different times; reporting
    the whole batch or zero would both misstate it.
    """
    _load(db, sync_data, job_id="job-partial-1")

    advanced = sync_data.model_copy(deep=True)
    for sec in advanced.securities:
        if sec.security_id == "sec_aapl" and sec.close_price_as_of is not None:
            sec.close_price_as_of = sec.close_price_as_of + timedelta(days=1)

    result = _load(db, advanced, job_id="job-partial-2")
    assert result.security_prices_loaded == 1, (
        "only sec_aapl's new close date is a new row; the other is re-reported"
    )


def test_a_quote_that_rounds_away_is_skipped_not_stored_as_zero(
    db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    """A sub-1e-10 quote must never occupy its primary key with a zero.

    close is DECIMAL(28,10), so pl.DataFrame rounds a smaller quote to
    0.0000000000 with no error. The table is append-only with
    on_conflict='ignore', so a zero row would permanently squat on
    (source, source_origin, provider_security_key, price_date, quote_currency)
    and silently discard every corrected close later offered for that date —
    while stg_security_prices' `WHERE close > 0` keeps the position unpriced.
    """
    payload = {
        "accounts": [],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "securities": [
            {
                "security_id": "sec_dust",
                "provider_item_id": "item_1",
                "ticker_symbol": "DUST",
                "name": "Sub-scale token",
                "type": "cryptocurrency",
                "close_price": "0.00000000001",  # 1e-11 — below the 10-dp scale
                "close_price_as_of": "2026-07-15",
                "iso_currency_code": "USD",
            }
        ],
        "metadata": {
            "job_id": "j-dust",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [],
        },
    }
    with caplog.at_level("WARNING"):
        result = _load(
            db, PlaidSyncDataResponse.model_validate(payload), job_id="j-dust"
        )

    assert result.security_prices_loaded == 0
    row = db.execute(
        "SELECT COUNT(*) FROM raw.security_prices WHERE provider_security_key = ?",
        ["sec_dust"],
    ).fetchone()
    assert row == (0,), "no zero-valued row may occupy the key"
    assert "rounds to zero" in caplog.text, "an operator must see the skip"
    assert "sec_dust" not in caplog.text, "no security identifier in logs"
    assert "0.00000000001" not in caplog.text, "no monetary value in logs"


def test_a_blank_iso_currency_falls_through_to_the_unofficial_code(
    db: Database,
) -> None:
    """An empty-string currency means absent, and both sides must agree it does.

    Plaid can return iso_currency_code="" beside a populated
    unofficial_currency_code. The extractor collapses the pair with Python's
    `or` (blank is falsy → falls through) while the lot side of the valuation
    join collapses it with SQL COALESCE (falls through only on NULL → yields
    ''). Normalising blanks to None at the sync-model boundary is what keeps
    the two from disagreeing: without it the price stores 'USD', the lot
    yields '', the join on quote_currency finds nothing, and the position
    reports 'unpriced' while its close sits queryable in core.
    """
    payload = {
        "accounts": [],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "securities": [
            {
                "security_id": "sec_blank_iso",
                "provider_item_id": "item_1",
                "ticker_symbol": "BLNK",
                "name": "Blank-iso security",
                "type": "cryptocurrency",
                "close_price": "42.5000000000",
                "close_price_as_of": "2026-07-15",
                "iso_currency_code": "",
                "unofficial_currency_code": "USD",
            }
        ],
        "metadata": {
            "job_id": "j-blank",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [],
        },
    }
    parsed = PlaidSyncDataResponse.model_validate(payload)
    assert parsed.securities[0].iso_currency_code is None, (
        "the blank is normalised at the boundary, so SQL COALESCE on the same "
        "value falls through exactly as Python's `or` does"
    )

    _load(db, parsed, job_id="j-blank")
    row = db.execute(
        "SELECT quote_currency FROM raw.security_prices WHERE provider_security_key = ?",
        ["sec_blank_iso"],
    ).fetchone()
    assert row is not None and row[0] == "USD"


def test_a_whitespace_only_currency_on_both_fields_yields_no_price_row(
    db: Database,
) -> None:
    """Whitespace is absent too — the row is skipped, not keyed on ' '.

    quote_currency is part of the append-only primary key, so a blank stored
    there would squat on a key no lot can ever join to.
    """
    payload = {
        "accounts": [],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "securities": [
            {
                "security_id": "sec_ws",
                "provider_item_id": "item_1",
                "ticker_symbol": "WS",
                "name": "Whitespace-currency security",
                "type": "equity",
                "close_price": "10.0000000000",
                "close_price_as_of": "2026-07-15",
                "iso_currency_code": "   ",
                "unofficial_currency_code": "",
            }
        ],
        "metadata": {
            "job_id": "j-ws",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [],
        },
    }
    result = _load(db, PlaidSyncDataResponse.model_validate(payload), job_id="j-ws")
    assert result.security_prices_loaded == 0
    row = db.execute(
        "SELECT COUNT(*) FROM raw.security_prices WHERE provider_security_key = ?",
        ["sec_ws"],
    ).fetchone()
    assert row == (0,)


def test_empty_arrays_load_cleanly(db: Database) -> None:
    payload = {
        "accounts": [],
        "transactions": [],
        "balances": [],
        "removed_transactions": [],
        "metadata": {
            "job_id": "j0",
            "synced_at": "2026-07-08T12:00:00Z",
            "institutions": [],
        },
    }
    result = _load(db, PlaidSyncDataResponse.model_validate(payload), job_id="j0")
    assert result.securities_loaded == 0
    assert result.investment_transactions_loaded == 0
    assert result.holdings_loaded == 0
    assert result.holding_lots_loaded == 0


def test_an_unchanged_repull_counts_no_changes_but_still_writes(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A new job re-sending identical data reports zero changes.

    The rows are still written — securities upsert, a fresh holdings snapshot
    and receipts — so ``rows_written`` stays non-zero for the refresh gate:
    2 accounts + 3 securities + 4 investment-transaction receipts + 3 holdings
    + 2 lots + 2 snapshot receipts. Prices re-sent for the same date write
    nothing (append-only).
    """
    _load(db, sync_data, job_id="job-inv-1")
    result = _load(db, sync_data, job_id="job-inv-2")

    assert result.accounts_loaded == 0
    assert result.securities_loaded == 0
    assert result.investment_transactions_loaded == 0
    assert result.holdings_loaded == 0
    assert result.holding_lots_loaded == 0
    assert result.security_prices_loaded == 0
    assert result.rows_written == 16


def test_a_revised_investment_transaction_counts_as_one_change(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.investment_transactions[0].transaction_name = "BUY AAPL (corrected)"

    result = _load(db, payload, job_id="job-inv-2")

    assert result.investment_transactions_loaded == 1


def test_a_transaction_reverted_to_an_earlier_version_counts_as_a_change(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """The revert stores no new revision but changes which version is current."""
    _load(db, sync_data, job_id="job-inv-1")
    revised = sync_data.model_copy(deep=True)
    revised.investment_transactions[0].transaction_name = "BUY AAPL (corrected)"
    _load(db, revised, job_id="job-inv-2")

    result = _load(db, sync_data, job_id="job-inv-3")

    assert result.investment_transactions_loaded == 1


def test_a_revalued_lot_counts_as_a_lot_change_only(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A lot's value lives on the lot row, not the position row."""
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].tax_lots[0].current_value = Decimal("1300.00")

    result = _load(db, payload, job_id="job-inv-2")

    assert result.holding_lots_loaded == 1
    assert result.holdings_loaded == 0


def test_reordered_lots_count_as_no_change(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """A lot's array position is not its identity."""
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].tax_lots.reverse()

    result = _load(db, payload, job_id="job-inv-2")

    assert result.holding_lots_loaded == 0


def test_a_revalued_position_counts_as_one_change(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings[0].quantity = Decimal("11.0")

    result = _load(db, payload, job_id="job-inv-2")

    assert result.holdings_loaded == 1


def test_a_sold_off_broker_counts_every_exited_position(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Both items report an empty snapshot: all three prior positions are gone."""
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.investment_holdings = []

    result = _load(db, payload, job_id="job-liquidated")

    assert result.holdings_loaded == 3
    assert result.holding_lots_loaded == 2


def test_a_position_is_compared_only_with_its_items_newest_snapshot(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    """Re-sending the revalued state is no change, though the first snapshot differs."""
    _load(db, sync_data, job_id="job-inv-1")
    revalued = sync_data.model_copy(deep=True)
    revalued.investment_holdings[0].quantity = Decimal("11.0")
    _load(db, revalued, job_id="job-inv-2")

    result = _load(db, revalued, job_id="job-inv-3")

    assert result.holdings_loaded == 0


def test_a_moved_close_counts_its_security_as_changed(
    db: Database, sync_data: PlaidSyncDataResponse
) -> None:
    _load(db, sync_data, job_id="job-inv-1")
    payload = sync_data.model_copy(deep=True)
    payload.securities[0].close_price = Decimal("215.00")

    result = _load(db, payload, job_id="job-inv-2")

    assert result.securities_loaded == 1
