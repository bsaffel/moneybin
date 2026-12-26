"""core.fct_exchange_rates_daily: the window-bounded, weekend-hopped spine.

Covers the Tier 1 cases §Testing Strategy names for the rate spine window
bounds, the healthy Friday trailing edge, interior carry-forward provenance,
identity rows, and grain integrity.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from moneybin.database import Database, sqlmesh_context
from tests.moneybin.db_helpers import link_raw_accounts

pytestmark = pytest.mark.integration


def _insert_provider(
    db: Database,
    *,
    from_currency: str,
    to_currency: str,
    rate_date: str,
    rate: str,
    source_type: str = "frankfurter",
    loaded_at: str = "2026-01-05 09:00:00",
) -> None:
    db.execute(
        """
        INSERT INTO raw.exchange_rates
            (from_currency, to_currency, rate_date, rate, source_type, loaded_at)
        VALUES (?, ?, ?::DATE, ?, ?, ?::TIMESTAMP)
        """,  # test fixture, not executing user SQL
        [from_currency, to_currency, rate_date, rate, source_type, loaded_at],
    )


def _insert_ofx_account(db: Database, *, account_id: str) -> None:
    db.execute(
        """
        INSERT INTO raw.ofx_accounts
            (source_account_key, account_type, source_file, extracted_at,
             source_type, source_origin)
        VALUES (?, 'CHECKING', 'ofx_test', CURRENT_TIMESTAMP, 'ofx', 'test_bank')
        """,  # test fixture, not executing user SQL
        [account_id],
    )


def _insert_ofx_balance(
    db: Database,
    *,
    account_id: str,
    on_date: str,
    balance: str,
    currency_code: str,
    extracted_at: str = "2026-01-05 09:00:00",
) -> None:
    db.execute(
        """
        INSERT INTO raw.ofx_balances
            (source_account_key, statement_end_date, statement_end_source_date,
             ledger_balance, ledger_balance_date, ledger_balance_source_date,
             source_file, extracted_at, source_type, source_origin, currency_code)
        VALUES (?, ?::TIMESTAMP, ?::DATE, ?::DECIMAL(18, 2), ?::TIMESTAMP, ?::DATE, 'ofx_test',
                ?::TIMESTAMP, 'ofx', 'test_bank', ?)
        """,  # test fixture, not executing user SQL
        [
            account_id,
            on_date,
            on_date,
            balance,
            on_date,
            on_date,
            extracted_at,
            currency_code,
        ],
    )


def _insert_ofx_transaction(
    db: Database, *, txn_id: str, account_id: str, on_date: str, currency_code: str
) -> None:
    db.execute(
        """
        INSERT INTO raw.ofx_transactions
            (source_transaction_id, source_account_key, transaction_type, date_posted,
             date_posted_source_date,
             amount, payee, source_file, extracted_at, source_type,
             source_origin, currency_code)
        VALUES (?, ?, 'DEBIT', ?::TIMESTAMP, ?::DATE, -5.00, 'Test Payee',
                'ofx_test', CURRENT_TIMESTAMP, 'ofx', 'test_bank', ?)
        """,  # test fixture, not executing user SQL
        [txn_id, account_id, on_date, on_date, currency_code],
    )


@pytest.fixture(scope="module")
def fct_exchange_rates_daily_db(
    tmp_path_factory: pytest.TempPathFactory,
    request: pytest.FixtureRequest,
) -> Database:
    """One planned baseline over every independent window/identity case."""
    secret_store = MagicMock()
    secret_store.get_key.return_value = "test-encryption-key-for-unit-tests"
    db = Database(
        tmp_path_factory.mktemp("fct_exchange_rates_daily") / "test.duckdb",
        secret_store=secret_store,
        no_auto_upgrade=True,
        read_only=False,
    )
    request.addfinalizer(db.close)

    # Window bounds: a single Tuesday observation — no row before, no row on
    # the Wednesday after (a 14-day allowance is the regression this pins).
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="AAA",
        rate_date="2026-01-06",
        rate="1.5000",
    )

    # Healthy trailing edge: last observation on a Friday.
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="BBB",
        rate_date="2026-01-09",
        rate="2.5000",
    )

    # Interior carry-forward: Monday, then Thursday — a two-day gap (Tue/Wed).
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="CCC",
        rate_date="2026-01-05",
        rate="1.0000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="CCC",
        rate_date="2026-01-08",
        rate="2.0000",
    )
    db.execute(
        """
        INSERT INTO raw.exchange_rate_coverage
            (from_currency, to_currency, start_date, end_date, source_type)
        VALUES ('USD', 'CCC', '2026-01-05', '2026-01-08', 'frankfurter')
        """  # test fixture, not executing user SQL
    )

    # Coverage from one provider over another's gap. frankfurter publishes the
    # Monday and Thursday with no recorded answer between; exchangerate_host
    # recorded an answer spanning the previous Monday to that Thursday, but
    # its own publications sit ten days apart. Neither provider proves a
    # closure on its own, so the interior weekdays stay unpriced.
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="MMM",
        rate_date="2026-01-05",
        rate="5.0000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="MMM",
        rate_date="2026-01-08",
        rate="5.5000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="MMM",
        rate_date="2025-12-29",
        rate="4.8000",
        source_type="exchangerate_host",
        loaded_at="2026-01-05 08:00:00",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="MMM",
        rate_date="2026-01-08",
        rate="5.4000",
        source_type="exchangerate_host",
        loaded_at="2026-01-05 08:00:00",
    )
    db.execute(
        """
        INSERT INTO raw.exchange_rate_coverage
            (from_currency, to_currency, start_date, end_date, source_type)
        VALUES ('USD', 'MMM', '2025-12-29', '2026-01-08', 'exchangerate_host')
        """  # test fixture, not executing user SQL
    )

    # A provider's trailing edge. frankfurter publishes the Monday and the
    # Wednesday and records an answer through the Friday, then stops;
    # exchangerate_host publishes the next Wednesday, which extends the spine
    # past frankfurter's last row. Thursday and Friday sit inside frankfurter's
    # answer but after its final publication, so nothing brackets them.
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="NNN",
        rate_date="2026-01-05",
        rate="6.0000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="NNN",
        rate_date="2026-01-07",
        rate="6.1000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="NNN",
        rate_date="2026-01-14",
        rate="6.5000",
        source_type="exchangerate_host",
    )
    db.execute(
        """
        INSERT INTO raw.exchange_rate_coverage
            (from_currency, to_currency, start_date, end_date, source_type)
        VALUES ('USD', 'NNN', '2026-01-05', '2026-01-09', 'frankfurter'),
               ('USD', 'NNN', '2026-01-14', '2026-01-14', 'exchangerate_host')
        """  # test fixture, not executing user SQL
    )

    # A Friday, then a Tuesday eleven days on — wider than a market closure.
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="KKK",
        rate_date="2026-01-09",
        rate="4.0000",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="KKK",
        rate_date="2026-01-20",
        rate="4.5000",
    )

    # Two providers on the same pair/date: freshest loaded_at wins. Mirrors
    # test_two_providers_on_one_day_resolve_by_freshest_write in
    # test_fct_exchange_rates.py -- provider_obs re-implements that tie-break
    # independently (own header comment says so) and needs its own pin.
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="EEE",
        rate_date="2026-01-05",
        rate="3.0000",
        source_type="frankfurter",
        loaded_at="2026-01-05 09:00:00",
    )
    _insert_provider(
        db,
        from_currency="USD",
        to_currency="EEE",
        rate_date="2026-01-05",
        rate="3.1000",
        source_type="exchangerate_host",
        loaded_at="2026-01-05 10:00:00",
    )

    # Identity rows: an account denominated in a currency the provider never
    # quotes, so the only spine coverage for it is the identity arm. Two
    # observations (first/last) span Jan 1 - Jan 14 via fct_balances_daily's
    # own carry-forward.
    _insert_ofx_account(db, account_id="acct_identity")
    _insert_ofx_balance(
        db,
        account_id="acct_identity",
        on_date="2026-01-01",
        balance="100.00",
        currency_code="DDD",
    )
    _insert_ofx_balance(
        db,
        account_id="acct_identity",
        on_date="2026-01-14",
        balance="100.00",
        currency_code="DDD",
    )

    # Currency drift: core.dim_accounts.currency_code reports only the
    # account's most-recently-extracted balance currency (EUR here), but
    # core.fct_balances/fct_balances_daily retain each observation's own
    # currency, so the account's earlier daily rows (Jan 2 - Jan 9) still
    # carry GBP. Both dates stay inside acct_identity's Jan 1 - Jan 14 domain
    # so this fixture does not also widen it.
    _insert_ofx_account(db, account_id="acct_currency_drift")
    _insert_ofx_balance(
        db,
        account_id="acct_currency_drift",
        on_date="2026-01-02",
        balance="50.00",
        currency_code="GBP",
        extracted_at="2026-01-02 09:00:00",
    )
    _insert_ofx_balance(
        db,
        account_id="acct_currency_drift",
        on_date="2026-01-10",
        balance="50.00",
        currency_code="EUR",
        extracted_at="2026-01-10 09:00:00",
    )

    # An unanchored account: a transaction, no balance. Its NULL spine rows
    # must not break or widen the rate spine (Requirement 9).
    _insert_ofx_account(db, account_id="acct_unanchored")
    _insert_ofx_transaction(
        db,
        txn_id="txn_unanchored",
        account_id="acct_unanchored",
        on_date="2026-01-07",
        currency_code="DDD",
    )

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)
    return db


@pytest.mark.slow
def test_no_row_before_the_first_observation(
    fct_exchange_rates_daily_db: Database,
) -> None:
    row = fct_exchange_rates_daily_db.execute(
        "SELECT 1 FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'AAA' AND effective_date < '2026-01-06'"
    ).fetchone()
    assert row is None


@pytest.mark.slow
def test_no_row_on_the_weekday_after_a_tuesday_observation(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """The regression this pins: a 14-day carry-forward allowance would fill this."""
    row = fct_exchange_rates_daily_db.execute(
        "SELECT 1 FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'AAA' AND effective_date = '2026-01-07'"
    ).fetchone()
    assert row is None


@pytest.mark.slow
def test_a_friday_observation_prices_the_weekend(
    fct_exchange_rates_daily_db: Database,
) -> None:
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date, rate, rate_source, rate_vendor, days_since_published "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'BBB' "
        "ORDER BY effective_date"
    ).fetchall()
    assert [str(r[0]) for r in rows] == ["2026-01-09", "2026-01-10", "2026-01-11"]
    for r in rows:
        assert str(r[1]) == "2026-01-09"
        assert float(r[2]) == pytest.approx(2.5000)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
        assert r[3] == "provider"
        # provider carries forward through the weekend hop with the rate it priced.
        assert r[4] == "frankfurter"
    assert [r[5] for r in rows] == [0, 1, 2]


@pytest.mark.slow
def test_no_row_on_the_monday_after_a_friday_observation(
    fct_exchange_rates_daily_db: Database,
) -> None:
    row = fct_exchange_rates_daily_db.execute(
        "SELECT 1 FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'BBB' AND effective_date = '2026-01-12'"
    ).fetchone()
    assert row is None


@pytest.mark.slow
def test_interior_gap_carries_forward_with_provenance(
    fct_exchange_rates_daily_db: Database,
) -> None:
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date, rate, days_since_published "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'CCC' "
        "ORDER BY effective_date"
    ).fetchall()
    assert [str(r[0]) for r in rows] == [
        "2026-01-05",
        "2026-01-06",
        "2026-01-07",
        "2026-01-08",
    ]
    # Monday's own observation.
    assert str(rows[0][1]) == "2026-01-05"
    assert float(rows[0][2]) == pytest.approx(1.0000)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
    assert rows[0][3] == 0
    # Interior Tuesday/Wednesday carry Monday's rate and publication day.
    for r in rows[1:3]:
        assert str(r[1]) == "2026-01-05"
        assert float(r[2]) == pytest.approx(1.0000)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
    assert [r[3] for r in rows[1:3]] == [1, 2]
    # Thursday's own observation resets the hop.
    assert str(rows[3][1]) == "2026-01-08"
    assert float(rows[3][2]) == pytest.approx(2.0000)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
    assert rows[3][3] == 0


@pytest.mark.slow
def test_another_providers_coverage_does_not_prove_a_closure(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """The closure proof is one provider's answer over that provider's own gap.

    Mixed across providers, exchangerate_host's recorded answer would vouch for
    the three-day gap in frankfurter's rows and price the Tuesday and
    Wednesday. Kept apart, frankfurter recorded nothing and
    exchangerate_host's own publications sit ten days apart, so only the
    publication days themselves are priced — the same answer
    `resolve_rate`'s offline path gives.
    """
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date, rate_vendor "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'MMM' "
        "ORDER BY effective_date"
    ).fetchall()
    assert [(str(r[0]), str(r[1]), r[2]) for r in rows] == [
        ("2025-12-29", "2025-12-29", "exchangerate_host"),
        ("2026-01-05", "2026-01-05", "frankfurter"),
        ("2026-01-08", "2026-01-08", "frankfurter"),
    ]


@pytest.mark.slow
def test_a_providers_last_publication_proves_no_closure_after_it(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """A covered day past a provider's final row has no bracket, so it stays unpriced.

    The Tuesday is a closure frankfurter proves (Monday and Wednesday bracket
    it inside its answer). Thursday and Friday are inside that answer too, but
    no frankfurter row follows them — `resolve_rate`'s offline path needs one —
    so only exchangerate_host's own publication prices the next week.
    """
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date, rate_vendor "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'NNN' "
        "ORDER BY effective_date"
    ).fetchall()
    assert [(str(r[0]), str(r[1]), r[2]) for r in rows] == [
        ("2026-01-05", "2026-01-05", "frankfurter"),
        ("2026-01-06", "2026-01-05", "frankfurter"),
        ("2026-01-07", "2026-01-07", "frankfurter"),
        ("2026-01-14", "2026-01-14", "exchangerate_host"),
    ]


@pytest.mark.slow
def test_a_gap_wider_than_a_market_closure_carries_only_its_weekend(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """Eleven days between publications is not a closure, so the weekdays go unpriced.

    The weekend straight after the Friday still carries it — no reference rate
    is published on a weekend, whatever follows — which is the hop
    `resolve_rate` takes from the calendar alone.
    """
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'KKK' "
        "ORDER BY effective_date"
    ).fetchall()
    assert [(str(r[0]), str(r[1])) for r in rows] == [
        ("2026-01-09", "2026-01-09"),
        ("2026-01-10", "2026-01-09"),
        ("2026-01-11", "2026-01-09"),
        ("2026-01-20", "2026-01-20"),
    ]


@pytest.mark.slow
def test_identity_rows_span_the_balance_spine_domain(
    fct_exchange_rates_daily_db: Database,
) -> None:
    rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, published_date, rate, rate_source, rate_vendor, days_since_published "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'DDD' AND to_currency = 'DDD' "
        "ORDER BY effective_date"
    ).fetchall()
    assert len(rows) == 14
    assert str(rows[0][0]) == "2026-01-01"
    assert str(rows[-1][0]) == "2026-01-14"
    for r in rows:
        assert r[0] == r[1]
        assert float(r[2]) == pytest.approx(1.0)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
        assert r[3] == "identity"
        # An identity price is definitional, not sourced from a named feed.
        assert r[4] is None
        assert r[5] == 0


@pytest.mark.slow
def test_identity_rows_cover_a_balance_currency_not_on_dim_accounts(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """A currency retained only on a balance observation still gets an identity row.

    acct_currency_drift's dim_accounts.currency_code resolves to EUR (its
    most-recently-extracted balance), but its Jan 2 observation retained GBP
    -- and core.fct_balances_daily carries GBP forward through Jan 9, before
    the EUR observation supersedes it. If identity_currencies read only
    core.dim_accounts, GBP would get no identity row at all and those days
    would fail to convert.
    """
    gbp_rows = fct_exchange_rates_daily_db.execute(
        "SELECT effective_date, rate, rate_source, rate_vendor "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'GBP' AND to_currency = 'GBP' "
        "ORDER BY effective_date"
    ).fetchall()
    assert len(gbp_rows) > 0, (
        "GBP is retained on a balance observation but has no identity row"
    )
    for r in gbp_rows:
        assert float(r[1]) == pytest.approx(1.0)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
        assert r[2] == "identity"
        assert r[3] is None
    # The GBP-carrying window on acct_currency_drift, before EUR supersedes it.
    assert str(gbp_rows[0][0]) == "2026-01-01"
    assert str(gbp_rows[-1][0]) == "2026-01-14"

    # EUR -- the account's dim_accounts.currency_code -- still gets its own
    # identity row too; this fix adds a union, it does not replace the arm.
    eur_row = fct_exchange_rates_daily_db.execute(
        "SELECT rate, rate_source, rate_vendor FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'EUR' AND to_currency = 'EUR' AND effective_date = '2026-01-10'"
    ).fetchone()
    assert eur_row is not None
    assert float(eur_row[0]) == pytest.approx(1.0)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
    assert eur_row[1] == "identity"
    assert eur_row[2] is None


@pytest.mark.slow
def test_two_providers_on_one_day_resolve_by_freshest_write(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """provider_obs's own tie-break, independent of core.fct_exchange_rates's.

    A regression here would not just pick the wrong rate -- it would let two
    provider rows for one (from_currency, to_currency, rate_date) survive
    into provider_filled's join, emitting two rows for one
    (from_currency, to_currency, effective_date) grain key. test_grain_is_unique
    below exists to catch exactly that, but only if a fixture ever reaches the
    colliding-provider branch.
    """
    row = fct_exchange_rates_daily_db.execute(
        "SELECT rate, rate_source, rate_vendor FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'USD' AND to_currency = 'EEE' AND effective_date = '2026-01-05'"
    ).fetchone()
    assert row is not None
    assert float(row[0]) == pytest.approx(3.1000)  # type: ignore[reportUnknownArgumentType]  # pytest.approx stubs incomplete
    assert row[1] == "provider"
    assert row[2] == "exchangerate_host"


@pytest.mark.slow
def test_a_null_balance_row_leaves_the_identity_domain_unchanged(
    fct_exchange_rates_daily_db: Database,
) -> None:
    """An unanchored account's NULL spine rows neither break nor widen the rate spine."""
    # Hand-derived: first evidence is the 01-07 transaction; the spine runs to the
    # newest evidence date in the profile, the 01-14 balance observation.
    null_rows = fct_exchange_rates_daily_db.execute(
        "SELECT CAST(balance_date AS VARCHAR), balance, is_observed, in_net_worth "
        "FROM core.fct_balances_daily WHERE account_id = 'acct_unanchored' "
        "ORDER BY balance_date"
    ).fetchall()
    assert [r[0] for r in null_rows] == [f"2026-01-{day:02d}" for day in range(7, 15)]
    assert all(r[1:] == (None, False, True) for r in null_rows)
    bounds = fct_exchange_rates_daily_db.execute(
        "SELECT MIN(effective_date), MAX(effective_date), COUNT(*) "
        "FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'DDD' AND to_currency = 'DDD'"
    ).fetchone()
    assert bounds is not None
    assert (str(bounds[0]), str(bounds[1]), bounds[2]) == (
        "2026-01-01",
        "2026-01-14",
        14,
    )


@pytest.mark.slow
def test_grain_is_unique(fct_exchange_rates_daily_db: Database) -> None:
    row = fct_exchange_rates_daily_db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT (from_currency, to_currency, effective_date)) "
        "FROM core.fct_exchange_rates_daily"
    ).fetchone()
    assert row is not None
    total, distinct = row
    assert total == distinct
