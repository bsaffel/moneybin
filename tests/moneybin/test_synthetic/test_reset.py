"""Tests for the shared synthetic-reset helper."""

import pytest

from moneybin.database import Database
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.synthetic.reset import (
    DEMO_ACTOR,
    GENERATOR_WRITTEN_TABLES,
    RESET_DELETIONS,
    has_any_user_content,
    has_non_synthetic_data,
    profile_kind,
    reset_synthetic_rows,
)
from moneybin.tables import AUDIT_LOG, UTC_UPGRADE_PROVENANCE
from tests.moneybin.db_helpers import ensure_category, name_account

_INSERT = (
    "INSERT INTO raw.tabular_transactions "
    "(transaction_id, source_account_key, transaction_date, amount, "
    "source_file, source_type, source_origin, import_id) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)


@pytest.fixture(autouse=True)
def _bootstrap_settings_audit(db: Database) -> None:
    """Restore bootstrap provenance omitted by the shared audit-count fixture."""
    ProfileSettingsRepo(db).set_reporting_timezone("UTC", actor="database.init")


@pytest.mark.unit
def test_fresh_utc_provenance_is_reproducible_bootstrap_state(db: Database) -> None:
    assert db.execute(
        f"SELECT contract_version, rules FROM {UTC_UPGRADE_PROVENANCE.full_name}"  # noqa: S608  # fixed TableRef
    ).fetchall() == [(2, "[]")]
    assert has_any_user_content(db) is False
    assert has_non_synthetic_data(db) is False


@pytest.mark.unit
@pytest.mark.parametrize(
    "rules",
    [
        '[{"schema":"app","table":"profile_settings","column":"updated_at",'
        '"writer_era":"utc-naive","recorded_from":"2025-01-01T00:00:00Z",'
        '"recorded_until":"2026-01-01T00:00:00Z","zone":"UTC"}]',
        "{}",
        "null",
    ],
    ids=["historical-rule", "object", "null"],
)
def test_historical_or_malformed_utc_provenance_blocks_reset(
    db: Database, rules: str
) -> None:
    db.execute(
        f"UPDATE {UTC_UPGRADE_PROVENANCE.full_name} SET rules = ?",  # noqa: S608  # fixed TableRef; test historical/corrupt evidence
        [rules],
    )
    assert has_any_user_content(db) is True
    assert has_non_synthetic_data(db) is True


@pytest.mark.parametrize("setting", ["zone", "home", "targets", "explicit-utc"])
def test_profile_settings_user_choices_block_both_reset_guards(
    db: Database, setting: str
) -> None:
    repo = ProfileSettingsRepo(db)
    if setting == "zone":
        repo.set_reporting_timezone("America/New_York", actor="cli")
    elif setting == "home":
        repo.set_home_currency("USD", actor="cli")
    elif setting == "targets":
        repo.set_display_currency_targets(["EUR"], actor="cli")
    else:
        repo.set_reporting_timezone("UTC", actor="cli")
    assert has_any_user_content(db) is True
    assert has_non_synthetic_data(db) is True


def test_the_home_currency_the_demo_sets_is_not_the_users(db: Database) -> None:
    repo = ProfileSettingsRepo(db)
    repo.set_home_currency("USD", actor=DEMO_ACTOR)
    assert has_any_user_content(db) is False
    assert has_non_synthetic_data(db) is False

    repo.set_home_currency("EUR", actor="cli")
    assert has_any_user_content(db) is True
    assert has_non_synthetic_data(db) is True


@pytest.mark.parametrize("provenance", ["missing", "unknown-actor", "stale-image"])
def test_bootstrap_settings_without_matching_provenance_block_reset(
    db: Database, provenance: str
) -> None:
    if provenance == "missing":
        db.execute(f"DELETE FROM {AUDIT_LOG.full_name}")  # noqa: S608  # fixed TableRef in corruption fixture
    elif provenance == "unknown-actor":
        db.execute(f"UPDATE {AUDIT_LOG.full_name} SET actor = 'unknown'")  # noqa: S608  # fixed TableRef in corruption fixture
    else:
        db.execute(f"UPDATE {AUDIT_LOG.full_name} SET after_value = '{{}}'")  # noqa: S608  # fixed TableRef in corruption fixture
    assert has_any_user_content(db) is True
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_reset_synthetic_rows_deletes_only_synthetic(db: Database) -> None:
    # One generator-created row (synthetic:// source_file) and one real import.
    db.execute(
        _INSERT,
        [
            "t1",
            "acct",
            "2025-01-01",
            "10.00",
            "synthetic://basic/42/csv",
            "csv",
            "syn",
            "imp1",
        ],
    )
    db.execute(
        _INSERT,
        ["t2", "acct", "2025-01-01", "20.00", "user-upload.csv", "csv", "user", "imp2"],
    )

    reset_synthetic_rows(db)

    rows = db.execute(
        "SELECT transaction_id FROM raw.tabular_transactions ORDER BY transaction_id"
    ).fetchall()
    assert rows == [("t2",)]


@pytest.mark.unit
def test_reset_deletions_allowlist_is_synthetic_scoped() -> None:
    # Every non-ground_truth deletion is scoped to synthetic:// source files, so
    # the helper can never touch a real user import.
    for table, where in RESET_DELETIONS.items():
        if table.endswith("ground_truth"):
            continue
        assert "synthetic://" in where, f"{table} deletion is not synthetic-scoped"


@pytest.mark.unit
def test_reset_deletions_never_touch_audited_app_tables() -> None:
    # Audited app.* tables (Invariant 10) may only be mutated through their
    # *Repo. The demo preset rebuilds its database instead of deleting these.
    for table in RESET_DELETIONS:
        assert not table.startswith("app."), f"{table} must not be raw-deleted"


@pytest.mark.unit
def test_has_non_synthetic_data_ignores_synthetic_rows(db: Database) -> None:
    db.execute(
        _INSERT,
        [
            "s1",
            "acct",
            "2025-01-01",
            "10.00",
            "synthetic://basic/42/csv",
            "csv",
            "syn",
            "imp1",
        ],
    )
    assert has_non_synthetic_data(db) is False


@pytest.mark.unit
def test_has_non_synthetic_data_detects_real_tabular(db: Database) -> None:
    db.execute(
        _INSERT,
        ["r1", "acct", "2025-01-01", "10.00", "user-upload.csv", "csv", "user", "imp1"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_plaid(db: Database) -> None:
    # Plaid rows are never generator-created — any row means real data.
    db.execute(
        "INSERT INTO raw.plaid_transactions "
        "(transaction_id, source_account_key, transaction_date, amount, source_file, source_origin) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        ["p1", "acct", "2025-01-01", "10.00", "sync_1", "item1"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_balance_only_state(db: Database) -> None:
    # Real financial state can exist as balances/assertions with no transactions.
    db.execute(
        "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "
        "VALUES (?, ?, ?)",
        ["acct", "2025-01-01", "100.00"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_gsheet_seeds(db: Database) -> None:
    # Live gsheet-sourced rows land in raw.gsheet_seeds (never generator-written).
    db.execute(
        "INSERT INTO raw.gsheet_seeds "
        "(connection_id, spreadsheet_id, sheet_gid, row_number, row_hash, data, import_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        ["c1", "sheet1", 0, 1, "h1", "{}", "imp1"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_pdf_seeds(db: Database) -> None:
    # A PDF import is real data even though the table carries a `source_file`
    # column — the generator never writes it, so any row counts.
    db.execute(
        "INSERT INTO raw.pdf_seeds "
        "(alias, row_hash, data, source_file, import_id) VALUES (?, ?, ?, ?, ?)",
        ["statements", "pdf_h1", "{}", "statement.pdf", "imp1"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_manual_investment_transactions(
    db: Database,
) -> None:
    db.execute(
        "INSERT INTO raw.manual_investment_transactions "
        "(source_transaction_id, import_id, account_id, type, trade_date, created_by) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        ["manual_abc123", "imp1", "acct", "buy", "2025-01-01", "cli"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_guards_raw_tables_it_has_never_heard_of(
    db: Database,
) -> None:
    # The structural guarantee. The guard reads the live catalog and treats any
    # raw table outside the generator's own closed write-set as real data, so a
    # NEW import source is protected the day it lands — nobody has to remember to
    # add it here. `pdf_seeds` and `manual_investment_transactions` were both
    # missed exactly because the old guard enumerated the opposite (open) set.
    db.execute("CREATE TABLE raw.some_future_import_source (id VARCHAR)")
    db.execute("INSERT INTO raw.some_future_import_source VALUES ('r1')")
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_securities_on_a_demo_profile(
    db: Database,
) -> None:
    # The `ours` path (generator_made=True) routes through has_non_synthetic_data.
    # Demo makes itself the default profile, so a user WILL accumulate real state
    # in it — and a securities catalog needs no transaction behind it. The demo
    # pipeline never writes app.securities, so it can only be the user's.
    db.execute("CREATE SCHEMA IF NOT EXISTS synthetic")
    db.execute("CREATE TABLE IF NOT EXISTS synthetic.ground_truth (id VARCHAR)")
    db.execute(
        "INSERT INTO app.securities (security_id, name, security_type) "
        "VALUES (?, ?, ?)",
        ["sec_1", "Vanguard S&P 500 ETF", "etf"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_ignores_seeded_synthetic_merchants(
    db: Database,
) -> None:
    # The merchant seeder writes app.user_merchants so the categorization engine can
    # match generated data. Those rows are OURS — reading them as user data would
    # make demo refuse to rebuild its own profile on every second run.
    db.execute(
        "INSERT INTO app.user_merchants "
        "(merchant_id, raw_pattern, match_type, canonical_name, created_by) "
        "VALUES (?, ?, ?, ?, ?)",
        ["m1", "GREAT CLIPS", "contains", "Great Clips", "synthetic"],
    )
    assert has_non_synthetic_data(db) is False


@pytest.mark.unit
def test_has_non_synthetic_data_detects_a_user_authored_merchant(
    db: Database,
) -> None:
    # ...but a merchant the USER authored inside the demo profile is theirs, and a
    # rebuild would destroy it. This is why the seeded rows are stamped with a
    # distinct provenance instead of the table being excluded wholesale.
    db.execute(
        "INSERT INTO app.user_merchants "
        "(merchant_id, raw_pattern, match_type, canonical_name, created_by) "
        "VALUES (?, ?, ?, ?, ?)",
        ["m2", "MY CORNER STORE", "contains", "My Corner Store", "user"],
    )
    assert has_non_synthetic_data(db) is True


def _name_a_generated_account(db: Database) -> None:
    db.execute(
        """
        INSERT INTO app.account_links (
            link_id, account_id, ref_kind, ref_value, source_type,
            source_origin, status, decided_by, decided_at
        ) VALUES ('synthetic-ACC1', 'ACC1', 'source_native', 'ACC1', 'ofx',
                  'synthetic', 'accepted', 'auto', CURRENT_TIMESTAMP)
        """
    )
    name_account(db, "ACC1", "Northbank Checking")
    AccountNameReviewsRepo(db).open("ACC1", actor="test")


@pytest.mark.unit
def test_has_non_synthetic_data_ignores_names_given_to_generated_accounts(
    db: Database,
) -> None:
    """A refresh names the demo's accounts; that must not block a rebuild."""
    _name_a_generated_account(db)
    assert has_non_synthetic_data(db) is False


@pytest.mark.unit
def test_has_non_synthetic_data_detects_a_renamed_generated_account(
    db: Database,
) -> None:
    _name_a_generated_account(db)
    AccountNamesRepo(db).rename("ACC1", "Everyday Spending", actor="test")
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_a_named_real_account(db: Database) -> None:
    name_account(db, "REAL1", "Northbank Checking")
    assert has_non_synthetic_data(db) is True


@pytest.mark.unit
def test_has_non_synthetic_data_detects_budgets_on_a_demo_profile(
    db: Database,
) -> None:
    # Same class as securities — the structural point is that enumerating the app
    # tables that count would go stale exactly the way the raw allowlist did.
    db.execute(
        """
        INSERT INTO app.budgets (budget_id, category_id, monthly_amount, start_month)
        VALUES (?, ?, ?, ?)
        """,
        ["bud_1", ensure_category(db, "Dining"), "500.00", "2025-01"],
    )
    assert has_non_synthetic_data(db) is True


@pytest.mark.integration
def test_generator_output_is_invisible_to_the_real_data_guard(db: Database) -> None:
    # The inverse of the guarantee above, driven through the real writer. Every
    # table the generator writes must read as synthetic — if it ever starts
    # writing a raw table outside GENERATOR_WRITTEN_TABLES, the guard would call
    # demo's own output "real data" and refuse to rebuild the demo profile.
    from moneybin.synthetic.engine import GeneratorEngine
    from moneybin.synthetic.writer import SyntheticWriter

    generated = GeneratorEngine("basic", seed=42, years=1).generate()
    SyntheticWriter(db).write(generated)

    assert has_non_synthetic_data(db) is False


@pytest.mark.unit
def test_has_any_user_content_is_false_for_a_fresh_database(db: Database) -> None:
    # The invariant the not-ours guard rests on: a freshly-initialized profile has
    # no user content; known bootstrap settings carry matching audit evidence.
    # Any new initialization state must be classified deliberately —
    # otherwise `moneybin demo` would refuse to build on a bare `db init` profile.
    assert has_any_user_content(db) is False


@pytest.mark.unit
def test_has_any_user_content_detects_securities(db: Database) -> None:
    # app.securities is user-authored and needs no transaction behind it — the gap
    # that `has_non_synthetic_data`'s raw-only scan could never see.
    db.execute(
        "INSERT INTO app.securities (security_id, name, security_type) "
        "VALUES (?, ?, ?)",
        ["sec_1", "Vanguard S&P 500 ETF", "etf"],
    )
    assert has_any_user_content(db) is True


@pytest.mark.unit
def test_has_any_user_content_detects_app_tables_with_no_raw_rows(
    db: Database,
) -> None:
    # The structural point: budgets are user-authored state with no raw row behind
    # them. Enumerating the app tables that count would go stale exactly the way
    # the raw allowlist did, so the not-ours guard counts any row at all.
    db.execute(
        """
        INSERT INTO app.budgets (budget_id, category_id, monthly_amount, start_month)
        VALUES (?, ?, ?, ?)
        """,
        ["bud_1", ensure_category(db, "Dining"), "500.00", "2025-01"],
    )
    assert has_any_user_content(db) is True


@pytest.mark.unit
def test_generator_written_tables_forbid_null_source_file(db: Database) -> None:
    # The `NOT (source_file LIKE 'synthetic://%')` predicate reads NULL — not TRUE —
    # for a NULL source_file, which would hide a real row from the guard. NOT NULL
    # on these tables is what makes that unreachable; assert it stays that way.
    rows = db.execute(
        "SELECT table_name FROM information_schema.columns "
        "WHERE table_schema = 'raw' AND column_name = 'source_file' "
        "AND is_nullable = 'YES'"
    ).fetchall()
    nullable = {f"raw.{r[0]}" for r in rows}
    assert nullable.isdisjoint(GENERATOR_WRITTEN_TABLES)


def _insert_transaction(db: Database, transaction_id: str, source_file: str) -> None:
    db.execute(
        _INSERT,
        [transaction_id, "k", "2025-01-01", "-5.00", source_file, "csv", "o", "i"],
    )


def test_profile_kind_of_an_empty_profile_is_personal(db: Database) -> None:
    assert profile_kind(db) == "personal"


def test_profile_kind_follows_where_the_records_came_from(db: Database) -> None:
    _insert_transaction(db, "s1", "synthetic://basic/42/checking")
    assert profile_kind(db) == "sample"

    _insert_transaction(db, "r1", "/statements/checking.csv")
    assert profile_kind(db) == "mixed"

    reset_synthetic_rows(db)
    assert profile_kind(db) == "personal"


def test_profile_kind_counts_records_outside_the_generator_tables(
    db: Database,
) -> None:
    _insert_transaction(db, "s1", "synthetic://basic/42/checking")
    db.execute(
        "INSERT INTO raw.manual_transactions "
        "(source_transaction_id, import_id, account_id, transaction_date, "
        "amount, description, created_by) "
        "VALUES ('manual_1', 'i', 'a', DATE '2025-01-01', -5.00, 'Coffee', 'cli')"
    )
    assert profile_kind(db) == "mixed"


def test_settings_and_market_quotes_leave_a_sample_profile_sample(
    db: Database,
) -> None:
    _insert_transaction(db, "s1", "synthetic://basic/42/checking")
    ProfileSettingsRepo(db).set_home_currency("USD", actor="cli")
    db.execute(
        "INSERT INTO raw.exchange_rates "
        "(from_currency, to_currency, rate_date, rate, source_type, loaded_at) "
        "VALUES ('EUR', 'USD', DATE '2025-01-02', 1.10, 'frankfurter', NOW())"
    )
    assert profile_kind(db) == "sample"
