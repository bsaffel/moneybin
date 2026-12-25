# tests/moneybin/test_services/test_account_service.py
"""Tests for AccountService, soft-validation classifier, and canonical lists."""

# Persistence assertions read back via AccountService._load_settings (the
# service owns app.account_settings reads after the Invariant 10 migration).
# pyright: reportPrivateUsage=false
from __future__ import annotations

import json
from collections.abc import Generator
from datetime import date
from decimal import Decimal
from typing import Any, Literal
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.extractors.account_identity import UNNAMED_ACCOUNT_LABEL
from moneybin.investments.source_overlap import SourceEvidence
from moneybin.metrics.registry import ACCOUNT_REFERENCES_TOTAL
from moneybin.privacy.payloads.accounts import AccountListPayload
from moneybin.protocol.envelope import build_envelope
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.services.account_service import (
    CLEAR,
    PLAID_CANONICAL_HOLDER_CATEGORIES,
    PLAID_CANONICAL_SUBTYPES,
    AccountNotFoundError,
    AccountService,
    AccountSettings,
    is_canonical_holder_category,
    is_canonical_subtype,
    suggest_holder_category,
    suggest_subtype,
)
from moneybin.services.mutation_context import operation
from moneybin.services.profile_settings_service import ProfileSettingsService
from moneybin.tables import ACCOUNT_SETTINGS
from tests.moneybin.db_helpers import (
    create_core_tables,
    create_core_tables_raw,
    link_dim_accounts,
    name_account,
)


@pytest.fixture(autouse=True)
def restate(mocker: MockerFixture) -> MagicMock:
    """Record post-write restates instead of running them.

    ``test_db`` builds core tables but no SQLMesh state, so a real restate would
    reach for a 'prod' environment that never exists here. A test that pins which
    writes restate requests this fixture by name.
    """
    return mocker.patch("moneybin.services.restate.restate_after_write")


@pytest.fixture()
def live_restate(mocker: MockerFixture, restate: MagicMock) -> None:
    """Exercise the real post-commit failure path against a built warehouse seam."""
    mocker.stop(restate)
    mocker.patch("moneybin.services.restate.has_prod_environment", return_value=True)


def _assert_restated_settings(restate: MagicMock, db: Database) -> None:
    restate.assert_called_once_with(db, [ACCOUNT_SETTINGS], committed_change="setting")


class TestSubtypeClassifier:
    """Tests for Plaid subtype canonical list and soft-validation helpers."""

    @pytest.mark.unit
    def test_canonical_subtypes_present(self) -> None:
        assert "checking" in PLAID_CANONICAL_SUBTYPES
        assert "savings" in PLAID_CANONICAL_SUBTYPES
        assert "credit card" in PLAID_CANONICAL_SUBTYPES
        assert "mortgage" in PLAID_CANONICAL_SUBTYPES

    @pytest.mark.unit
    def test_is_canonical_true_for_known(self) -> None:
        assert is_canonical_subtype("checking") is True

    @pytest.mark.unit
    def test_is_canonical_false_for_unknown(self) -> None:
        assert is_canonical_subtype("chequing") is False

    @pytest.mark.unit
    def test_is_canonical_case_insensitive(self) -> None:
        assert is_canonical_subtype("CHECKING") is True

    @pytest.mark.unit
    def test_suggest_near_miss(self) -> None:
        assert suggest_subtype("chequing") == "checking"

    @pytest.mark.unit
    def test_suggest_returns_none_for_far_miss(self) -> None:
        assert suggest_subtype("xyz_garbage") is None


class TestHolderCategoryClassifier:
    """Tests for holder-category canonical set and soft-validation helpers."""

    @pytest.mark.unit
    def test_canonical_set(self) -> None:
        assert PLAID_CANONICAL_HOLDER_CATEGORIES == frozenset({
            "personal",
            "business",
            "joint",
        })

    @pytest.mark.unit
    def test_is_canonical(self) -> None:
        assert is_canonical_holder_category("personal") is True
        assert is_canonical_holder_category("corporate") is False

    @pytest.mark.unit
    def test_suggest_near_miss(self) -> None:
        assert suggest_holder_category("persoanl") == "personal"


@pytest.fixture()
def account_db(db: Database) -> Database:
    """Return a Database with core + raw tables and test data seeded."""
    conn = db.conn
    create_core_tables_raw(conn)

    # Insert test accounts — use named columns so DDL-added defaults apply to
    # Phase-2 columns (account_name, archived, etc.) without breaking this fixture.
    conn.execute("""
        INSERT INTO core.dim_accounts
            (account_id, routing_number, account_type, institution_name,
             institution_fid, source_type, source_file, extracted_at,
             loaded_at, updated_at)
        VALUES
        ('ACC001', '111000025', 'CHECKING', 'Test Bank', '1234', 'ofx',
         'test.qfx', '2025-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
        ('ACC002', '222000050', 'SAVINGS', 'Other Bank', '5678', 'ofx',
         'other.qfx', '2025-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    """)  # test input, not executing SQL

    # Insert test balances
    conn.execute("""
        INSERT INTO raw.ofx_balances
            (account_id, statement_start_date, statement_end_date, ledger_balance,
             ledger_balance_date, available_balance, source_file,
             extracted_at, loaded_at, import_id, source_type,
             statement_start_source_date, statement_end_source_date, ledger_balance_source_date)
        VALUES
        ('ACC001', '2025-06-01', '2025-06-30', 5000.00, '2025-06-30',
         4800.00, 'test.qfx', '2025-01-24', CURRENT_TIMESTAMP, NULL, 'ofx',
         DATE '2025-06-01', DATE '2025-06-30', DATE '2025-06-30'),
        ('ACC002', '2025-06-01', '2025-06-30', 15000.00, '2025-06-30',
         15000.00, 'other.qfx', '2025-01-24', CURRENT_TIMESTAMP, NULL, 'ofx',
         DATE '2025-06-01', DATE '2025-06-30', DATE '2025-06-30')
    """)  # test input, not executing SQL

    return db


class TestListAccounts:
    """Tests for AccountService.list_accounts()."""

    @pytest.mark.unit
    def test_returns_account_list_payload(self, account_db: Database) -> None:
        service = AccountService(account_db)
        result = service.list_accounts()
        assert isinstance(result, AccountListPayload)
        assert len(result.rows) == 2

    @pytest.mark.unit
    def test_accounts_ordered_by_institution(self, account_db: Database) -> None:
        service = AccountService(account_db)
        result = service.list_accounts()
        names = [str(a.institution_name) for a in result.rows]
        assert names == sorted(names)

    @pytest.mark.unit
    def test_account_fields(self, account_db: Database) -> None:
        service = AccountService(account_db)
        result = service.list_accounts()
        acct = result.rows[0]
        assert acct.account_id in ("ACC001", "ACC002")
        assert acct.account_type in ("CHECKING", "SAVINGS")

    @pytest.mark.unit
    def test_envelope_sensitivity_medium(self, account_db: Database) -> None:
        # Default list returns medium sensitivity since it includes account metadata.
        service = AccountService(account_db)
        result = service.list_accounts()
        envelope = build_envelope(
            data=result,
            sensitivity="medium",
            actions=[
                "Use accounts_balances for current balances",
                "Use reports_spending with a category filter to drill in by account",
            ],
        )
        d = envelope.to_dict()
        assert d["summary"]["sensitivity"] == "medium"
        # total_count=1 because AccountListPayload is a single dataclass (no bare list)
        # returned_count = len(rows) = 2 via _count_typed_payload
        assert d["summary"]["total_count"] == 2
        actions: list[str] = d["actions"]
        assert len(actions) > 0


class TestPreV063SchemaToleranceOnReadOnlyOpen:
    """A read-only open must tolerate core.dim_accounts predating archived_at.

    ``Database.__init__``'s ``read_only=True`` branch skips schema init,
    migrations, and SQLMesh model materialization entirely -- so an existing
    profile whose ``core.dim_accounts`` was materialized before this column
    existed hits this path on every ``moneybin accounts list`` / ``accounts
    get`` until something else (``transform apply``, ``refresh``, or an
    ``mcp serve`` boot self-heal) rebuilds the model. Neither read-only NOR
    write-mode ``Database.__init__`` ever materializes SQLMesh models
    automatically, so this is not a transient window -- an unconditional
    ``SELECT archived_at`` would raise a raw ``duckdb.BinderException``
    before any of those recovery paths ran.
    """

    @pytest.fixture()
    def pre_v063_ro_db(
        self, db: Database, mock_secret_store: MagicMock
    ) -> Generator[Database, None, None]:
        """A real read-only Database reopened over a dim_accounts missing archived_at."""
        create_core_tables_raw(db.conn)
        db.execute("ALTER TABLE core.dim_accounts DROP COLUMN archived_at")
        db.execute(
            "INSERT INTO core.dim_accounts "
            "(account_id, account_name, archived) "
            "VALUES ('acct_pre_v063', 'Pre-V063 Account', FALSE)"
        )
        db_path = db.path
        db.close()
        ro_db = Database(db_path, secret_store=mock_secret_store, read_only=True)
        yield ro_db
        ro_db.close()

    @pytest.mark.unit
    def test_list_accounts_succeeds(self, pre_v063_ro_db: Database) -> None:
        result = AccountService(pre_v063_ro_db).list_accounts()
        assert len(result.rows) == 1
        assert result.rows[0].account_id == "acct_pre_v063"
        assert result.rows[0].archived_at is None

    @pytest.mark.unit
    def test_get_account_succeeds(self, pre_v063_ro_db: Database) -> None:
        detail = AccountService(pre_v063_ro_db).get_account("acct_pre_v063")
        assert detail is not None
        assert detail.archived_at is None


class TestPreV063SchemaToleranceOnAccountSettingsWrite:
    """A write-mode open must tolerate account_settings predating archived_at.

    Codex PR #596 P2 (thread ``PRRT_kwDOPjlNiM6h1iuP``, anchored
    ``account_service.py:430``). Unlike the read-only ``dim_accounts`` case
    above, ``Database.__init__``
    calls ``init_schemas()`` (``CREATE TABLE IF NOT EXISTS``, a no-op on an
    existing table) unconditionally in EVERY open, before the explicit
    ``no_auto_upgrade`` gate decides whether pending migrations run at all --
    so a profile opened with ``no_auto_upgrade=True`` never gets V063 applied,
    not just transiently until the next migration run.
    """

    @pytest.fixture()
    def pre_v063_rw_db(
        self, test_db: Database, mock_secret_store: MagicMock
    ) -> Generator[Database, None, None]:
        """A real write-mode Database reopened over account_settings missing archived_at."""
        test_db.execute("ALTER TABLE app.account_settings DROP COLUMN archived_at")
        db_path = test_db.path
        test_db.close()
        rw_db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        yield rw_db
        rw_db.close()

    @pytest.mark.unit
    def test_load_settings_succeeds(self, pre_v063_rw_db: Database) -> None:
        repo = AccountSettingsRepo(pre_v063_rw_db)
        repo.set(
            account_id="acct_a",
            official_name=None,
            last_four=None,
            account_subtype=None,
            holder_category=None,
            currency_code=None,
            credit_limit=None,
            archived=False,
            archived_at=None,
            include_in_net_worth=True,
            default_cost_basis_method=None,
            investment_source_type=None,
            investment_source_type_changed_at=None,
            archived_changed_at=None,
            currency_code_changed_at=None,
            default_cost_basis_method_changed_at=None,
            actor="cli",
        )
        loaded = AccountService(pre_v063_rw_db)._load_settings("acct_a")
        assert loaded is not None
        assert loaded.archived_at is None

    @pytest.mark.unit
    def test_settings_update_succeeds(self, pre_v063_rw_db: Database) -> None:
        """The full `accounts set` path -- Codex's exact reported entry point.

        `_load_or_default` reaches `_load_settings` before the write, and the
        write itself flows through `AccountSettingsRepo.set`.
        """
        svc = AccountService(pre_v063_rw_db)
        settings, warnings = svc.settings_update(
            "acct_a", actor="cli", account_name="Renamed"
        )
        assert settings.account_name == "Renamed"
        assert warnings == []

    @pytest.mark.unit
    def test_settings_update_archive_reports_persisted_state(
        self, pre_v063_rw_db: Database
    ) -> None:
        """archived_at in the response must match what was actually written.

        claude[bot]'s review of PR #596 commit ``036ee53d`` (review body,
        anchored ``account_service.py:858``, no inline thread -- GitHub
        rejected that anchor as outside the diff's commentable range): on
        this exact catalog shape, ``AccountSettingsRepo.set()`` has no
        ``archived_at`` column to write into and silently drops it, but
        ``settings_update`` built its returned ``AccountSettings`` from
        ``dataclasses.replace(current, archived_at=date.today())`` computed
        BEFORE the write ran -- so the response claimed a stamped date the
        row never received, and a following read reported ``None``. The
        prior test in this class (``test_settings_update_succeeds``) only
        renamed ``account_name`` and never drove an ``archived=True``
        transition, so nothing caught this.
        """
        svc = AccountService(pre_v063_rw_db)
        settings, warnings = svc.settings_update("acct_a", actor="cli", archived=True)
        assert warnings == []
        assert settings.archived is True
        # Never date.today() -- the write path had no column to persist it into.
        assert settings.archived_at is None

        reloaded = svc._load_settings("acct_a")
        assert reloaded is not None
        assert settings.archived_at == reloaded.archived_at


class TestAccountSettingsModel:
    """Tests for AccountSettings dataclass construction and validation."""

    @pytest.mark.unit
    def test_full_construction(self) -> None:
        s = AccountSettings(
            account_id="acct_abc",
            account_name="Checking",
            official_name="PLATINUM CHECKING ACCOUNT",
            last_four="1234",
            account_subtype="checking",
            holder_category="personal",
            currency_code="USD",
            credit_limit=Decimal("5000.00"),
            archived=False,
            include_in_net_worth=True,
        )
        assert s.account_name == "Checking"
        assert s.credit_limit == Decimal("5000.00")
        assert s.account_subtype == "checking"

    @pytest.mark.unit
    def test_account_name_too_long(self) -> None:
        with pytest.raises(ValueError, match="account_name"):
            AccountSettings(account_id="a", account_name="x" * 81)

    @pytest.mark.unit
    def test_last_four_format(self) -> None:
        with pytest.raises(ValueError, match="last_four"):
            AccountSettings(account_id="a", last_four="abcd")
        with pytest.raises(ValueError, match="last_four"):
            AccountSettings(account_id="a", last_four="123")

    @pytest.mark.unit
    def test_currency_code_format(self) -> None:
        with pytest.raises(ValueError, match="currency_code"):
            AccountSettings(account_id="a", currency_code="usd")  # lowercase
        with pytest.raises(ValueError, match="currency_code"):
            AccountSettings(account_id="a", currency_code="USDD")

    @pytest.mark.unit
    def test_credit_limit_non_negative(self) -> None:
        with pytest.raises(ValueError, match="credit_limit"):
            AccountSettings(account_id="a", credit_limit=Decimal("-1.00"))

    @pytest.mark.unit
    def test_official_name_too_long(self) -> None:
        with pytest.raises(ValueError, match="official_name"):
            AccountSettings(account_id="a", official_name="x" * 201)

    @pytest.mark.unit
    def test_subtype_too_long(self) -> None:
        with pytest.raises(ValueError, match="account_subtype"):
            AccountSettings(account_id="a", account_subtype="x" * 33)

    @pytest.mark.unit
    def test_free_text_is_trimmed_before_it_is_stored(self) -> None:
        """Padding here becomes padding inside a rendered account name.

        ``core.dim_accounts`` reads each of these columns with no ``TRIM`` while
        the mint report's Python mirror trims, so one stray space from a caller
        split the announced name from the stored one. Normalizing at this
        boundary is what keeps both readers on the same string.
        """
        s = AccountSettings(
            account_id="acct_abc",
            account_name="  Joint Checking  ",
            official_name="  PLATINUM CHECKING  ",
            account_subtype="  checking  ",
            holder_category="  personal  ",
        )
        assert s.account_name == "Joint Checking"
        assert s.official_name == "PLATINUM CHECKING"
        assert s.account_subtype == "checking"
        assert s.holder_category == "personal"

    @pytest.mark.unit
    def test_whitespace_only_free_text_is_rejected_like_an_empty_string(self) -> None:
        """A blank is not a value. ``""`` already raised; ``"  "`` slipped past.

        The gap mattered because a non-NULL blank wins the model's ``COALESCE``
        outright: the account was named by an empty subtype instead of by the
        one its own source stated.
        """
        with pytest.raises(ValueError, match="account_subtype"):
            AccountSettings(account_id="a", account_subtype="   ")
        with pytest.raises(ValueError, match="account_name"):
            AccountSettings(account_id="a", account_name="   ")


@pytest.fixture()
def test_db(db: Database) -> Database:
    """Test database with all schemas + a seeded dim_accounts row for mutator tests.

    Seeds account_id='acct_a' so mutator tests (rename, archive, etc.) can call
    _assert_account_exists without failing on a missing row.
    """
    create_core_tables(db)
    db.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, account_type, institution_name, source_type)
        VALUES ('acct_a', 'CHECKING', 'Test Bank', 'ofx')
        """
    )
    return db


class TestAccountSettingsLoad:
    """Tests for AccountService._load_settings (app.account_settings read path).

    Audited write coverage (upsert/delete + audit-row pairing) lives in
    tests/moneybin/test_repositories/test_account_settings_repo.py.
    """

    @pytest.mark.unit
    def test_load_returns_none_when_absent(self, test_db: Database) -> None:
        assert AccountService(test_db)._load_settings("acct_missing") is None

    @pytest.mark.unit
    def test_settings_update_then_load(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        svc.settings_update(
            "acct_a", actor="cli", account_name="Checking", last_four="1234"
        )
        loaded = svc._load_settings("acct_a")
        assert loaded is not None
        assert loaded.last_four == "1234"

    @pytest.mark.unit
    def test_a_legacy_blank_value_loads_as_the_absence_it_meant(
        self, test_db: Database
    ) -> None:
        """A blank written before the trim existed must not lock the account.

        `AccountSettings` validates on construction expressly so a row from a
        looser era still reads. Trimming ahead of that validation turned the
        accommodation inside out: `"   "` passed the length check when it was
        written and fails it now, and every settings mutator loads the row
        first, so the account becomes unreadable and unwritable together.
        """
        _seed_blank_settings_row(test_db)
        loaded = AccountService(test_db)._load_settings("acct_a")
        assert loaded is not None
        assert loaded.official_name is None
        assert loaded.account_subtype is None
        assert loaded.holder_category is None

    @pytest.mark.unit
    def test_a_legacy_blank_row_can_still_be_updated(self, test_db: Database) -> None:
        """The break is not read-only; `_load_or_default` gates every mutator."""
        _seed_blank_settings_row(test_db)
        updated, _ = AccountService(test_db).settings_update(
            "acct_a", actor="cli", account_name="Everyday Spending"
        )
        assert updated.account_name == "Everyday Spending"


def _seed_blank_settings_row(db: Database) -> None:
    """Write the whitespace-only row a pre-trim MoneyBin accepted."""
    AccountSettingsRepo(db).set(
        account_id="acct_a",
        official_name="  ",
        last_four=None,
        account_subtype=" ",
        holder_category="\t",
        currency_code=None,
        credit_limit=None,
        archived=False,
        archived_at=None,
        include_in_net_worth=True,
        default_cost_basis_method=None,
        investment_source_type=None,
        investment_source_type_changed_at=None,
        archived_changed_at=None,
        currency_code_changed_at=None,
        default_cost_basis_method_changed_at=None,
        actor="test",
    )


class TestEmptyResults:
    """Tests for service behavior with no data in tables."""

    @pytest.fixture()
    def empty_db(self, db: Database) -> Database:
        create_core_tables_raw(db.conn)
        return db

    @pytest.mark.unit
    def test_list_accounts_empty_db(self, empty_db: Database) -> None:
        service = AccountService(empty_db)
        result = service.list_accounts()
        assert isinstance(result, AccountListPayload)
        assert result.rows == []


class TestAccountServiceMutators:
    """Tests for AccountService mutator methods."""

    @pytest.mark.unit
    def test_rename_inserts(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        result = svc.rename("acct_a", "Checking")
        assert result.account_name == "Checking"

    @pytest.mark.unit
    def test_a_name_cannot_be_cleared(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        svc.rename("acct_a", "Checking")
        with pytest.raises(UserError):
            svc.rename("acct_a", "")
        assert AccountNamesRepo(test_db).current_name("acct_a") == "Checking"

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("typed", "status"), [("Checking", "kept"), ("Household", "renamed")]
    )
    def test_naming_an_account_settles_its_review(
        self, test_db: Database, typed: str, status: str
    ) -> None:
        name_account(test_db, "acct_a", "Checking")
        AccountNameReviewsRepo(test_db).open("acct_a", actor="system")
        AccountService(test_db).settings_update(
            "acct_a", actor="cli", account_name=typed
        )
        assert AccountNameReviewsRepo(test_db).status("acct_a") == status
        assert AccountNamesRepo(test_db).current_name("acct_a") == typed

    @pytest.mark.unit
    def test_include_idempotent(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        svc.set_include_in_net_worth("acct_a", True)
        svc.set_include_in_net_worth("acct_a", True)
        loaded = svc._load_settings("acct_a")
        assert loaded is not None
        assert loaded.include_in_net_worth is True

    @pytest.mark.unit
    def test_archive_does_not_cascade_to_include(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        result = svc.archive("acct_a")
        assert result.archived is True
        # include_in_net_worth is untouched — no cascade.
        assert result.include_in_net_worth is True
        assert result.archived_at == ProfileSettingsService(test_db).today()

    @pytest.mark.unit
    def test_unarchive_clears_archived_at_and_leaves_include_untouched(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        svc.archive("acct_a")
        result = svc.unarchive("acct_a")
        assert result.archived is False
        assert result.archived_at is None
        assert result.include_in_net_worth is True  # never touched

    @pytest.mark.unit
    def test_rearchive_does_not_move_archived_at(self, test_db: Database) -> None:
        """A second archive() while already archived keeps the first date."""
        svc = AccountService(test_db)
        first = svc.archive("acct_a")
        # A no-op re-archive should not restamp the date.
        second = svc.archive("acct_a")
        assert second.archived_at == first.archived_at

    @pytest.mark.unit
    def test_only_an_archive_transition_moves_archived_changed_at(
        self, test_db: Database
    ) -> None:
        """Archive and unarchive stamp it; a re-archive or a rename does not."""
        svc = AccountService(test_db)
        archived = svc.archive("acct_a")
        assert archived.archived_changed_at is not None

        repeated = svc.archive("acct_a")
        renamed, _ = svc.settings_update("acct_a", actor="cli", account_name="Main")
        assert repeated.archived_changed_at == archived.archived_changed_at
        assert renamed.archived_changed_at == archived.archived_changed_at

        restored = svc.unarchive("acct_a")
        assert restored.archived_changed_at is not None
        assert restored.archived_changed_at > archived.archived_changed_at

    @pytest.mark.unit
    def test_settings_update_partial(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a",
            actor="cli",
            account_subtype="checking",
            credit_limit=Decimal("5000.00"),
        )
        assert updated.account_subtype == "checking"
        assert updated.credit_limit == Decimal("5000.00")
        assert warnings == []  # canonical subtype, no warning
        # Verify persisted, not just returned
        loaded = svc._load_settings("acct_a")
        assert loaded is not None
        assert loaded.account_subtype == "checking"
        assert loaded.credit_limit == Decimal("5000.00")
        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    def test_settings_update_clears_with_clear_sentinel(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", credit_limit=Decimal("5000.00"))
        updated, _ = svc.settings_update("acct_a", actor="cli", credit_limit=CLEAR)
        assert updated.credit_limit is None

    @pytest.mark.unit
    def test_settings_update_soft_validation_warning(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a", actor="cli", account_subtype="chequing"
        )
        assert updated.account_subtype == "chequing"  # write succeeded
        assert len(warnings) == 1
        assert warnings[0]["field"] == "account_subtype"
        assert "chequing" in warnings[0]["message"]
        assert warnings[0]["suggestion"] == "checking"
        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    def test_settings_update_holder_category_warning(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a", actor="cli", holder_category="corporate"
        )
        assert updated.holder_category == "corporate"
        assert len(warnings) == 1
        assert warnings[0]["field"] == "holder_category"

    @pytest.mark.unit
    def test_a_padded_canonical_value_warns_about_nothing(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        """The warning has to describe the value that actually gets stored.

        `AccountSettings` trims on construction, so `"  checking  "` is written
        as the canonical `"checking"`. Reading the soft-canonical check off the
        raw caller value instead reports that MoneyBin does not know a subtype
        it just recognized, normalized, and stored.
        """
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a", actor="cli", account_subtype="  checking  "
        )
        assert updated.account_subtype == "checking"
        assert warnings == []
        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    def test_a_padded_unknown_value_is_reported_by_its_stored_spelling(
        self, test_db: Database
    ) -> None:
        """Padding must not reach the message either.

        The warning is the only place a caller learns which spelling was
        doubted, so quoting the untrimmed input points them at a string the
        database does not hold.
        """
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a", actor="cli", holder_category="  corporate  "
        )
        assert updated.holder_category == "corporate"
        assert len(warnings) == 1
        assert warnings[0]["message"] == "'corporate' is not a known holder category"

    @pytest.mark.unit
    def test_settings_update_default_cost_basis_method_persists(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        updated, warnings = svc.settings_update(
            "acct_a", actor="cli", default_cost_basis_method="hifo"
        )
        assert updated.default_cost_basis_method == "hifo"
        assert warnings == []
        loaded = svc._load_settings("acct_a")
        assert loaded is not None
        assert loaded.default_cost_basis_method == "hifo"
        assert loaded.default_cost_basis_method_changed_at is not None
        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    def test_currency_update_stamps_and_restates_account_settings(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        updated, _ = AccountService(test_db).settings_update(
            "acct_a", actor="cli", currency_code="EUR"
        )

        assert updated.currency_code_changed_at is not None
        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "change",
        [
            {"archived": True},
            {"include_in_net_worth": False},
            {"currency_code": "EUR"},
            {"default_cost_basis_method": "hifo"},
            {"investment_source_type": "manual"},
            {"account_type": "depository"},
            {"account_subtype": "checking"},
        ],
        ids=lambda change: next(iter(change)),
    )
    def test_a_setting_a_materialized_model_reads_restates(
        self, test_db: Database, restate: MagicMock, change: dict[str, Any]
    ) -> None:
        """Archive and include toggles restate too: the ledger and net worth read them."""
        AccountService(test_db).settings_update("acct_a", actor="cli", **change)

        _assert_restated_settings(restate, test_db)

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "change",
        [
            {"account_name": "Everyday"},
            {"official_name": "Everyday Checking"},
            {"last_four": "1234"},
            {"holder_category": "personal"},
            {"credit_limit": Decimal("500.00")},
        ],
        ids=lambda change: next(iter(change)),
    )
    def test_a_display_only_setting_does_not_restate(
        self, test_db: Database, restate: MagicMock, change: dict[str, Any]
    ) -> None:
        """Only the core.dim_accounts view reads these, so they cost no rebuild."""
        AccountService(test_db).settings_update("acct_a", actor="cli", **change)

        restate.assert_not_called()

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("field", "value", "stamp"),
        [
            ("currency_code", "EUR", "currency_code_changed_at"),
            (
                "default_cost_basis_method",
                "hifo",
                "default_cost_basis_method_changed_at",
            ),
        ],
    )
    def test_repeating_the_current_ledger_setting_neither_stamps_nor_restates(
        self,
        test_db: Database,
        restate: MagicMock,
        field: str,
        value: str,
        stamp: str,
    ) -> None:
        svc = AccountService(test_db)
        change: dict[str, Any] = {field: value}
        first, _ = svc.settings_update("acct_a", actor="cli", **change)
        restate.reset_mock()

        again, _ = svc.settings_update("acct_a", actor="cli", **change)

        assert getattr(again, stamp) == getattr(first, stamp)
        assert getattr(first, stamp) is not None
        restate.assert_not_called()

    @pytest.mark.unit
    def test_settings_update_default_cost_basis_method_clear_sentinel(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", default_cost_basis_method="fifo")
        updated, _ = svc.settings_update(
            "acct_a", actor="cli", default_cost_basis_method=CLEAR
        )
        assert updated.default_cost_basis_method is None

    @pytest.mark.unit
    def test_settings_update_invalid_default_cost_basis_method_raises_before_db(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        with pytest.raises(UserError, match="Invalid cost-basis method"):
            svc.settings_update("acct_a", actor="cli", default_cost_basis_method="lifo")
        # Rejected before the DB write: no settings row was ever created.
        assert svc._load_settings("acct_a") is None


class TestInvestmentSourceChoice:
    """``investment_source_type`` on ``settings_update`` (investment-source-choice.md)."""

    @pytest.fixture()
    def pre_v069_rw_db(self, test_db: Database) -> Database:
        """Project the already-open UTC fixture onto the pre-V069 catalog."""
        test_db.execute(
            "ALTER TABLE app.account_settings "
            "DROP COLUMN investment_source_type_changed_at"
        )
        test_db.execute(
            "ALTER TABLE app.account_settings DROP COLUMN investment_source_type"
        )
        return test_db

    def test_set_saves_and_stamps_change_time(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        updated, _ = AccountService(test_db).settings_update(
            "acct_a", actor="cli", investment_source_type="manual"
        )

        assert updated.investment_source_type == "manual"
        assert updated.investment_source_type_changed_at is not None
        loaded = AccountService(test_db)._load_settings("acct_a")
        assert loaded is not None
        assert loaded.investment_source_type == "manual"
        assert loaded.investment_source_type_changed_at is not None
        _assert_restated_settings(restate, test_db)

    def test_setting_the_same_source_again_keeps_the_change_time(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        first, _ = svc.settings_update(
            "acct_a", actor="cli", investment_source_type="manual"
        )
        second, _ = svc.settings_update(
            "acct_a", actor="cli", investment_source_type="manual"
        )

        assert second.investment_source_type_changed_at is not None
        assert (
            second.investment_source_type_changed_at
            == first.investment_source_type_changed_at
        )
        restate.assert_called_once()

    def test_clear_advances_the_change_time(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        first, _ = svc.settings_update(
            "acct_a", actor="cli", investment_source_type="plaid"
        )
        cleared, _ = svc.settings_update(
            "acct_a", actor="cli", investment_source_type=CLEAR
        )

        assert cleared.investment_source_type is None
        assert first.investment_source_type_changed_at is not None
        assert cleared.investment_source_type_changed_at is not None
        assert (
            cleared.investment_source_type_changed_at
            >= first.investment_source_type_changed_at
        )
        assert restate.call_count == 2

    def test_clearing_an_unset_source_changes_nothing(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        updated, _ = AccountService(test_db).settings_update(
            "acct_a", actor="cli", investment_source_type=CLEAR
        )

        assert updated.investment_source_type is None
        assert updated.investment_source_type_changed_at is None
        restate.assert_not_called()

    @pytest.mark.parametrize("value", ["ofx", "MANUAL", ""])
    def test_unknown_or_uppercase_source_is_refused(
        self, test_db: Database, restate: MagicMock, value: str
    ) -> None:
        svc = AccountService(test_db)
        with pytest.raises(UserError) as caught:
            svc.settings_update("acct_a", actor="cli", investment_source_type=value)

        assert caught.value.code == "mutation_invalid_input"
        assert "manual, plaid" in str(caught.value)
        assert svc._load_settings("acct_a") is None
        restate.assert_not_called()

    def test_source_choice_on_unmigrated_catalog_is_refused(
        self, pre_v069_rw_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(pre_v069_rw_db)
        with pytest.raises(UserError) as caught:
            svc.settings_update("acct_a", actor="cli", investment_source_type="manual")

        assert caught.value.code == "infra_database_upgrade_required"
        assert svc._load_settings("acct_a") is None
        # Every other settings write keeps working on the same catalog.
        renamed, _ = svc.settings_update("acct_a", actor="cli", account_name="Renamed")
        assert renamed.account_name == "Renamed"
        assert renamed.investment_source_type is None
        restate.assert_not_called()

    @pytest.mark.parametrize("account_type", [None, "investment"])
    def test_source_and_currency_change_restate_account_settings_once(
        self, test_db: Database, restate: MagicMock, account_type: str | None
    ) -> None:
        AccountService(test_db).settings_update(
            "acct_a",
            actor="cli",
            investment_source_type="manual",
            currency_code="EUR",
            account_type=account_type,
        )

        _assert_restated_settings(restate, test_db)

    def test_investment_source_type_reader(
        self, test_db: Database, restate: MagicMock
    ) -> None:
        svc = AccountService(test_db)
        assert svc.investment_source_type("acct_a") is None

        svc.settings_update("acct_a", actor="cli", investment_source_type="plaid")

        assert svc.investment_source_type("acct_a") == "plaid"

    def test_reader_is_none_on_unmigrated_catalog(
        self, pre_v069_rw_db: Database
    ) -> None:
        AccountService(pre_v069_rw_db).settings_update(
            "acct_a", actor="cli", account_name="Renamed"
        )

        assert AccountService(pre_v069_rw_db).investment_source_type("acct_a") is None


class TestSettingsUpdateExtended:
    """Tests for the Group 13 settings_update extension.

    settings_update absorbs account_name, include_in_net_worth, and archived
    so the prior single-field mutators (rename, set_include_in_net_worth,
    archive, unarchive) become thin delegates over one write path.
    """

    @pytest.mark.unit
    def test_set_account_name(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        result, _ = svc.settings_update(
            "acct_a", actor="cli", account_name="My Renamed Account"
        )
        assert result.account_name == "My Renamed Account"

    @pytest.mark.unit
    def test_set_include_in_net_worth_false(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        result, _ = svc.settings_update(
            "acct_a", actor="cli", include_in_net_worth=False
        )
        assert result.include_in_net_worth is False

    @pytest.mark.unit
    def test_set_archived_true_does_not_cascade_include(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        # Start from the default include_in_net_worth=True.
        result, _ = svc.settings_update("acct_a", actor="cli", archived=True)
        assert result.archived is True
        assert result.include_in_net_worth is True, (
            "Archiving must not cascade include_in_net_worth"
        )
        assert result.archived_at == ProfileSettingsService(test_db).today()

    @pytest.mark.unit
    def test_set_archived_true_honors_explicit_include_value(
        self, test_db: Database
    ) -> None:
        """An explicit include_in_net_worth in the same call must win outright.

        Previously the cascade overrode this, ahead of _resolve(), so an
        explicit caller value silently lost.
        """
        svc = AccountService(test_db)
        result, _ = svc.settings_update(
            "acct_a", actor="cli", archived=True, include_in_net_worth=False
        )
        assert result.archived is True
        assert result.include_in_net_worth is False

    @pytest.mark.unit
    def test_set_archived_false_clears_archived_at_leaves_include_untouched(
        self, test_db: Database
    ) -> None:
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", archived=True)
        result, _ = svc.settings_update("acct_a", actor="cli", archived=False)
        assert result.archived is False
        assert result.archived_at is None
        assert result.include_in_net_worth is True

    @pytest.mark.unit
    def test_multi_field_partial_update(self, test_db: Database) -> None:
        svc = AccountService(test_db)
        result, _ = svc.settings_update(
            "acct_a",
            actor="cli",
            account_name="Multi Field",
            include_in_net_worth=False,
        )
        assert result.account_name == "Multi Field"
        assert result.include_in_net_worth is False

    @pytest.mark.unit
    def test_empty_diff_is_noop_no_audit(self, test_db: Database) -> None:
        """No field changes → no write and no phantom account_settings.set audit row."""
        svc = AccountService(test_db)
        _settings, warnings = svc.settings_update("acct_a", actor="cli")
        assert warnings == []
        # No write happened: no settings row created, no audit row emitted.
        assert svc._load_settings("acct_a") is None
        audit_count = test_db.execute(
            "SELECT COUNT(*) FROM app.audit_log "
            "WHERE target_id = ? AND action = 'account_settings.set'",
            ["acct_a"],
        ).fetchone()
        assert audit_count[0] == 0  # type: ignore[index]

    @pytest.mark.unit
    def test_empty_diff_still_rejects_unknown_account(self, test_db: Database) -> None:
        """Account existence is checked before the empty-diff early-return.

        A no-op (empty diff) against a nonexistent account must still raise, not
        silently return defaults.
        """
        svc = AccountService(test_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.settings_update("ACCTO1_typo", actor="cli")

    @pytest.mark.unit
    def test_the_unnamed_label_is_refused_as_a_account_name(
        self, test_db: Database
    ) -> None:
        """The label core uses to mean "no name" may not be set as one.

        `is_a_name` treats this exact string as the absence of a name, so an
        account wearing it drops out of fuzzy resolution, `resolve_account` and
        merge-name matching. Accepting it here would let a user name an account
        something MoneyBin then refuses to look up, with nothing said.
        """
        svc = AccountService(test_db)
        with pytest.raises(UserError, match="reserved"):
            svc.settings_update(
                "acct_a", actor="cli", account_name=UNNAMED_ACCOUNT_LABEL
            )
        # Refused before the DB write, like the cost-basis vocabulary above.
        assert svc._load_settings("acct_a") is None

    @pytest.mark.unit
    def test_a_case_variant_of_the_unnamed_label_is_refused_too(
        self, test_db: Database
    ) -> None:
        """A case variant resolves other accounts' labels to this one.

        A handle folds case, so with an unnamed account present, asking for the
        label it displays would pick the user's account instead.
        """
        svc = AccountService(test_db)
        with pytest.raises(UserError, match="reserved"):
            svc.settings_update(
                "acct_a", actor="cli", account_name=UNNAMED_ACCOUNT_LABEL.lower()
            )

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "variant",
        [" Unnamed account ", "Unnamed  account", "Unnamed\taccount"],
        ids=["padded", "doubled-space", "tab"],
    )
    def test_a_whitespace_variant_of_the_unnamed_label_is_refused(
        self, test_db: Database, variant: str
    ) -> None:
        """The reservation must use the normalization the matcher uses.

        `resolve_entity_reference`'s third rung compares `_normalize` forms,
        which NFKC-fold and collapse whitespace. Guarding on `casefold()` alone
        let these through, and because generated placeholders are filtered out
        of the candidate-name slot, a request for the exact label MoneyBin
        displays for some *other* account then resolved uniquely to this one --
        the collision the reservation exists to prevent, reached by whitespace
        instead of case.
        """
        svc = AccountService(test_db)
        with pytest.raises(UserError, match="reserved"):
            svc.settings_update("acct_a", actor="cli", account_name=variant)


# ---------------------------------------------------------------------------
# Helpers for new extended-read tests
# ---------------------------------------------------------------------------


def _insert_dim_account(
    db: Database,
    account_id: str,
    account_type: str = "CHECKING",
    institution_name: str | None = "Test Bank",
    source_type: str = "ofx",
    account_name: str | None = None,
    last_four: str | None = None,
    account_subtype: str | None = None,
    holder_category: str | None = None,
    currency_code: str = "USD",
    credit_limit: Decimal | None = None,
    archived: bool = False,
    archived_at: date | None = None,
    include_in_net_worth: bool = True,
    routing_number: str | None = None,
    official_name: str | None = None,
) -> None:
    """Insert a row directly into core.dim_accounts for unit testing.

    Bypasses SQLMesh (which is not run in unit tests) and inserts a fully
    resolved row with both source-derived and settings-derived columns.
    Setting archived=TRUE directly here is intentional — it lets tests that
    need to verify archive filtering do so without running the LEFT JOIN
    through app.account_settings.
    """
    db.execute(
        """
        INSERT INTO core.dim_accounts (
            account_id, routing_number, account_type, institution_name,
            institution_fid, source_type, source_file, extracted_at,
            loaded_at, updated_at,
            account_name, official_name, last_four, account_subtype,
            holder_category, currency_code, credit_limit,
            archived, archived_at, include_in_net_worth
        ) VALUES (?, ?, ?, ?, NULL, ?, 'test.qfx', '2025-01-01',
                  CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            account_id,
            routing_number,
            account_type,
            institution_name,
            source_type,
            account_name,
            official_name,
            last_four,
            account_subtype,
            holder_category,
            currency_code,
            credit_limit,
            archived,
            archived_at,
            include_in_net_worth,
        ],
    )


@pytest.fixture()
def extended_db(db: Database) -> Database:
    """Database with full Phase-2 dim_accounts DDL for extended-read tests."""
    create_core_tables(db)
    return db


class TestAccountServiceListExtended:
    """Extended list_accounts tests: new columns, archiving, redaction, type filter."""

    @pytest.mark.unit
    def test_list_includes_new_columns(self, extended_db: Database) -> None:
        _insert_dim_account(
            extended_db,
            "acct_ext1",
            account_name="My Checking",
            account_subtype="checking",
            holder_category="personal",
            last_four="9999",
            credit_limit=None,
        )
        svc = AccountService(extended_db)
        result = svc.list_accounts()
        assert len(result.rows) == 1
        acct = result.rows[0]
        assert acct.account_id == "acct_ext1"
        assert acct.account_name == "My Checking"
        assert acct.account_subtype == "checking"
        assert acct.holder_category == "personal"
        assert acct.archived is False
        assert acct.include_in_net_worth is True

    @pytest.mark.unit
    def test_list_hides_archived_by_default(self, extended_db: Database) -> None:
        _insert_dim_account(extended_db, "acct_active", institution_name="Alpha Bank")
        _insert_dim_account(
            extended_db, "acct_archived", institution_name="Beta Bank", archived=True
        )
        svc = AccountService(extended_db)
        result = svc.list_accounts()  # default: include_archived=False
        ids = [a.account_id for a in result.rows]
        assert "acct_active" in ids
        assert "acct_archived" not in ids

    @pytest.mark.unit
    def test_list_include_archived_returns_all(self, extended_db: Database) -> None:
        _insert_dim_account(extended_db, "acct_active", institution_name="Alpha Bank")
        _insert_dim_account(
            extended_db, "acct_archived", institution_name="Beta Bank", archived=True
        )
        svc = AccountService(extended_db)
        result = svc.list_accounts(include_archived=True)
        ids = [a.account_id for a in result.rows]
        assert "acct_active" in ids
        assert "acct_archived" in ids
        assert len(ids) == 2

    @pytest.mark.unit
    def test_list_always_includes_last_four_and_credit_limit(
        self, extended_db: Database
    ) -> None:
        """list_accounts always returns last_four and credit_limit fields.

        Middleware handles masking of CRITICAL-tier fields; the service no longer
        accepts a ``redacted`` kwarg.
        """
        _insert_dim_account(
            extended_db,
            "acct_pii",
            last_four="1234",
            credit_limit=Decimal("5000.00"),
        )
        svc = AccountService(extended_db)
        result = svc.list_accounts()
        acct = result.rows[0]
        assert acct.last_four == "1234"
        assert acct.credit_limit == Decimal("5000.00")

    @pytest.mark.unit
    def test_list_type_filter(self, extended_db: Database) -> None:
        _insert_dim_account(
            extended_db,
            "acct_checking",
            account_type="CHECKING",
            institution_name="Alpha Bank",
        )
        _insert_dim_account(
            extended_db,
            "acct_savings",
            account_type="SAVINGS",
            institution_name="Alpha Bank",
        )
        svc = AccountService(extended_db)
        result = svc.list_accounts(type_filter="CHECKING")
        ids = [a.account_id for a in result.rows]
        assert "acct_checking" in ids
        assert "acct_savings" not in ids
        assert len(ids) == 1

    @pytest.mark.unit
    def test_list_type_filter_case_insensitive(self, extended_db: Database) -> None:
        # Seed an OFX-style account (uppercase account_type) and a user-set subtype
        # (lowercase). Filter with mixed casing should match.
        _insert_dim_account(
            extended_db,
            "acct_a",
            account_type="CHECKING",
            account_subtype="checking",
        )
        svc = AccountService(extended_db)
        # User filter "checking" should match account_type "CHECKING"
        result = svc.list_accounts(type_filter="checking")
        assert len(result.rows) == 1
        # User filter "CHECKING" should also match
        result_upper = svc.list_accounts(type_filter="CHECKING")
        assert len(result_upper.rows) == 1


class TestAccountServiceGetAccount:
    """Tests for AccountService.get_account()."""

    @pytest.mark.unit
    def test_get_returns_full_record(self, extended_db: Database) -> None:
        _insert_dim_account(
            extended_db,
            "acct_get1",
            account_name="Premium Checking",
            last_four="4321",
            account_subtype="checking",
            institution_name="First National",
        )
        svc = AccountService(extended_db)
        result = svc.get_account("acct_get1")
        assert result is not None
        assert result.account_id == "acct_get1"
        assert result.account_name == "Premium Checking"
        assert result.last_four == "4321"
        assert result.account_subtype == "checking"
        assert result.institution_name == "First National"
        assert result.archived is False
        assert result.include_in_net_worth is True

    @pytest.mark.unit
    def test_get_returns_none_for_missing(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        assert svc.get_account("acct_missing") is None


class TestAccountServiceSummary:
    """Tests for AccountService.summary()."""

    @pytest.mark.unit
    def test_summary_aggregates_by_type_and_subtype(
        self, extended_db: Database
    ) -> None:
        # 2 checking (one archived), 1 savings
        _insert_dim_account(
            extended_db,
            "acct_chk1",
            account_type="CHECKING",
            institution_name="Alpha Bank",
        )
        _insert_dim_account(
            extended_db,
            "acct_chk2",
            account_type="CHECKING",
            institution_name="Beta Bank",
            archived=True,
        )
        _insert_dim_account(
            extended_db,
            "acct_sav1",
            account_type="SAVINGS",
            institution_name="Gamma Bank",
            include_in_net_worth=False,
        )
        svc = AccountService(extended_db)
        result = svc.summary()
        # total_accounts counts all rows including archived
        assert result.total_accounts == 3
        # count_by_type excludes archived
        assert result.count_by_type == {"CHECKING": 1, "SAVINGS": 1}
        assert result.count_archived == 1
        assert result.count_excluded_from_net_worth == 1
        # recent activity is 0 (no transactions seeded)
        assert result.count_with_recent_activity == 0

    @pytest.mark.unit
    def test_summary_empty(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        result = svc.summary()
        assert result.total_accounts == 0
        assert result.count_by_type == {}


class TestMutatorAccountValidation:
    """Tests that mutators reject unknown account_ids."""

    @pytest.mark.unit
    def test_rename_rejects_unknown_account(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.rename("ACCTO1_typo", "new name")

    @pytest.mark.unit
    def test_set_include_rejects_unknown_account(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.set_include_in_net_worth("ACCTO1_typo", False)

    @pytest.mark.unit
    def test_archive_rejects_unknown_account(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.archive("ACCTO1_typo")

    @pytest.mark.unit
    def test_unarchive_rejects_unknown_account(self, extended_db: Database) -> None:
        svc = AccountService(extended_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.unarchive("ACCTO1_typo")

    @pytest.mark.unit
    def test_settings_update_rejects_unknown_account(
        self, extended_db: Database
    ) -> None:
        svc = AccountService(extended_db)
        with pytest.raises(UserError, match="Account not found"):
            svc.settings_update("ACCTO1_typo", actor="cli", official_name="New Name")


class TestAccountResolution:
    """Tests for the AccountResolution dataclass."""

    @pytest.mark.unit
    def test_to_dict_shape(self) -> None:
        """AccountResolution.to_dict produces the agent-facing JSON shape."""
        from moneybin.services.account_service import AccountResolution

        r = AccountResolution(
            account_id="abc123",
            account_name="Chase Checking",
            account_subtype="checking",
            institution_name="Chase",
            confidence=0.876,
        )
        assert r.to_dict() == {
            "account_id": "abc123",
            "account_name": "Chase Checking",
            "account_subtype": "checking",
            "institution_name": "Chase",
            "confidence": 0.876,
        }

    @pytest.mark.unit
    def test_rounds_confidence_to_three_decimals(self) -> None:
        """Confidence is rounded to 3 decimals at serialization."""
        from moneybin.services.account_service import AccountResolution

        r = AccountResolution(
            account_id="x",
            account_name="X",
            account_subtype=None,
            institution_name=None,
            confidence=0.123456789,
        )
        assert r.to_dict()["confidence"] == 0.123

    @pytest.mark.unit
    def test_preserves_nulls(self) -> None:
        """Null subtypes/institution serialize as null (not omitted)."""
        from moneybin.services.account_service import AccountResolution

        r = AccountResolution(
            account_id="x",
            account_name="X",
            account_subtype=None,
            institution_name=None,
            confidence=1.0,
        )
        d = r.to_dict()
        assert d["account_subtype"] is None
        assert d["institution_name"] is None


class TestAccountServiceResolve:
    """Tests for AccountService.resolve()."""

    @pytest.mark.unit
    def test_exact_account_name_match_returns_top_confidence(
        self, extended_db: Database
    ) -> None:
        """Exact account_name match returns top-confidence candidate."""
        _insert_dim_account(
            extended_db,
            "a1",
            account_name="Chase Checking",
            account_subtype="checking",
            institution_name="Chase",
        )
        _insert_dim_account(
            extended_db,
            "a2",
            account_name="Schwab Brokerage",
            account_subtype="brokerage",
            institution_name="Schwab",
        )
        payload = AccountService(extended_db).resolve("Chase Checking")
        assert len(payload.matches) >= 1
        assert payload.matches[0].account_id == "a1"
        assert payload.matches[0].confidence == 1.0

    @pytest.mark.unit
    def test_fuzzy_match_handles_typos(self, extended_db: Database) -> None:
        """Typo'd query still finds the right account."""
        _insert_dim_account(
            extended_db,
            "a1",
            account_name="Chase Checking",
            account_subtype="checking",
            institution_name="Chase",
        )
        payload = AccountService(extended_db).resolve("Chse Chking")
        assert len(payload.matches) == 1
        assert payload.matches[0].account_id == "a1"
        assert 0.5 < payload.matches[0].confidence < 1.0

    @pytest.mark.unit
    def test_no_match_returns_empty_payload(self, extended_db: Database) -> None:
        """Query with no candidates returns a payload with empty matches."""
        payload = AccountService(extended_db).resolve("nonexistent")
        assert payload.matches == []

    @pytest.mark.unit
    def test_limit_caps_results(self, extended_db: Database) -> None:
        """Limit caps the number of results."""
        _insert_dim_account(extended_db, "a1", account_name="Account One")
        _insert_dim_account(extended_db, "a2", account_name="Account Two")
        _insert_dim_account(extended_db, "a3", account_name="Account Three")
        _insert_dim_account(extended_db, "a4", account_name="Account Four")
        payload = AccountService(extended_db).resolve("account", limit=2)
        assert len(payload.matches) == 2

    @pytest.mark.unit
    def test_unlimited_results_have_stable_account_id_tiebreak(
        self, extended_db: Database
    ) -> None:
        """Equal-confidence matches are complete and ordered by stable ID."""
        for account_id in ("tie_c", "tie_a", "tie_b"):
            _insert_dim_account(extended_db, account_id, account_name="zzzz")

        payload = AccountService(extended_db).resolve("zzzz", limit=None)

        assert [match.account_id for match in payload.matches] == [
            "tie_a",
            "tie_b",
            "tie_c",
        ]

    @pytest.mark.unit
    def test_negative_limit_returns_empty(self, extended_db: Database) -> None:
        """Negative limit returns empty payload.

        Never the Python slice semantics ('all but the last N') that callers
        would not expect from a max-candidates parameter.
        """
        _insert_dim_account(extended_db, "a1", account_name="Account One")
        _insert_dim_account(extended_db, "a2", account_name="Account Two")
        _insert_dim_account(extended_db, "a3", account_name="Account Three")
        assert AccountService(extended_db).resolve("account", limit=-1).matches == []
        assert AccountService(extended_db).resolve("account", limit=0).matches == []

    @pytest.mark.unit
    def test_matches_against_subtype(self, extended_db: Database) -> None:
        """Match against account_subtype, not just account_name."""
        _insert_dim_account(
            extended_db,
            "a1",
            account_name="Account 1234",
            account_subtype="checking",
            institution_name="Chase",
        )
        payload = AccountService(extended_db).resolve("checking")
        assert len(payload.matches) == 1
        assert payload.matches[0].account_id == "a1"

    @pytest.mark.unit
    def test_matches_against_institution_name(self, extended_db: Database) -> None:
        """Match against institution_name."""
        _insert_dim_account(
            extended_db,
            "a1",
            account_name="XYZ Account",
            account_subtype="checking",
            institution_name="Schwab Bank",
        )
        payload = AccountService(extended_db).resolve("schwab")
        assert len(payload.matches) == 1
        assert payload.matches[0].account_id == "a1"

    @pytest.mark.unit
    def test_results_sort_by_confidence_descending(self, extended_db: Database) -> None:
        """Results sort by confidence descending."""
        _insert_dim_account(
            extended_db,
            "a1",
            account_name="Chase Checking",
            account_subtype="checking",
            institution_name="Chase",
        )
        _insert_dim_account(
            extended_db,
            "a2",
            account_name="Bank of America",
            account_subtype="checking",
            institution_name="BofA",
        )
        payload = AccountService(extended_db).resolve("chase")
        assert len(payload.matches) >= 1
        assert payload.matches[0].account_id == "a1"  # better fuzzy match
        if len(payload.matches) > 1:
            assert payload.matches[0].confidence > payload.matches[1].confidence

    @pytest.mark.unit
    def test_empty_query_returns_empty_payload(self, extended_db: Database) -> None:
        """Whitespace-only or empty query short-circuits to empty payload."""
        _insert_dim_account(extended_db, "a1", account_name="Anything")
        assert AccountService(extended_db).resolve("").matches == []
        assert AccountService(extended_db).resolve("   ").matches == []

    @pytest.mark.unit
    def test_the_unnamed_sentinel_resolves_to_nothing(
        self, extended_db: Database
    ) -> None:
        """Typing back the sentinel MoneyBin displayed must not pick an account.

        Every account the dim cannot name carries the same label, so a string
        comparison scores each of them 1.0 against it and the tiebreak hands
        back whichever account id sorts first -- a maximally-confident answer
        built on the one fact that distinguishes nothing. Returning no match is
        the honest reply: the sentinel says an account exists, never which one.
        """
        for account_id in ("nameless_a", "nameless_b"):
            _insert_dim_account(
                extended_db,
                account_id,
                account_name=UNNAMED_ACCOUNT_LABEL,
                institution_name=None,
                account_subtype=None,
            )

        payload = AccountService(extended_db).resolve(UNNAMED_ACCOUNT_LABEL)

        assert payload.matches == []

    @pytest.mark.unit
    def test_a_real_name_still_resolves_when_a_sentinel_row_exists(
        self, extended_db: Database
    ) -> None:
        """The refusal is scoped to the sentinel, not to unnameable accounts.

        Guards the obvious over-correction: dropping every row whose label the
        dim generated, rather than only the one label that identifies nothing.
        """
        _insert_dim_account(
            extended_db,
            "nameless",
            account_name=UNNAMED_ACCOUNT_LABEL,
            institution_name=None,
            account_subtype=None,
        )
        _insert_dim_account(
            extended_db,
            "named",
            account_name="Chase Checking",
            account_subtype="checking",
            institution_name="Chase",
        )

        payload = AccountService(extended_db).resolve("Chase Checking")

        assert [m.account_id for m in payload.matches] == ["named"]
        assert payload.matches[0].confidence == 1.0


def _link(db: Database, account_id: str, kind: str, value: str) -> None:
    db.execute(
        "INSERT INTO app.account_links (link_id, account_id, ref_kind, ref_value, "
        "source_type, source_origin, status, decided_by, decided_at) "
        "VALUES (?, ?, ?, ?, 'csv', 'example', 'accepted', 'auto', now())",
        [f"{account_id}-{kind}", account_id, kind, value],
    )


class TestResolveByNumber:
    """An account number finds its account without coming back."""

    @pytest.fixture()
    def numbered_db(self, extended_db: Database) -> Database:
        # Three accounts share a last four: two with complete numbers on file
        # and one that MoneyBin only knows by its last four.
        for account_id, name in (
            ("native", "Everyday"),
            ("scoped", "Vacation"),
            ("tail_only", "Card"),
        ):
            _insert_dim_account(extended_db, account_id, account_name=name)
            extended_db.execute(
                "UPDATE core.dim_accounts SET last_four = '5678' WHERE account_id = ?",
                [account_id],
            )
        _link(extended_db, "native", "source_native", "000012345678")
        _link(extended_db, "scoped", "full_number", "021000021:999945678")
        _link(extended_db, "tail_only", "source_native", "card-slug")
        return extended_db

    @staticmethod
    def _found(db: Database, query: str) -> list[tuple[str, str, float]]:
        matches = AccountService(db).resolve(query).matches
        return [(m.account_id, m.matched_on, m.confidence) for m in matches]

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "query", ["000012345678", "12345678", "0000-1234-5678", " 1234 5678 "]
    )
    def test_a_complete_number_finds_only_its_account(
        self, numbered_db: Database, query: str
    ) -> None:
        assert self._found(numbered_db, query) == [("native", "account_number", 1.0)]

    @pytest.mark.unit
    def test_a_scoped_number_is_found_without_its_scope(
        self, numbered_db: Database
    ) -> None:
        assert self._found(numbered_db, "999945678") == [
            ("scoped", "account_number", 1.0)
        ]

    @pytest.mark.unit
    def test_an_unknown_number_offers_only_accounts_known_by_last_four(
        self, numbered_db: Database
    ) -> None:
        assert self._found(numbered_db, "777705678") == [
            ("tail_only", "last_four", 0.5)
        ]
        assert self._found(numbered_db, "777700000") == []

    @pytest.mark.unit
    def test_a_last_four_that_starts_with_zero_is_still_offered(
        self, numbered_db: Database
    ) -> None:
        numbered_db.execute(
            "UPDATE core.dim_accounts SET last_four = '0123' "
            "WHERE account_id = 'tail_only'"
        )
        assert self._found(numbered_db, "00000123") == [("tail_only", "last_four", 0.5)]

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("ref_kind", "held", "offered"),
        [
            ("source_native", "00000123", False),
            ("full_number", "bank:GB00TEST0123", False),
            ("full_number", "bank:XXXX0123", True),
            ("source_native", "opaque-id-0123", True),
        ],
    )
    def test_a_different_complete_number_rules_an_account_out(
        self, numbered_db: Database, ref_kind: str, held: str, offered: bool
    ) -> None:
        numbered_db.execute(
            "UPDATE core.dim_accounts SET last_four = '0123' "
            "WHERE account_id = 'native'"
        )
        numbered_db.execute(
            "UPDATE app.account_links SET ref_kind = ?, ref_value = ? "
            "WHERE account_id = 'native'",
            [ref_kind, held],
        )
        expected = [("native", "last_four", 0.5)] if offered else []
        assert self._found(numbered_db, "99990123") == expected

    @pytest.mark.unit
    @pytest.mark.parametrize("query", ["5678", "****5678", "x5678", "…5678"])
    def test_a_last_four_returns_every_account_that_has_it(
        self, numbered_db: Database, query: str
    ) -> None:
        assert self._found(numbered_db, query) == [
            ("native", "last_four", 0.5),
            ("scoped", "last_four", 0.5),
            ("tail_only", "last_four", 0.5),
        ]

    @pytest.mark.unit
    def test_a_spreadsheet_number_column_is_searched(
        self, numbered_db: Database
    ) -> None:
        numbered_db.execute(
            "INSERT INTO raw.tabular_accounts (account_id, account_name, "
            "account_number, source_file, source_type, source_origin, import_id) "
            "VALUES ('card-slug', 'Card', '4444-3333-5678', 'a.csv', 'csv', "
            "'example', 'imp1')"
        )
        assert self._found(numbered_db, "444433335678") == [
            ("tail_only", "account_number", 1.0)
        ]

    @pytest.mark.unit
    def test_a_name_that_holds_digits_still_matches_as_a_name(
        self, numbered_db: Database
    ) -> None:
        found = self._found(numbered_db, "Vacation 2026")
        assert found[0][:2] == ("scoped", "name")

    @pytest.mark.unit
    def test_the_number_is_neither_returned_nor_logged(
        self, numbered_db: Database, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level("DEBUG"):
            payload = AccountService(numbered_db).resolve("000012345678")
        assert "12345678" not in str(payload)
        assert "12345678" not in caplog.text


class TestResolveAccount:
    """One rule for picking an account: exact id, then any name it has had."""

    @pytest.fixture()
    def named_db(self, extended_db: Database) -> Database:
        for account_id, name in (("acct_a", "Joint Checking"), ("acct_b", "Savings")):
            _insert_dim_account(extended_db, account_id, account_name=name)
            name_account(extended_db, account_id, name)
        link_dim_accounts(extended_db)
        return extended_db

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "reference",
        [
            "acct_a",
            "Joint Checking",
            "joint checking",
            "joint-checking",
            " JOINT  Checking ",
        ],
    )
    def test_id_name_and_handle_pick_the_same_account(
        self, named_db: Database, reference: str
    ) -> None:
        assert AccountService(named_db).resolve_account(reference) == "acct_a"

    @pytest.mark.unit
    def test_a_former_name_still_picks_the_account(self, named_db: Database) -> None:
        AccountNamesRepo(named_db).rename("acct_a", "Household", actor="test")
        svc = AccountService(named_db)
        assert svc.resolve_account("Joint Checking") == "acct_a"
        assert svc.resolve_account("household") == "acct_a"

    @pytest.mark.unit
    @pytest.mark.parametrize("reference", ["Test Bank", "CHECKING", "1234", "", "  "])
    def test_institution_type_and_last_four_are_not_selectors(
        self, named_db: Database, reference: str
    ) -> None:
        named_db.execute("UPDATE core.dim_accounts SET last_four = '1234'")
        with pytest.raises(AccountNotFoundError):
            AccountService(named_db).resolve_account(reference)

    @pytest.mark.unit
    def test_a_miss_lists_current_handles(self, named_db: Database) -> None:
        AccountNamesRepo(named_db).rename("acct_a", "Household", actor="test")
        with pytest.raises(AccountNotFoundError) as excinfo:
            AccountService(named_db).resolve_account("nope")
        assert excinfo.value.handles == ["household", "savings"]
        assert "household, savings" in excinfo.value.message
        assert "joint-checking" not in excinfo.value.message
        assert "acct_a" not in excinfo.value.message

    @pytest.mark.unit
    def test_a_long_list_of_handles_is_capped(self) -> None:
        error = AccountNotFoundError("nope", [f"account-{n}" for n in range(26)])
        assert len(error.handles) == 25
        assert "and others" in error.message

    @pytest.mark.unit
    def test_an_archived_account_resolves(self, named_db: Database) -> None:
        svc = AccountService(named_db)
        svc.archive("acct_a")
        assert svc.resolve_account("joint-checking") == "acct_a"
        assert svc.resolve_account("acct_a") == "acct_a"

    @pytest.mark.unit
    @pytest.mark.parametrize("reference", ["acct_a", "joint-checking"])
    def test_an_operation_that_needs_an_open_account_says_it_is_archived(
        self, named_db: Database, reference: str
    ) -> None:
        AccountService(named_db).archive("acct_a")
        with pytest.raises(UserError, match="archived") as excinfo:
            AccountService(named_db).resolve_account(reference, allow_archived=False)
        assert excinfo.value.code == error_codes.ACCOUNT_ARCHIVED

    @pytest.mark.unit
    def test_the_unnamed_label_picks_nothing_but_the_id_does(
        self, extended_db: Database
    ) -> None:
        _insert_dim_account(extended_db, "nameless", account_name=UNNAMED_ACCOUNT_LABEL)
        link_dim_accounts(extended_db)
        svc = AccountService(extended_db)
        with pytest.raises(AccountNotFoundError):
            svc.resolve_account(UNNAMED_ACCOUNT_LABEL)
        assert svc.resolve_account("nameless") == "nameless"

    @pytest.mark.unit
    def test_an_account_not_yet_in_core_resolves(self, db: Database) -> None:
        """An import can name an account that no refresh has built yet."""
        name_account(db, "acct_new", "Fresh Account")
        assert AccountService(db).resolve_account("fresh-account") == "acct_new"

    @pytest.mark.unit
    @pytest.mark.parametrize("surface", ["cli", "mcp"])
    def test_each_outcome_is_counted_by_surface(
        self, named_db: Database, surface: Literal["cli", "mcp"]
    ) -> None:
        AccountNamesRepo(named_db).rename("acct_a", "Household", actor="test")
        svc = AccountService(named_db)

        def count(outcome: str) -> float:
            return ACCOUNT_REFERENCES_TOTAL.labels(
                outcome=outcome, surface=surface
            )._value.get()  # pyright: ignore[reportPrivateUsage]  # prometheus test seam

        before = {o: count(o) for o in ("id", "current_name", "former_name", "missing")}
        with operation(surface=surface):
            for reference in ("acct_a", "Household", "joint-checking"):
                svc.resolve_account(reference)
            with pytest.raises(AccountNotFoundError):
                svc.resolve_account("nope")
        assert {o: count(o) - before[o] for o in before} == dict.fromkeys(before, 1)

    @pytest.mark.unit
    @pytest.mark.parametrize("name", ["acct_a", "joint checking", "Household"])
    def test_a_new_account_cannot_reuse_an_id_or_any_name(
        self, named_db: Database, name: str
    ) -> None:
        AccountNamesRepo(named_db).rename("acct_a", "Household", actor="test")
        with pytest.raises(UserError, match="already an account"):
            AccountService(named_db).check_new_account_name(name)

    @pytest.mark.unit
    def test_a_new_account_cannot_take_a_name_given_to_a_sibling(
        self, named_db: Database
    ) -> None:
        """Same handle is the same name, however it is spelled."""
        with pytest.raises(UserError, match="in this file"):
            AccountService(named_db).check_new_account_name(
                "travel-card", siblings=["Travel Card"]
            )

    @pytest.mark.unit
    def test_an_unused_name_is_returned_trimmed(self, named_db: Database) -> None:
        name = AccountService(named_db).check_new_account_name("  Travel Card ")
        assert name == "Travel Card"

    @pytest.mark.unit
    def test_account_payloads_carry_the_handle(self, named_db: Database) -> None:
        named_db.execute(
            "UPDATE core.dim_accounts SET handle = 'joint-checking' "
            "WHERE account_id = 'acct_a'"
        )
        svc = AccountService(named_db)
        handles = {a.account_id: a.handle for a in svc.list_accounts().rows}
        assert handles["acct_a"] == "joint-checking"


class TestNullAccountType:
    """A NULL account_type must not surface as the string "None".

    Normalizing account_type to a canonical vocabulary made NULL a routine,
    documented outcome (an unrecognized source spelling resolves to NULL rather
    than a guess). The read path coerced the column with str(), which turns SQL
    NULL into the four-character string "None" — shown to the user and returned
    to the agent as though it were a real classification.
    """

    @pytest.fixture
    def untyped_account_db(self, db: Database) -> Database:
        conn = db.conn
        create_core_tables_raw(conn)
        conn.execute("""
            INSERT INTO core.dim_accounts
                (account_id, routing_number, account_type, institution_name,
                 institution_fid, source_type, source_file, extracted_at,
                 loaded_at, updated_at)
            VALUES
            ('ACCNULL', '333000075', NULL, 'Untyped Bank', '9999', 'ofx',
             'untyped.qfx', '2025-01-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        return db

    @pytest.mark.unit
    def test_list_accounts_preserves_null_account_type(
        self, untyped_account_db: Database
    ) -> None:
        service = AccountService(untyped_account_db)
        acct = service.list_accounts().rows[0]
        assert acct.account_type is None, (
            f"NULL rendered as {acct.account_type!r} instead of None"
        )

    @pytest.mark.unit
    def test_get_account_preserves_null_account_type(
        self, untyped_account_db: Database
    ) -> None:
        service = AccountService(untyped_account_db)
        acct = service.get_account("ACCNULL")
        assert acct is not None
        assert acct.account_type is None, (
            f"NULL rendered as {acct.account_type!r} instead of None"
        )

    @pytest.mark.unit
    def test_summary_buckets_null_account_type(
        self, untyped_account_db: Database
    ) -> None:
        """count_by_type must label NULL, not carry a None key.

        AccountSummaryStats.count_by_type is declared dict[str, int]; a raw None
        key violates that contract and renders as a bare "null" in JSON output.
        count_by_subtype has always used the <unset> label — count_by_type now
        does too.
        """
        service = AccountService(untyped_account_db)
        counts = service.summary().count_by_type
        assert None not in counts, f"count_by_type carries a None key: {counts!r}"
        assert counts.get("<unset>") == 1, counts


class TestNullCurrencyCode:
    """A NULL currency_code must not surface as the string "None".

    The same defect as TestNullAccountType, in the same two read paths, on the
    column beside it: `str(row[6])` renders SQL NULL as "None". Removing
    `dim_accounts`' blind `'USD'` fallback (multi-currency.md Requirement 3)
    made NULL a routine outcome rather than an unreachable one — an account
    whose source never stated a currency now keeps it unknown, and
    `system doctor`'s `currency_integrity` check exists precisely to fail until
    the user resolves those rows. "None" reads to an agent as a denomination.
    """

    @pytest.fixture
    def uncurrencied_account_db(self, db: Database) -> Database:
        """One account with a known type and an unknown currency.

        account_type is deliberately populated: a row that is NULL in both
        columns would pass these tests off the account_type fix and prove
        nothing about currency_code.
        """
        conn = db.conn
        create_core_tables_raw(conn)
        conn.execute("""
            INSERT INTO core.dim_accounts
                (account_id, routing_number, account_type, institution_name,
                 institution_fid, source_type, source_file, extracted_at,
                 loaded_at, updated_at)
            VALUES
            ('ACCNOCUR', '333000075', 'checking', 'Unstated Bank', '9999',
             'tabular', 'unstated.csv', '2025-01-01', CURRENT_TIMESTAMP,
             CURRENT_TIMESTAMP)
        """)
        return db

    @pytest.mark.unit
    def test_list_accounts_preserves_null_currency_code(
        self, uncurrencied_account_db: Database
    ) -> None:
        service = AccountService(uncurrencied_account_db)
        acct = service.list_accounts().rows[0]
        assert acct.currency_code is None, (
            f"NULL rendered as {acct.currency_code!r} instead of None"
        )

    @pytest.mark.unit
    def test_get_account_preserves_null_currency_code(
        self, uncurrencied_account_db: Database
    ) -> None:
        service = AccountService(uncurrencied_account_db)
        acct = service.get_account("ACCNOCUR")
        assert acct is not None
        assert acct.currency_code is None, (
            f"NULL rendered as {acct.currency_code!r} instead of None"
        )


def _settings_audit_contexts(
    db: Database, account_id: str
) -> list[dict[str, Any] | None]:
    rows = db.execute(
        """
        SELECT context_json FROM app.audit_log
        WHERE target_table = 'account_settings' AND target_id = ?
          AND action = 'account_settings.set'
        ORDER BY occurred_at, rowid
        """,
        [account_id],
    ).fetchall()
    return [json.loads(r[0]) if r[0] is not None else None for r in rows]


@pytest.mark.unit
@pytest.mark.parametrize("include", [True, False])
def test_settings_update_marks_an_explicit_include_decision(
    account_db: Database, include: bool
) -> None:
    AccountService(account_db).settings_update(
        "ACC001", include_in_net_worth=include, actor="cli"
    )
    assert _settings_audit_contexts(account_db, "ACC001") == [
        {"confirms_include_in_net_worth": True}
    ]


@pytest.mark.unit
def test_settings_update_leaves_no_marker_when_flag_untouched(
    account_db: Database,
) -> None:
    service = AccountService(account_db)
    service.settings_update("ACC001", official_name="Renamed", actor="cli")
    service.settings_update("ACC001", archived=True, actor="cli")
    assert _settings_audit_contexts(account_db, "ACC001") == [None, None]


class TestCanonicalTypeOverride:
    """Canonical overrides preserve evidence and refresh after durable writes."""

    def test_invalid_type_rejected(self, test_db: Database) -> None:
        service = AccountService(test_db)
        with pytest.raises(UserError) as error:
            service.settings_update("acct_a", actor="cli", account_type="checking")
        assert error.value.code == "mutation_invalid_input"
        assert service._load_settings("acct_a") is None

    def test_type_override_normalizes_and_preserves_other_settings(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.transform_service.TransformService.restate_models",
            MagicMock(return_value=MagicMock(applied=True)),
        )
        service = AccountService(test_db)
        service.settings_update(
            "acct_a", actor="cli", account_subtype="checking", account_name="Everyday"
        )
        settings, warnings = service.settings_update(
            "acct_a", actor="cli", account_type="  CREDIT  "
        )
        assert settings.to_dict()["account_type"] == "credit"
        assert settings.account_subtype == "checking"
        assert warnings == []
        unchanged, _ = service.settings_update(
            "acct_a", actor="cli", official_name="Formal", account_type=None
        )
        assert unchanged.to_dict()["account_type"] == "credit"
        cleared, _ = service.settings_update("acct_a", actor="cli", account_type=CLEAR)
        assert cleared.to_dict()["account_type"] is None
        assert cleared.account_name == "Everyday"
        assert cleared.official_name == "Formal"
        assert cleared.account_subtype == "checking"

    @pytest.mark.usefixtures("live_restate")
    def test_type_change_refreshes_projection(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.sqlmesh_registry.model_presence",
            MagicMock(return_value=MagicMock(never_built=False)),
        )
        refresh = MagicMock(return_value=MagicMock(applied=True))
        monkeypatch.setattr(
            "moneybin.services.transform_service.TransformService.restate_models",
            refresh,
        )
        service = AccountService(test_db)
        service.settings_update("acct_a", actor="cli", account_type="depository")
        refresh.assert_called_once_with([ACCOUNT_SETTINGS.full_name])
        refresh.reset_mock()
        service.settings_update("acct_a", actor="cli", account_type=CLEAR)
        refresh.assert_called_once_with([ACCOUNT_SETTINGS.full_name])

    @pytest.mark.usefixtures("live_restate")
    def test_type_refresh_failure_reports_saved_setting(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.sqlmesh_registry.model_presence",
            MagicMock(return_value=MagicMock(never_built=False)),
        )
        monkeypatch.setattr(
            "moneybin.services.transform_service.TransformService.restate_models",
            MagicMock(return_value=MagicMock(applied=False)),
        )
        service = AccountService(test_db)
        with pytest.raises(UserError, match="saved") as error:
            service.settings_update("acct_a", actor="cli", account_type="credit")
        assert error.value.code == "refresh_model_failed"
        saved = service._load_settings("acct_a")
        assert saved is not None and saved.to_dict()["account_type"] == "credit"


@pytest.mark.parametrize("value", ["credit", CLEAR])
def test_type_change_requires_upgrade_but_legacy_settings_work(
    test_db: Database, value: object
) -> None:
    test_db.execute(
        "ALTER TABLE app.account_settings DROP COLUMN IF EXISTS account_type"
    )
    service = AccountService(test_db)
    saved, _ = service.settings_update("acct_a", actor="cli", account_name="Legacy")
    assert saved.account_name == "Legacy"
    with pytest.raises(UserError) as error:
        service.settings_update("acct_a", actor="cli", account_type=value)
    assert error.value.code == "infra_database_upgrade_required"
    saved, _ = service.settings_update("acct_a", actor="cli", holder_category="joint")
    assert saved.account_name == "Legacy" and saved.holder_category == "joint"


@pytest.mark.usefixtures("live_restate")
def test_type_undo_refresh_failure_reports_committed_restore(
    test_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.mutation_context import operation
    from moneybin.services.undo_service import UndoService

    monkeypatch.setattr(
        "moneybin.sqlmesh_registry.model_presence",
        MagicMock(return_value=MagicMock(never_built=False)),
    )
    refresh = MagicMock(return_value=MagicMock(applied=True))
    monkeypatch.setattr(
        "moneybin.services.transform_service.TransformService.restate_models", refresh
    )
    service = AccountService(test_db)
    with operation():
        service.settings_update("acct_a", actor="cli", account_type="credit")
    with operation() as clear_op:
        service.settings_update("acct_a", actor="cli", account_type=CLEAR)
    refresh.reset_mock()
    refresh.return_value = MagicMock(applied=False)
    with pytest.raises(UserError, match="undo was committed") as error:
        UndoService(test_db).undo(clear_op, actor="cli")
    assert error.value.code == "refresh_model_failed"
    refresh.assert_called_once_with([ACCOUNT_SETTINGS.full_name])
    restored = service._load_settings("acct_a")
    assert restored is not None and restored.to_dict()["account_type"] == "credit"


@pytest.mark.usefixtures("live_restate")
def test_subtype_refresh_failure_reports_durably_saved_setting(
    test_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "moneybin.sqlmesh_registry.model_presence",
        MagicMock(return_value=MagicMock(never_built=False)),
    )
    monkeypatch.setattr(
        "moneybin.services.transform_service.TransformService.restate_models",
        MagicMock(return_value=MagicMock(applied=False)),
    )
    with pytest.raises(UserError, match="saved") as error:
        AccountService(test_db).settings_update(
            "acct_a", actor="cli", account_subtype="checking"
        )
    assert error.value.code == "refresh_model_failed"
    assert test_db.execute(
        "SELECT account_subtype FROM app.account_settings WHERE account_id='acct_a'"
    ).fetchone() == ("checking",)


class TestInvestmentSourceConfirmation:
    """``investment_source_confirmation`` words what the ledger now uses and ignores."""

    @staticmethod
    def _evidence(
        monkeypatch: pytest.MonkeyPatch, *found: SourceEvidence, account: str = "acct_a"
    ) -> None:
        monkeypatch.setattr(
            "moneybin.services.account_service.investment_source_evidence",
            MagicMock(return_value={account: list(found)} if found else {}),
        )

    @staticmethod
    def _both() -> tuple[SourceEvidence, SourceEvidence]:
        return (
            SourceEvidence("manual", 2, date(2024, 1, 2), date(2024, 6, 3), False),
            SourceEvidence("plaid", 3, date(2024, 2, 2), date(2024, 7, 3), False),
        )

    @pytest.mark.unit
    def test_manual_choice_names_recorded_used_and_synced_ignored(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._evidence(monkeypatch, *self._both())
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", investment_source_type="manual")
        assert svc.investment_source_confirmation("acct_a") == (
            "Using 2 recorded trades; ignoring 3 synced trades (kept, not deleted)"
        )

    @pytest.mark.unit
    def test_plaid_choice_names_synced_used_and_recorded_ignored(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._evidence(monkeypatch, *self._both())
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", investment_source_type="plaid")
        assert svc.investment_source_confirmation("acct_a") == (
            "Using 3 synced trades; ignoring 2 recorded trades (kept, not deleted)"
        )

    @pytest.mark.unit
    def test_no_choice_names_every_source(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._evidence(monkeypatch, *self._both())
        assert AccountService(test_db).investment_source_confirmation("acct_a") == (
            "Using every source: 2 recorded trades, 3 synced trades"
        )

    @pytest.mark.unit
    def test_no_evidence_has_nothing_to_say(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._evidence(monkeypatch)
        assert AccountService(test_db).investment_source_confirmation("acct_a") is None

    @pytest.mark.unit
    def test_choice_set_before_any_rows_still_names_the_choice(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._evidence(monkeypatch)
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", investment_source_type="plaid")
        assert svc.investment_source_confirmation("acct_a") == (
            "Using synced trades (none yet)"
        )

    @pytest.mark.unit
    def test_holdings_only_plaid_is_a_snapshot_not_a_trade_count(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        manual, _ = self._both()
        snapshot = SourceEvidence("plaid", 0, None, None, True)
        self._evidence(monkeypatch, manual, snapshot)
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", investment_source_type="manual")
        assert svc.investment_source_confirmation("acct_a") == (
            "Using 2 recorded trades; ignoring a synced holdings snapshot "
            "(kept, not deleted)"
        )

    @pytest.mark.unit
    def test_chosen_source_with_no_rows_says_none_yet(
        self, test_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        manual, _ = self._both()
        self._evidence(monkeypatch, manual)
        svc = AccountService(test_db)
        svc.settings_update("acct_a", actor="cli", investment_source_type="plaid")
        assert svc.investment_source_confirmation("acct_a") == (
            "Using synced trades (none yet); ignoring 2 recorded trades (kept, not deleted)"
        )

    @pytest.mark.unit
    def test_get_account_reports_the_chosen_source(self, extended_db: Database) -> None:
        _insert_dim_account(extended_db, "acct_get2")
        extended_db.execute(
            "UPDATE core.dim_accounts SET investment_source_type = 'plaid' "
            "WHERE account_id = 'acct_get2'"
        )
        detail = AccountService(extended_db).get_account("acct_get2")
        assert detail is not None
        assert detail.investment_source_type == "plaid"

    @pytest.mark.unit
    def test_get_account_without_the_dim_column_reports_none(
        self, extended_db: Database
    ) -> None:
        _insert_dim_account(extended_db, "acct_get3")
        extended_db.execute(
            "ALTER TABLE core.dim_accounts DROP COLUMN investment_source_type_changed_at"
        )
        extended_db.execute(
            "ALTER TABLE core.dim_accounts DROP COLUMN investment_source_type"
        )
        detail = AccountService(extended_db).get_account("acct_get3")
        assert detail is not None
        assert detail.investment_source_type is None


@pytest.mark.parametrize(
    ("field", "value"),
    [("account_type", "depository"), ("account_subtype", "checking")],
)
def test_classification_stamp_edit_noop_clear_and_undo(
    test_db: Database, restate: MagicMock, field: str, value: str
) -> None:
    """Classification changes advance eligibility freshness; renames do not."""
    from datetime import UTC, datetime

    from moneybin.services.mutation_context import operation
    from moneybin.services.undo_service import UndoService

    svc = AccountService(test_db)
    change: dict[str, Any] = {field: value}
    changed, _ = svc.settings_update("acct_a", actor="cli", **change)
    stamp_name = f"{field}_changed_at"
    stamp = getattr(changed, stamp_name, None)
    assert isinstance(stamp, datetime), "classification edit must stamp freshness"
    assert stamp.utcoffset() == UTC.utcoffset(stamp)
    restate.reset_mock()
    repeated, _ = svc.settings_update("acct_a", actor="cli", **change)
    assert getattr(repeated, stamp_name) == stamp
    svc.settings_update("acct_a", actor="cli", account_name="Renamed")
    assert getattr(svc._load_settings("acct_a"), stamp_name) == stamp
    restate.assert_not_called()

    clear: dict[str, Any] = {field: CLEAR}
    with operation() as clear_op:
        cleared, _ = svc.settings_update("acct_a", actor="cli", **clear)
    assert getattr(cleared, field) is None
    assert getattr(cleared, stamp_name) >= stamp
    UndoService(test_db).undo(clear_op, actor="cli")
    restored = svc._load_settings("acct_a")
    assert restored is not None
    assert getattr(restored, field) == value
    assert getattr(restored, stamp_name) >= getattr(cleared, stamp_name)
