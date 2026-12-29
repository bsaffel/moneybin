"""Unit tests for BalanceService."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.payloads.balances import (
    BalanceAssertionListPayload,
    BalanceAssertionPayload,
    BalanceObservationListPayload,
)
from moneybin.services.balance_service import BalanceAssertionSnapshot, BalanceService
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import (
    CORE_FCT_BALANCES_DAILY_DDL,
    create_core_tables,
)


@pytest.fixture()
def assertion_db(db: Database) -> Database:
    """Database with core tables + seeded dim_accounts rows for assertion CRUD tests."""
    create_core_tables(db)
    db.execute(
        """
        INSERT INTO core.dim_accounts (account_id, account_type, institution_name, source_type)
        VALUES ('acct_a', 'CHECKING', 'Test Bank', 'ofx'),
               ('acct_b', 'SAVINGS', 'Other Bank', 'ofx')
        """
    )
    return db


def _seed_fct_balances_daily(
    db: Database,
    rows: list[dict[str, Any]],
) -> None:
    """CREATE TABLE + INSERT rows into core.fct_balances_daily.

    Bypasses SQLMesh for unit-test speed. Reuses the shared DDL in
    ``db_helpers`` rather than restating it: that copy is the one
    ``test_db_helpers_parity`` checks against ``EXPECTED_CORE_COLUMNS``, so a
    local restatement would silently drift the moment the model gains a column
    (as it did when ``currency_code`` landed).
    """
    db.execute(CORE_FCT_BALANCES_DAILY_DDL)
    for r in rows:
        db.execute(
            """
            INSERT INTO core.fct_balances_daily
            (account_id, balance_date, balance, is_observed, observation_source,
             reconciliation_delta, currency_code)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                r["account_id"],
                r["balance_date"],
                r["balance"],
                r["is_observed"],
                r.get("observation_source"),
                r.get("reconciliation_delta"),
                r.get("currency_code"),
            ],
        )


class TestAssertionsCRUD:
    """Tests for assert_balance, delete_assertion, and list_assertions."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "amount,stored", [("100.005", "100.01"), ("-100.005", "-100.01")]
    )
    def test_assert_preserves_database_decimal_rounding(
        self, assertion_db: Database, amount: str, stored: str
    ) -> None:
        svc = BalanceService(assertion_db)
        result = svc.assert_balance(
            "acct_a", date(2026, 1, 31), Decimal(amount), actor="cli"
        )
        assert result.assertion.balance == Decimal(stored)

    @pytest.mark.unit
    @pytest.mark.parametrize("existing", [False, True])
    def test_assert_verifies_prior_state_before_audited_write(
        self, assertion_db: Database, existing: bool
    ) -> None:
        svc = BalanceService(assertion_db)
        day = date(2026, 1, 31)
        if existing:
            svc.assert_balance("acct_a", day, Decimal("100"), actor="cli")
        before = svc.get_assertion_snapshot("acct_a", day)
        audit_count = assertion_db.execute(
            "SELECT count(*) FROM app.audit_log"
        ).fetchone()

        def refuse(live: BalanceAssertionSnapshot | None) -> None:
            assert live == before
            raise UserError("Assertion changed", code="mutation_confirmation_mismatch")

        with pytest.raises(UserError, match="Assertion changed"):
            svc.assert_balance(
                "acct_a", day, Decimal("200"), actor="cli", verify=refuse
            )
        assert svc.get_assertion_snapshot("acct_a", day) == before
        assert (
            assertion_db.execute("SELECT count(*) FROM app.audit_log").fetchone()
            == audit_count
        )

    @pytest.mark.unit
    def test_assert_inserts(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        result = svc.assert_balance(
            "acct_a",
            date(2026, 1, 31),
            Decimal("1234.56"),
            notes="from statement",
            actor="cli",
        )
        assert isinstance(result, BalanceAssertionPayload)
        assert result.assertion.balance == Decimal("1234.56")
        assert result.assertion.notes == "from statement"

    @pytest.mark.unit
    def test_assert_upserts_same_date(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        svc.assert_balance("acct_a", date(2026, 1, 31), Decimal("100.00"), actor="cli")
        svc.assert_balance("acct_a", date(2026, 1, 31), Decimal("200.00"), actor="cli")
        listed = svc.list_assertions("acct_a")
        assert isinstance(listed, BalanceAssertionListPayload)
        assert len(listed.assertions) == 1
        assert listed.assertions[0].balance == Decimal("200.00")

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "notes,stored",
        [(None, "old note"), ("new note", "new note"), ("", None), ("  ", None)],
    )
    def test_correction_resolves_the_note_and_undo_restores_it(
        self, assertion_db: Database, notes: str | None, stored: str | None
    ) -> None:
        svc = BalanceService(assertion_db)
        day = date(2026, 1, 31)
        svc.assert_balance("acct_a", day, Decimal("100"), notes="old note", actor="cli")
        with operation() as correction:
            result = svc.assert_balance(
                "acct_a", day, Decimal("200"), notes=notes, actor="cli"
            )
        assert result.assertion.balance == Decimal("200.00")
        assert result.assertion.notes == stored

        UndoService(assertion_db).undo(correction, actor="cli")
        restored = svc.get_assertion("acct_a", day)
        assert restored is not None
        assert (restored.balance, restored.notes) == (Decimal("100.00"), "old note")

    @pytest.mark.unit
    def test_blank_note_on_a_new_assertion_stores_none(
        self, assertion_db: Database
    ) -> None:
        result = BalanceService(assertion_db).assert_balance(
            "acct_a", date(2026, 1, 31), Decimal("100"), notes=" ", actor="cli"
        )
        assert result.assertion.notes is None

    @pytest.mark.unit
    def test_overlong_note_writes_nothing(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        day = date(2026, 1, 31)
        with pytest.raises(ValueError, match="exceeds"):
            svc.assert_balance(
                "acct_a", day, Decimal("100"), notes="x" * 2001, actor="cli"
            )
        assert svc.get_assertion("acct_a", day) is None

    @pytest.mark.unit
    def test_delete_removes(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        svc.assert_balance("acct_a", date(2026, 1, 31), Decimal("100.00"), actor="cli")
        svc.delete_assertion("acct_a", date(2026, 1, 31), actor="cli")
        assert svc.list_assertions("acct_a").assertions == []

    @pytest.mark.unit
    def test_delete_silent_on_missing(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        svc.delete_assertion("acct_a", date(2099, 1, 1), actor="cli")  # no error

    @pytest.mark.unit
    def test_delete_verifies_live_assertion_inside_atomic_write(
        self, assertion_db: Database
    ) -> None:
        svc = BalanceService(assertion_db)
        assertion_date = date(2026, 1, 31)
        svc.assert_balance(
            "acct_a",
            assertion_date,
            Decimal("100.00"),
            actor="cli",
        )
        assertion_db.execute(
            """
            UPDATE app.balance_assertions
            SET updated_at = ?
            WHERE account_id = ? AND assertion_date = ?
            """,
            ["2026-02-01 12:34:56", "acct_a", assertion_date],
        )
        seen: list[tuple[Decimal, str]] = []

        def refuse(assertion: BalanceAssertionSnapshot) -> None:
            seen.append((assertion.balance, assertion.updated_at))
            raise UserError(
                "Confirmation no longer matches the assertion.",
                code="mutation_confirmation_mismatch",
            )

        with pytest.raises(UserError, match="no longer matches"):
            svc.delete_assertion(
                "acct_a",
                assertion_date,
                actor="cli",
                verify=refuse,
            )

        assert seen == [(Decimal("100.00"), "2026-02-01 12:34:56+00:00")]
        assert svc.list_assertions("acct_a").assertions[0].balance == Decimal("100.00")
        delete_audits = assertion_db.execute(
            """
            SELECT 1
            FROM app.audit_log
            WHERE target_id = ? AND action = 'balance_assertion.delete'
            """,
            ["acct_a|2026-01-31"],
        ).fetchall()
        assert delete_audits == []

    @pytest.mark.unit
    def test_list_filters_by_account(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        svc.assert_balance("acct_a", date(2026, 1, 31), Decimal("100.00"), actor="cli")
        svc.assert_balance("acct_b", date(2026, 1, 31), Decimal("200.00"), actor="cli")
        a_only = svc.list_assertions("acct_a")
        assert isinstance(a_only, BalanceAssertionListPayload)
        assert len(a_only.assertions) == 1
        assert a_only.assertions[0].account_id == "acct_a"

    @pytest.mark.unit
    def test_list_all_assertions(self, assertion_db: Database) -> None:
        svc = BalanceService(assertion_db)
        svc.assert_balance("acct_a", date(2026, 1, 31), Decimal("100.00"), actor="cli")
        svc.assert_balance("acct_b", date(2026, 1, 31), Decimal("200.00"), actor="cli")
        all_rows = svc.list_assertions(None)
        assert isinstance(all_rows, BalanceAssertionListPayload)
        assert len(all_rows.assertions) == 2


class TestCurrentBalances:
    """Tests for current_balances — most-recent-per-account reads."""

    @pytest.mark.unit
    def test_current_returns_latest_per_account(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 1),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("250.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_b",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("500.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.current_balances()
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 2
        bal_a = next(o for o in result.observations if o.account_id == "acct_a")
        assert bal_a.balance == Decimal("250.00")
        assert bal_a.balance_date == date(2026, 1, 31)

    @pytest.mark.unit
    def test_current_filters_by_account(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_b",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("200.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.current_balances(account_ids=["acct_a"])
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 1
        assert result.observations[0].account_id == "acct_a"

    @pytest.mark.unit
    def test_current_as_of_date(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 1),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 2, 1),
                    "balance": Decimal("250.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.current_balances(as_of_date=date(2026, 1, 15))
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 1
        assert result.observations[0].balance == Decimal("100.00")  # the Jan 1 obs

    @pytest.mark.unit
    def test_current_returns_an_unanchored_account_with_a_null_balance(
        self, db: Database
    ) -> None:
        """An account holding value with no balance is listed, not dropped."""
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_b",
                    "balance_date": date(2026, 1, 31),
                    "balance": None,
                    "is_observed": False,
                    "currency_code": "USD",
                },
            ],
        )
        (obs,) = BalanceService(db).current_balances().observations
        assert obs.account_id == "acct_b"
        assert obs.balance is None
        assert obs.is_observed is False


class TestHistory:
    """Tests for history — per-account time-series reads."""

    @pytest.mark.unit
    def test_history_returns_full_series(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 1),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 2),
                    "balance": Decimal("100.00"),
                    "is_observed": False,
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 3),
                    "balance": Decimal("150.00"),
                    "is_observed": True,
                    "observation_source": "assertion",
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.history("acct_a")
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 3
        assert result.observations[0].is_observed is True
        assert result.observations[1].is_observed is False
        assert result.observations[2].observation_source == "assertion"

    @pytest.mark.unit
    def test_history_date_range(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 1),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 2, 1),
                    "balance": Decimal("250.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.history(
            "acct_a", from_date=date(2026, 1, 15), to_date=date(2026, 2, 28)
        )
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 1
        assert result.observations[0].balance == Decimal("250.00")


class TestReconcile:
    """Tests for reconcile — surfacing rows where delta exceeds threshold."""

    @pytest.mark.unit
    def test_reconcile_returns_nonzero_deltas(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 1),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": None,
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("250.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": Decimal("5.00"),
                },
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 2, 28),
                    "balance": Decimal("300.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": Decimal("0.005"),
                },  # below threshold
            ],
        )
        svc = BalanceService(db)
        result = svc.reconcile()
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 1
        assert result.observations[0].balance_date == date(2026, 1, 31)

    @pytest.mark.unit
    def test_reconcile_threshold(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("250.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": Decimal("3.00"),
                },
            ],
        )
        svc = BalanceService(db)
        # Default threshold 0.01 → row included
        assert len(svc.reconcile().observations) == 1
        # Threshold 5.00 → row excluded
        assert len(svc.reconcile(threshold=Decimal("5.00")).observations) == 0

    @pytest.mark.unit
    def test_reconcile_filter_by_account(self, db: Database) -> None:
        _seed_fct_balances_daily(
            db,
            [
                {
                    "account_id": "acct_a",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("100.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": Decimal("5.00"),
                },
                {
                    "account_id": "acct_b",
                    "balance_date": date(2026, 1, 31),
                    "balance": Decimal("200.00"),
                    "is_observed": True,
                    "observation_source": "ofx",
                    "reconciliation_delta": Decimal("10.00"),
                },
            ],
        )
        svc = BalanceService(db)
        result = svc.reconcile(account_ids=["acct_a"])
        assert isinstance(result, BalanceObservationListPayload)
        assert len(result.observations) == 1
        assert result.observations[0].account_id == "acct_a"


class TestTypedPayloads:
    """Verify that typed balance payloads carry DataClass annotations."""

    @pytest.mark.unit
    def test_observation_list_payload_has_annotations(self) -> None:
        """BalanceObservationListPayload resolves to HIGH tier via introspection."""
        from moneybin.privacy.introspection import derive_tier
        from moneybin.privacy.taxonomy import Tier

        tier = derive_tier(BalanceObservationListPayload)
        assert tier == Tier.HIGH  # balance → BALANCE → HIGH (account_id is RECORD_ID)

    @pytest.mark.unit
    def test_assertion_list_payload_has_annotations(self) -> None:
        """BalanceAssertionListPayload resolves to HIGH tier via introspection."""
        from moneybin.privacy.introspection import derive_tier
        from moneybin.privacy.taxonomy import Tier

        tier = derive_tier(BalanceAssertionListPayload)
        assert tier == Tier.HIGH  # balance → BALANCE → HIGH (account_id is RECORD_ID)


class TestAccountValidation:
    """Tests for assert_balance account_id existence check."""

    @pytest.mark.unit
    def test_assert_balance_rejects_unknown_account(self, db: Database) -> None:
        """assert_balance must raise UserError for account_id not in dim_accounts."""
        create_core_tables(db)
        svc = BalanceService(db)
        with pytest.raises(UserError, match="Account not found"):
            svc.assert_balance(
                "ACCTO1_typo", date(2026, 1, 31), Decimal("1234.56"), actor="cli"
            )

    @pytest.mark.unit
    def test_assert_balance_accepts_known_account(self, db: Database) -> None:
        """assert_balance must succeed when account_id is in dim_accounts."""
        create_core_tables(db)
        db.execute(
            """
            INSERT INTO core.dim_accounts
                (account_id, account_type, institution_name, source_type)
            VALUES ('REAL_ACCT', 'CHECKING', 'Test Bank', 'ofx')
            """
        )
        svc = BalanceService(db)
        result = svc.assert_balance(
            "REAL_ACCT", date(2026, 1, 31), Decimal("500.00"), actor="cli"
        )
        assert isinstance(result, BalanceAssertionPayload)
        assert result.assertion.balance == Decimal("500.00")

    @pytest.mark.unit
    def test_delete_assertion_unknown_account_is_noop(
        self, db: Database, caplog: pytest.LogCaptureFixture
    ) -> None:
        """delete_assertion is forgiving: an unknown account_id no-ops, not raises.

        Asymmetric with assert_balance by design — you can't create an anchor for
        an account that doesn't exist, but removing one is idempotent best-effort.
        """
        create_core_tables(db)
        svc = BalanceService(db)
        # Must not raise (contract also locked by the e2e delete-noop test).
        with caplog.at_level("DEBUG"):
            svc.delete_assertion("987654321098", date(2026, 1, 31), actor="cli")
        # The typed id can be a bank account number.
        assert "No balance assertion to delete" in caplog.text
        assert "987654321098" not in caplog.text


class TestAssertionReadsBeforeTransform:
    """Assertion reads on a profile whose transform has never run.

    ``core.dim_accounts`` is a SQLMesh output, not a schema-init table: it does
    not exist until the first ``moneybin transform``. Reading assertions must
    still answer — with an unknown currency — rather than raise a catalog error
    the CLI renders as a traceback.
    """

    @pytest.fixture()
    def pre_transform_db(self, db: Database) -> Database:
        """``app.balance_assertions`` populated, ``core.dim_accounts`` absent."""
        db.execute(
            """
            INSERT INTO app.balance_assertions
                (account_id, assertion_date, balance, notes)
            VALUES ('acct_a', DATE '2026-01-31', 1234.56, 'from statement')
            """
        )
        return db

    @pytest.mark.unit
    def test_list_assertions_answers_without_dim_accounts(
        self, pre_transform_db: Database
    ) -> None:
        listed = BalanceService(pre_transform_db).list_assertions()
        assert [
            (row.account_id, row.balance, row.currency_code)
            for row in listed.assertions
        ] == [("acct_a", Decimal("1234.56"), None)]

    @pytest.mark.unit
    def test_get_assertion_answers_without_dim_accounts(
        self, pre_transform_db: Database
    ) -> None:
        """The single-row twin of the list read, reached by ``get_assertion``."""
        row = BalanceService(pre_transform_db).get_assertion(
            "acct_a", date(2026, 1, 31)
        )
        assert row is not None
        assert (row.balance, row.currency_code) == (Decimal("1234.56"), None)
